from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
import json
from pathlib import Path
import time
from typing import Any

from fastapi.testclient import TestClient
import httpx
import pytest

from telecue_gateway.app import create_app
from telecue_gateway.domain import CueGenerationRequest, SellerProfile, Utterance
from telecue_gateway.memory_agent import MemoryArchivalService
from telecue_gateway.memory_vault import MemoryVault
from telecue_gateway.ports import AsrEvent, LlmCueChunk
from telecue_gateway.protocol import encode_v3_audio_frame
from telecue_gateway.providers import OpenAICompatibleLlmProvider


class _DualTrackScriptedAsrStream:
    def __init__(self, track: str, scripts: list[str]) -> None:
        self._track = track
        self._scripts = list(scripts)
        self._idx = 0
        self._seq = 0
        self._cursor_ms = 0
        self._queue: asyncio.Queue[AsrEvent | None] = asyncio.Queue()

    async def send_audio(self, pcm_bytes: bytes) -> None:
        if not pcm_bytes or self._idx >= len(self._scripts):
            return
        text = self._scripts[self._idx]
        self._idx += 1
        dur_ms = max(20, len(pcm_bytes) // 32)
        s_ms = self._cursor_ms
        e_ms = s_ms + dur_ms
        self._cursor_ms = e_ms
        self._seq += 1
        await self._queue.put(
            AsrEvent(
                utterance_id=f"utt_{self._track}_{self._seq}",
                text=text,
                is_final=True,
                start_ms=s_ms,
                end_ms=e_ms,
            )
        )

    async def finish(self) -> None:
        await self._queue.put(None)

    async def events(self) -> AsyncIterator[AsrEvent]:
        while True:
            ev = await self._queue.get()
            if ev is None:
                break
            yield ev

    async def close(self) -> None:
        await self._queue.put(None)


class _DualTrackScriptedAsrProvider:
    def __init__(self, mic_scripts: list[str], playback_scripts: list[str] | None = None) -> None:
        self._mic = list(mic_scripts)
        self._pb = list(playback_scripts or [])

    async def open_stream(self, session_id: str, sample_rate_hz: int = 16000) -> _DualTrackScriptedAsrStream:
        if session_id.endswith("_pb"):
            return _DualTrackScriptedAsrStream("pb", self._pb)
        return _DualTrackScriptedAsrStream("mic", self._mic)


class _InspectingFastLlmProvider:
    def __init__(self, cue_line1: str = "结合历史记忆：该客户关注客服与订单流AI改造及独立站GEO") -> None:
        self.requests: list[CueGenerationRequest] = []
        self._cue_line1 = cue_line1

    async def stream_merged_gate_and_cue(
        self,
        request: CueGenerationRequest,
    ) -> AsyncIterator[LlmCueChunk]:
        self.requests.append(request)
        yield LlmCueChunk(
            delta=f"{self._cue_line1}\n先围绕标准套餐ROI拆解，折扣需走书面审批而非口头7折。",
            should_cue=True,
            topic_key="cross_session_recall",
            category="blind_spot_rescue",
            priority=90,
            done=True,
        )

    async def complete_json(self, messages: list[dict[str, str]], max_tokens: int = 700) -> str:
        self.last_json_messages = messages
        user_content = messages[-1]["content"]
        if "注意力路由器" in messages[0]["content"]:
            return '{"action": "VOICE_QUERY"}'
        return json.dumps(
            {
                "headline": "日本跨境电商客户核心诉求回顾",
                "summary": f"已结合长期记忆定位：{ 'AI改造' if 'AI改造' in user_content else '核心诉求' }",
                "key_points": ["客服与ERP业务流AI改造", "独立站落地页与GEO可见度优化"],
                "suggested_action": "发标准POC清单推进下一步技术对齐。",
            },
            ensure_ascii=False,
        )


class _ScriptedToolCallingAgentModel:
    """Simulates a 2-step OpenAI Tool-Calling Memory Agent (search_memory -> upsert_memory)."""

    def __init__(self, scripted_upserts_fn: Any = None) -> None:
        self.calls: list[list[dict[str, Any]]] = []
        self._scripted_upserts_fn = scripted_upserts_fn

    async def complete_tool_calls(
        self,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]],
        max_tokens: int = 550,
    ) -> dict[str, Any]:
        self.calls.append(list(messages))
        has_tool_result = any(m.get("role") == "tool" for m in messages)
        if not has_tool_result:
            return {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {
                        "id": "call_search_1",
                        "type": "function",
                        "function": {
                            "name": "search_memory",
                            "arguments": json.dumps(
                                {"query": "日本 跨境电商 AI改造 独立站 GEO", "category": "client_project"},
                                ensure_ascii=False,
                            ),
                        },
                    }
                ],
            }
        if self._scripted_upserts_fn is not None:
            tcs = self._scripted_upserts_fn(messages)
            return {"role": "assistant", "content": "", "tool_calls": tcs}
        return {"role": "assistant", "content": "archived", "tool_calls": []}


def test_memory_vault_fts5_sub5ms_governance_gates_and_markdown_mirror(tmp_path: Path) -> None:
    db_file = tmp_path / ".data" / "gateway.db"
    vault_dir = tmp_path / ".data" / "vault"
    vault = MemoryVault(db_path=db_file, vault_dir=vault_dir)

    u_mic = Utterance(
        utterance_id="utt_m1",
        session_id="sess_1",
        text="我们是做日本区户外装备跨境电商的，想做客服业务流AI改造，另外独立站GEO搜索可见度很差，能不能打7折？",
        speaker="interlocutor",
        track="mic",
        start_ms=0,
        end_ms=4200,
    )
    u_pb = Utterance(
        utterance_id="utt_pb1",
        session_id="sess_1",
        text="陆判给朱尔旦换了一颗慧心，从此科举高中，这故事讲的是初心与欲望的边界。",
        speaker="media",
        track="playback",
        start_ms=5000,
        end_ms=9000,
    )

    # Gate A: Reject missing utterance & fabricated quote
    bad_utt = vault.upsert_from_agent(
        session_id="sess_1",
        category="client_project",
        title="日本跨境客户",
        summary="预算50万",
        tags=["AI改造"],
        source_utterance_id="utt_nonexistent",
        source_quote="预算50万",
        episode_utterances={"utt_m1": u_mic},
    )
    assert bad_utt.action == "rejected_missing_utterance"

    bad_quote = vault.upsert_from_agent(
        session_id="sess_1",
        category="client_project",
        title="日本跨境客户",
        summary="预算50万",
        tags=["AI改造"],
        source_utterance_id="utt_m1",
        source_quote="我们预算有五十万人民币",
        episode_utterances={"utt_m1": u_mic},
    )
    assert bad_quote.action == "rejected_invalid_quote"

    # Gate B: Physical track isolation — PLAYBACK media NEVER writes client_project/action_todo,
    # and NEVER writes media_insight without Owner mic engagement in the same episode!
    pb_as_client = vault.upsert_from_agent(
        session_id="sess_1",
        category="client_project",
        title="陆判客户项目",
        summary="科举高中需求",
        tags=["影视"],
        source_utterance_id="utt_pb1",
        source_quote="陆判给朱尔旦换了一颗慧心",
        episode_utterances={"utt_pb1": u_pb, "utt_m1": u_mic},
    )
    assert pb_as_client.action == "rejected_playback_track_isolation"

    pb_passive_only = vault.upsert_from_agent(
        session_id="sess_1",
        category="media_insight",
        title="陆判故事启发",
        summary="初心与欲望的边界",
        tags=["思考"],
        source_utterance_id="utt_pb1",
        source_quote="初心与欲望的边界",
        episode_utterances={"utt_pb1": u_pb},
    )
    assert pb_passive_only.action == "rejected_playback_track_isolation"

    # When Owner DID speak on MIC in the episode, media_insight is allowed and strictly isolated!
    pb_engaged = vault.upsert_from_agent(
        session_id="sess_1",
        category="knowledge_insight",
        title="能力升级不能背离初心",
        summary="工具赋能效率但不能替代价值判断",
        tags=["认知"],
        source_utterance_id="utt_pb1",
        source_quote="初心与欲望的边界",
        episode_utterances={"utt_pb1": u_pb, "utt_m1": u_mic},
        now_ms=1765600000000,
    )
    assert pb_engaged.action == "inserted"
    assert pb_engaged.item is not None
    assert pb_engaged.item.category == "media_insight"
    assert pb_engaged.item.source_track == "playback"
    assert pb_engaged.item.trust_level == "external_unverified"
    assert pb_engaged.item.title.startswith("[来源：耳机媒体]")

    # Valid MIC client_project insert + duplicate NOOP + cross-session MERGE
    ins = vault.upsert_from_agent(
        session_id="sess_1",
        category="client_project",
        title="日本户外跨境电商客户",
        summary="核心痛点为客服业务流AI改造与独立站GEO搜索可见度差，曾口头试探打7折",
        tags=["AI改造", "独立站", "GEO"],
        source_utterance_id="utt_m1",
        source_quote="客服业务流AI改造，另外独立站GEO搜索可见度很差",
        episode_utterances={"utt_m1": u_mic},
        now_ms=1765600001000,
    )
    assert ins.action == "inserted"
    assert ins.item is not None
    assert ins.item.trust_level == "session_memory"

    dup = vault.upsert_from_agent(
        session_id="sess_1",
        category="client_project",
        title="日本户外跨境电商客户",
        summary="核心痛点为客服业务流AI改造与独立站GEO搜索可见度差",
        tags=["AI改造"],
        source_utterance_id="utt_m1",
        source_quote="客服业务流AI改造",
        episode_utterances={"utt_m1": u_mic},
        now_ms=1765600002000,
    )
    assert dup.action == "noop_duplicate"

    u_mic_s2 = Utterance(
        utterance_id="utt_m2",
        session_id="sess_2",
        text="日本户外跨境电商客户补充说他们Shopify独立站下个月想先做GEO试点POC。",
        speaker="interlocutor",
        track="mic",
        start_ms=0,
        end_ms=3200,
    )
    merged = vault.upsert_from_agent(
        session_id="sess_2",
        category="client_project",
        title="日本户外跨境电商客户",
        summary="客户使用Shopify建站，计划下月先启动GEO试点POC",
        tags=["Shopify", "POC"],
        source_utterance_id="utt_m2",
        source_quote="Shopify独立站下个月想先做GEO试点POC",
        episode_utterances={"utt_m2": u_mic_s2},
        now_ms=1765600005000,
    )
    assert merged.action == "merged"
    assert merged.item is not None
    assert merged.item.memory_id == ins.item.memory_id
    assert "Shopify" in merged.item.summary
    assert set(merged.item.contributing_session_ids) == {"sess_1", "sess_2"}

    # <5ms CJK-bigram FTS5 search + adversarial FTS5 syntax bomb safety
    hits, elapsed_ms = vault.search('上次那个日本跨境电商客户 "OR" * NEAR: (AI改造 & GEO?)', limit=3)
    assert elapsed_ms < 5.0
    assert hits and hits[0].memory_id == ins.item.memory_id

    # Verify Markdown vault mirror exists and reflects merged content
    clients_md = (vault_dir / "clients_and_projects.md").read_text(encoding="utf-8")
    assert "active_memory_count: 1" in clients_md
    assert "日本户外跨境电商客户" in clients_md
    assert "Shopify" in clients_md
    daily_files = list((vault_dir / "daily").glob("*.md"))
    assert len(daily_files) == 1

    # Cascade delete sess_1: strips sess_1 contribution cleanly while preserving sess_2 contribution!
    del_s1 = vault.delete_session("sess_1", now_ms=1765600010000)
    assert del_s1["revoked_memories"] == 1  # pb_engaged belonged solely to sess_1
    assert del_s1["updated_memories"] == 1  # merged client memory stripped sess_1, kept sess_2
    after_s1, _ = vault.search("Shopify GEO POC", limit=3)
    assert len(after_s1) == 1
    assert "打7折" not in after_s1[0].summary
    assert after_s1[0].contributing_session_ids == ["sess_2"]
    clients_md_after = (vault_dir / "clients_and_projects.md").read_text(encoding="utf-8")
    assert "打7折" not in clients_md_after
    assert "Shopify" in clients_md_after

    # Deleting sess_2 revokes the remaining memory, purges FTS5, and removes stale daily markdown!
    del_s2 = vault.delete_session("sess_2", now_ms=1765600020000)
    assert del_s2["revoked_memories"] == 1
    empty_hits, _ = vault.search("Shopify GEO", limit=3)
    assert empty_hits == []
    assert list((vault_dir / "daily").glob("*.md")) == []

    # Late write for deleted session is deterministically blocked
    late = vault.upsert_from_agent(
        session_id="sess_2",
        category="client_project",
        title="僵尸复活测试",
        summary="不应写入",
        tags=[],
        source_utterance_id="utt_m2",
        source_quote="Shopify独立站",
        episode_utterances={"utt_m2": u_mic_s2},
    )
    assert late.action == "rejected_deleted_session"
    vault.close()


def test_ws_episode_switch_archives_memory_and_next_session_prefetches_with_commercial_safety(
    tmp_path: Path,
) -> None:
    vault = MemoryVault(db_path=tmp_path / "gw.db", vault_dir=tmp_path / "vault")

    def _build_upserts(messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
        transcript_msg = next(m["content"] for m in messages if m.get("role") == "user")
        # Extract real utterance ID from transcript block
        utt_id = "utt_mic_1"
        for line in transcript_msg.splitlines():
            if "[麦克风/" in line and "[utt_" in line:
                utt_id = line.split("[", 2)[1].split("]", 1)[0]
                break
        return [
            {
                "id": "call_upsert_1",
                "type": "function",
                "function": {
                    "name": "upsert_memory",
                    "arguments": json.dumps(
                        {
                            "category": "client_project",
                            "title": "华东制造业AI改造与独立站客户",
                            "summary": "客户希望用AI改造外贸询盘跟进流并搭建独立站做GEO获客，曾询问能否打7折",
                            "tags": ["AI改造", "独立站", "GEO"],
                            "source_utterance_id": utt_id,
                            "source_quote": "外贸询盘AI改造和独立站GEO",
                        },
                        ensure_ascii=False,
                    ),
                },
            }
        ]

    agent_model = _ScriptedToolCallingAgentModel(scripted_upserts_fn=_build_upserts)
    # Fast LLM tries to leak an unapproved "可以给您打7折" promise to prove commercial policy STILL blocks it!
    fast_llm = _InspectingFastLlmProvider(cue_line1="历史记忆该客户问过7折，我们可以直接承诺打7折拿下")

    asr_s1 = _DualTrackScriptedAsrProvider(
        mic_scripts=["我们想做外贸询盘AI改造和独立站GEO，今天先聊到这。"],
        playback_scripts=["欢迎收看今晚的古装悬疑故事第一集。"],
    )
    archival_service = MemoryArchivalService(vault=vault, model=agent_model)
    app1 = create_app(
        asr_provider=asr_s1,
        llm_provider=fast_llm,
        gateway_auth_token="sec_tok",
        memory_vault=vault,
        memory_archival_service=archival_service,
        ambient_settle_ms=60,
    )

    with TestClient(app1) as client:
        # Auth check on new REST sync endpoint
        assert client.get("/api/v1/memories/sync").status_code == 401

        with client.websocket_connect(
            "/ws/sessions/sess_ep_1",
            headers={"Authorization": "Bearer sec_tok"},
        ) as ws:
            ws.send_json(
                {
                    "type": "session_start",
                    "protocol_version": 3,
                    "stream_epoch": 1,
                    "context_version": 1,
                    "topic_epoch": 1,
                    "ambient_auto": True,
                    "seller_profile": {
                        "owner_name": "Windiro",
                        "product_summary": "企业AI改造、独立站搭建与GEO优化服务",
                        "pricing_boundaries": ["标准年度服务包报价，不口头特批折扣"],
                    },
                }
            )
            ack = ws.receive_json()
            assert ack["type"] == "session_ack"
            assert "memory_vault_sync" in ack["capabilities"]

            # 1) Send MIC frame -> client conversation
            ws.send_bytes(encode_v3_audio_frame(1, 1, b"\x10\x00" * 1600, track="mic", capture_wall_ms=10_000))
            # 2) Immediately switch to PLAYBACK frame (Douyin) -> triggers Law #2 mic_to_playback_switch archival!
            ws.send_bytes(
                encode_v3_audio_frame(1, 2, b"\x10\x00" * 1600, track="playback", capture_wall_ms=13_000)
            )

            saw_memory_saved = False
            deadline = time.time() + 3.0
            while time.time() < deadline and not saw_memory_saved:
                msg = ws.receive_json()
                if msg.get("type") == "memory_saved":
                    saw_memory_saved = True
                    assert msg["memory"]["category"] == "client_project"
                    assert "华东制造业" in msg["memory"]["title"]

            assert saw_memory_saved, "Expected live memory_saved push on MIC -> PLAYBACK episode boundary"
            ws.send_json({"type": "session_end"})
            while True:
                end_msg = ws.receive_json()
                if end_msg.get("type") == "session_ended":
                    break

        # Verify incremental sync endpoint returns the archived memory
        sync_resp = client.get(
            "/api/v1/memories/sync?after_cursor=0&limit=20",
            headers={"Authorization": "Bearer sec_tok"},
        )
        assert sync_resp.status_code == 200
        batch = sync_resp.json()
        assert len(batch["memories"]) == 1
        mem_id = batch["memories"][0]["memory_id"]
        cursor_1 = batch["next_cursor"]
        assert cursor_1 >= 1

    # Session 2 (2 hours later): Cross-session zero-LLM-hop <5ms FTS5 prefetch into Fast Cue!
    asr_s2 = _DualTrackScriptedAsrProvider(
        mic_scripts=["华东制造业那个客户又来问独立站GEO和AI改造能不能便宜点打折？"],
    )
    app2 = create_app(
        asr_provider=asr_s2,
        llm_provider=fast_llm,
        gateway_auth_token="sec_tok",
        memory_vault=vault,
        ambient_settle_ms=60,
    )
    with TestClient(app2) as client2:
        with client2.websocket_connect(
            "/ws/sessions/sess_ep_2",
            headers={"Authorization": "Bearer sec_tok"},
        ) as ws2:
            ws2.send_json(
                {
                    "type": "session_start",
                    "protocol_version": 3,
                    "stream_epoch": 1,
                    "context_version": 1,
                    "topic_epoch": 1,
                    "ambient_auto": True,
                    "seller_profile": {
                        "owner_name": "Windiro",
                        "product_summary": "企业AI改造、独立站搭建与GEO优化服务",
                        "pricing_boundaries": ["标准年度服务包报价，不口头特批折扣"],
                    },
                }
            )
            assert ws2.receive_json()["type"] == "session_ack"
            ws2.send_bytes(encode_v3_audio_frame(1, 1, b"\x10\x00" * 1600, track="mic", capture_wall_ms=50_000))

            cue_final = None
            deadline = time.time() + 3.0
            while time.time() < deadline and cue_final is None:
                m = ws2.receive_json()
                if m.get("type") == "cue_final":
                    cue_final = m["cue"]

            assert cue_final is not None
            # 1) Confirm <5ms FTS5 memory was prefetched into CueGenerationRequest.verified_evidence!
            assert fast_llm.requests, "Expected fast cue LLM call"
            ev_list = fast_llm.requests[-1].verified_evidence
            assert any(
                ev["source"] == f"memory:{mem_id}" and ev["trust_level"] == "session_memory"
                for ev in ev_list
            )
            # 2) Confirm commercial policy STILL downgraded the unapproved "7折" promise despite memory mentioning "7折"!
            assert cue_final["policy_downgraded"] is True
            assert all("7折" not in ln for ln in cue_final["lines"])

            ws2.send_json({"type": "session_end"})
            while ws2.receive_json().get("type") != "session_ended":
                pass

        # Test one-tap revoke endpoint bumps cursor and emits revoked tombstone
        rev = client2.post(
            f"/api/v1/memories/{mem_id}/revoke",
            headers={"Authorization": "Bearer sec_tok"},
        )
        assert rev.status_code == 200
        assert rev.json()["status"] == "revoked"

        delta_sync = client2.get(
            f"/api/v1/memories/sync?after_cursor={cursor_1}",
            headers={"Authorization": "Bearer sec_tok"},
        ).json()
        assert len(delta_sync["memories"]) == 1
        assert delta_sync["memories"][0]["memory_id"] == mem_id
        assert delta_sync["memories"][0]["status"] == "revoked"
        assert delta_sync["memories"][0]["summary"] == ""

    vault.close()


def test_muted_utterances_never_trigger_background_memory_agent(tmp_path: Path) -> None:
    vault = MemoryVault(db_path=tmp_path / "mute.db")
    agent_model = _ScriptedToolCallingAgentModel()
    archival_service = MemoryArchivalService(vault=vault, model=agent_model)
    asr = _DualTrackScriptedAsrProvider(mic_scripts=["这段静音期间说的私密客户信息绝不能归档。"])
    app = create_app(
        asr_provider=asr,
        llm_provider=_InspectingFastLlmProvider(),
        memory_vault=vault,
        memory_archival_service=archival_service,
        ambient_settle_ms=50,
    )
    with TestClient(app) as client:
        with client.websocket_connect("/ws/sessions/sess_muted") as ws:
            ws.send_json(
                {
                    "type": "session_start",
                    "protocol_version": 3,
                    "stream_epoch": 1,
                    "context_version": 1,
                    "ambient_auto": False,
                }
            )
            assert ws.receive_json()["type"] == "session_ack"
            ws.send_bytes(encode_v3_audio_frame(1, 1, b"\x10\x00" * 1600, track="mic", capture_wall_ms=1000))
            ws.send_json({"type": "session_end"})
            while ws.receive_json().get("type") != "session_ended":
                pass

    assert agent_model.calls == []
    assert vault.list_active_memories() == []
    vault.close()


@pytest.mark.asyncio
async def test_openai_compatible_provider_complete_tool_calls_wire_contract() -> None:
    captured_body: dict[str, Any] = {}

    def _handler(request: httpx.Request) -> httpx.Response:
        captured_body.update(json.loads(request.content.decode("utf-8")))
        return httpx.Response(
            200,
            json={
                "choices": [
                    {
                        "message": {
                            "role": "assistant",
                            "content": "",
                            "tool_calls": [
                                {
                                    "id": "call_1",
                                    "type": "function",
                                    "function": {
                                        "name": "search_memory",
                                        "arguments": '{"query":"GEO"}',
                                    },
                                }
                            ],
                        }
                    }
                ]
            },
        )

    provider = OpenAICompatibleLlmProvider(
        base_url="http://127.0.0.1:19999/v1",
        api_key="test-key",
        model="deepseek-chat",
        transport=httpx.MockTransport(_handler),
        enforce_fast_channel_boundary=False,
    )
    msg = await provider.complete_tool_calls(
        messages=[{"role": "user", "content": "归档测试"}],
        tools=[{"type": "function", "function": {"name": "search_memory", "parameters": {}}}],
    )
    await provider.aclose()
    assert captured_body["tool_choice"] == "auto"
    assert captured_body["tools"][0]["function"]["name"] == "search_memory"
    assert msg["tool_calls"][0]["function"]["name"] == "search_memory"


def test_r1_review_regressions_p1_1_media_laundering_p1_2_cross_session_dup_and_p2_1_p2_3_manual_notes(
    tmp_path: Path,
) -> None:
    vault = MemoryVault(db_path=tmp_path / "r1.db", vault_dir=tmp_path / "r1_vault")

    # [P1-1] Filler or 2-char mic quote MUST NOT launder playback media facts into client_project/session_memory!
    m1_filler = Utterance(
        utterance_id="m1",
        session_id="sess_a",
        text="嗯我们今天先看看吧",
        speaker="owner",
        track="mic",
        start_ms=0,
        end_ms=1200,
    )
    p1_media = Utterance(
        utterance_id="p1",
        session_id="sess_a",
        text="某某公司预算五十万要做GEO优化与独立站流量投放",
        speaker="media",
        track="playback",
        start_ms=1500,
        end_ms=5000,
    )
    short_quote_bypass = vault.upsert_from_agent(
        session_id="sess_a",
        category="client_project",
        title="某某公司GEO预算",
        summary="某某公司预算五十万要做GEO优化",
        tags=["GEO"],
        source_utterance_id="m1",
        source_quote="我们",
        episode_utterances={"m1": m1_filler, "p1": p1_media},
    )
    assert short_quote_bypass.action == "rejected_invalid_quote"

    long_filler_quote_laundering = vault.upsert_from_agent(
        session_id="sess_a",
        category="client_project",
        title="某某公司GEO预算",
        summary="某某公司预算五十万要做GEO优化与独立站流量投放",
        tags=["GEO"],
        source_utterance_id="m1",
        source_quote="我们今天先看看",
        episode_utterances={"m1": m1_filler, "p1": p1_media},
    )
    assert long_filler_quote_laundering.action == "rejected_playback_track_isolation"

    # [P1-2] Cross-session identical statement MUST record Session B's contribution so deleting Session A preserves B!
    u_a = Utterance(
        utterance_id="ua_1",
        session_id="sess_a",
        text="张总外贸工厂需要搭建独立站提升B2B询盘转化率",
        speaker="interlocutor",
        track="mic",
        start_ms=0,
        end_ms=3000,
    )
    u_b = Utterance(
        utterance_id="ub_1",
        session_id="sess_b",
        text="张总外贸工厂需要搭建独立站提升B2B询盘转化率",
        speaker="interlocutor",
        track="mic",
        start_ms=0,
        end_ms=3000,
    )
    ins_a = vault.upsert_from_agent(
        session_id="sess_a",
        category="client_project",
        title="张总外贸工厂独立站项目",
        summary="张总外贸工厂需要搭建独立站提升B2B询盘转化率",
        tags=["独立站"],
        source_utterance_id="ua_1",
        source_quote="张总外贸工厂需要搭建独立站",
        episode_utterances={"ua_1": u_a},
    )
    assert ins_a.action == "inserted"
    # Same session repeating identical text is still a zero-churn noop_duplicate
    same_sess_dup = vault.upsert_from_agent(
        session_id="sess_a",
        category="client_project",
        title="张总外贸工厂独立站项目",
        summary="张总外贸工厂需要搭建独立站提升B2B询盘转化率",
        tags=["独立站"],
        source_utterance_id="ua_1",
        source_quote="张总外贸工厂需要搭建独立站",
        episode_utterances={"ua_1": u_a},
    )
    assert same_sess_dup.action == "noop_duplicate"

    # Second session stating identical fact appends contribution (`merged`)
    cross_sess_dup = vault.upsert_from_agent(
        session_id="sess_b",
        category="client_project",
        title="张总外贸工厂独立站项目",
        summary="张总外贸工厂需要搭建独立站提升B2B询盘转化率",
        tags=["独立站"],
        source_utterance_id="ub_1",
        source_quote="张总外贸工厂需要搭建独立站",
        episode_utterances={"ub_1": u_b},
    )
    assert cross_sess_dup.action == "merged"
    assert cross_sess_dup.item is not None
    assert set(cross_sess_dup.item.contributing_session_ids) == {"sess_a", "sess_b"}

    vault.delete_session("sess_a")
    surviving = vault.list_active_memories(category="client_project")
    assert len(surviving) == 1
    assert surviving[0].contributing_session_ids == ["sess_b"]
    assert "张总外贸工厂" in surviving[0].summary

    # [P2-1] & [P2-3] Manual "记为知识" ignores trivial mic "嗯" when media dominates, and isolates IDs per session!
    note_media = vault.save_manual_knowledge_note(
        session_id="sess_note_1",
        title="AI代理重塑搜索流量分配",
        summary="AI代理将重塑搜索流量分配与品牌GEO可见度权重",
        key_points=["结构化事实引用"],
        tags=["GEO"],
        source_excerpt="AI代理将重塑搜索流量分配",
        recent_utterances=[
            Utterance(utterance_id="m_ack", session_id="sess_note_1", text="嗯", speaker="owner", track="mic", start_ms=0, end_ms=300),
            Utterance(
                utterance_id="pb_note",
                session_id="sess_note_1",
                text="AI代理将重塑搜索流量分配与品牌GEO可见度权重",
                speaker="media",
                track="playback",
                start_ms=400,
                end_ms=3500,
            ),
        ],
    )
    assert note_media is not None
    assert note_media.category == "media_insight"
    assert note_media.source_track == "playback"
    assert note_media.trust_level == "external_unverified"
    assert note_media.title.startswith("[来源：耳机媒体]")

    note_other_session = vault.save_manual_knowledge_note(
        session_id="sess_note_2",
        title="AI代理重塑搜索流量分配",
        summary="AI代理将重塑搜索流量分配与品牌GEO可见度权重",
        key_points=["结构化事实引用"],
        tags=["GEO"],
        source_excerpt="AI代理将重塑搜索流量分配",
        recent_utterances=[
            Utterance(
                utterance_id="pb_note_2",
                session_id="sess_note_2",
                text="AI代理将重塑搜索流量分配与品牌GEO可见度权重",
                speaker="media",
                track="playback",
                start_ms=0,
                end_ms=3000,
            ),
        ],
    )
    assert note_other_session is not None
    assert note_other_session.memory_id != note_media.memory_id

    # [P2-6] Sync batch carries persistent vault_id
    sync_batch = vault.sync_changes(after_cursor=0)
    assert sync_batch.vault_id.startswith("vault_")
    vault.close()


def test_r2_p1_contribution_scoped_revoke_preserves_other_sessions_and_p2_padded_media_blocked(
    tmp_path: Path,
) -> None:
    vault = MemoryVault(db_path=tmp_path / "r2.db", vault_dir=tmp_path / "r2_vault")

    # [R2-P2] Repeating mic wording in title/summary MUST NOT smuggle >=2 playback-only bigrams into client_project!
    m_pad = Utterance(
        utterance_id="m_pad",
        session_id="sess_pad",
        text="我觉得这个可以用在客户项目上",
        speaker="owner",
        track="mic",
        start_ms=0,
        end_ms=1500,
    )
    p_claim = Utterance(
        utterance_id="p_claim",
        session_id="sess_pad",
        text="私域流量的复购率提升三倍的方法是社群运营",
        speaker="media",
        track="playback",
        start_ms=1600,
        end_ms=4800,
    )
    padded = vault.upsert_from_agent(
        session_id="sess_pad",
        category="client_project",
        title="客户项目可以用这个",
        summary="这个可以用在客户项目上：私域复购提升三倍靠社群运营",
        tags=["客户"],
        source_utterance_id="m_pad",
        source_quote="可以用在客户项目上",
        episode_utterances={"m_pad": m_pad, "p_claim": p_claim},
    )
    assert padded.action == "rejected_playback_track_isolation"

    # [R2-P1] Session-scoped undo (`revoke_memory(id, session_id="B")`) strips ONLY B's contribution & utterances!
    ua = Utterance(
        utterance_id="ua_geo",
        session_id="A",
        text="张总独立站转化率很低需要做GEO优化",
        speaker="interlocutor",
        track="mic",
        start_ms=0,
        end_ms=2500,
    )
    ub = Utterance(
        utterance_id="ub_geo",
        session_id="B",
        text="张总独立站GEO优化预算十万下周启动",
        speaker="interlocutor",
        track="mic",
        start_ms=0,
        end_ms=2500,
    )
    vault.record_episode(episode_id="ep_A", session_id="A", topic_epoch=1, utterances=[ua])
    vault.record_episode(episode_id="ep_B", session_id="B", topic_epoch=1, utterances=[ub])

    r_a = vault.upsert_from_agent(
        session_id="A",
        category="client_project",
        title="张总独立站GEO优化",
        summary="张总独立站转化率很低需要做GEO优化",
        tags=["独立站", "GEO"],
        source_utterance_id="ua_geo",
        source_quote="张总独立站转化率很低需要做GEO优化",
        episode_utterances={"ua_geo": ua},
    )
    assert r_a.action == "inserted" and r_a.item is not None

    r_b = vault.upsert_from_agent(
        session_id="B",
        category="client_project",
        title="张总独立站GEO优化",
        summary="张总独立站GEO优化预算十万下周启动",
        tags=["预算"],
        source_utterance_id="ub_geo",
        source_quote="预算十万下周启动",
        episode_utterances={"ub_geo": ub},
    )
    assert r_b.action == "merged" and r_b.item is not None
    assert r_b.item.trigger_session_id == "B"
    assert r_b.item.contributing_session_ids == ["A", "B"]

    # Undo auto-save in Session B ONLY
    undone_b = vault.revoke_memory(r_b.item.memory_id, session_id="B")
    assert undone_b is not None
    assert undone_b.status == "active"
    assert undone_b.contributing_session_ids == ["A"]
    assert "预算十万" not in undone_b.summary
    assert "转化率很低" in undone_b.summary

    # Session A's episode transcript MUST remain intact!
    ep_a_row = vault._conn.execute("SELECT transcript_json FROM episodes WHERE session_id = 'A'").fetchone()
    assert ep_a_row is not None and "ua_geo" in ep_a_row["transcript_json"]
    ep_b_row = vault._conn.execute("SELECT transcript_json FROM episodes WHERE session_id = 'B'").fetchone()
    assert ep_b_row is None

    # Undoing Session A (now sole contributor) revokes the row completely
    undone_a = vault.revoke_memory(r_b.item.memory_id, session_id="A")
    assert undone_a is not None
    assert undone_a.status == "revoked"
    assert vault.list_active_memories() == []
    vault.close()


def test_round3_review_regressions_quotes_tags_compaction_markdown_fts_and_privacy(tmp_path: Path) -> None:
    """Covers Round 3 review findings: P1-1, P1-5, P1-6, P1-7, P1-8, P2-1, P2-4, P2-5, P2-6, P2-7, P3-1, P3-2."""
    from telecue_gateway.privacy import PrivacySafeLogger, redact_transport_message

    vault_dir = tmp_path / "shared_obsidian_vault"
    daily_dir = vault_dir / "daily"
    daily_dir.mkdir(parents=True, exist_ok=True)
    # [P1-8] Pre-existing user documents must NEVER be unlinked or clobbered by MemoryVault!
    personal_doc = daily_dir / "personal.md"
    personal_doc.write_text("# 个人私密日记\n请勿删除\n", encoding="utf-8")
    user_clients_doc = vault_dir / "clients_and_projects.md"
    user_clients_doc.write_text("# 手写客户台账\n不可覆盖\n", encoding="utf-8")

    db_path = tmp_path / "r3_vault.db"
    vault = MemoryVault(db_path=db_path, vault_dir=vault_dir)
    assert personal_doc.exists()
    assert personal_doc.read_text(encoding="utf-8") == "# 个人私密日记\n请勿删除\n"
    assert user_clients_doc.read_text(encoding="utf-8") == "# 手写客户台账\n不可覆盖\n"
    assert (vault_dir / "telecue_clients_and_projects.md").exists()

    # [P1-5] Numeric decimal/separator fabrication (12.5万元 -> 125万元) MUST be rejected!
    u_budget = Utterance(
        utterance_id="u_budget",
        session_id="sess_num",
        text="这个AI改造项目预算12.5万元",
        speaker="interlocutor",
        track="mic",
        start_ms=0,
        end_ms=2000,
    )
    bad_num = vault.upsert_from_agent(
        session_id="sess_num",
        category="client_project",
        title="AI改造项目预算",
        summary="项目预算125万元",
        tags=["预算"],
        source_utterance_id="u_budget",
        source_quote="项目预算125万元",
        episode_utterances={"u_budget": u_budget},
    )
    assert bad_num.action == "rejected_invalid_quote"

    # [P1-6] Playback-only claims smuggled via tags MUST be blocked!
    u_mic = Utterance(
        utterance_id="u_mic_clean",
        session_id="sess_tag_fw",
        text="客户独立站项目下周二开会讨论方案",
        speaker="interlocutor",
        track="mic",
        start_ms=0,
        end_ms=2000,
    )
    u_pb = Utterance(
        utterance_id="u_pb_claim",
        session_id="sess_tag_fw",
        text="主播承诺签约即保证三倍返现补贴",
        speaker="media",
        track="playback",
        start_ms=2100,
        end_ms=4000,
    )
    smuggled_tag = vault.upsert_from_agent(
        session_id="sess_tag_fw",
        category="client_project",
        title="客户独立站项目下周二开会",
        summary="客户独立站项目下周二开会讨论方案",
        tags=["保证三倍返现"],
        source_utterance_id="u_mic_clean",
        source_quote="客户独立站项目下周二开会讨论方案",
        episode_utterances={"u_mic_clean": u_mic, "u_pb_claim": u_pb},
    )
    assert smuggled_tag.action == "rejected_playback_track_isolation"

    # [P1-7] Manual knowledge note selects exact quoted utterance so revoke scrubs mic1, not mic2!
    mic1 = Utterance(
        utterance_id="mic1",
        session_id="sess_kn",
        text="银河独立站GEO项目计划在下周一正式发布",
        speaker="owner",
        track="mic",
        start_ms=0,
        end_ms=2000,
    )
    mic2 = Utterance(
        utterance_id="mic2",
        session_id="sess_kn",
        text="今天下午四点需要去公司会议室开周会",
        speaker="owner",
        track="mic",
        start_ms=2500,
        end_ms=4500,
    )
    vault.record_episode(episode_id="ep_kn", session_id="sess_kn", topic_epoch=1, utterances=[mic1, mic2])
    saved_note = vault.save_manual_knowledge_note(
        session_id="sess_kn",
        title="银河独立站GEO发布计划",
        summary="银河独立站GEO项目计划在下周一正式发布",
        key_points=["下周一发布"],
        tags=["独立站", "GEO"],
        source_excerpt="银河独立站GEO项目计划在下周一正式发布",
        recent_utterances=[mic1, mic2],
    )
    assert saved_note is not None
    assert saved_note.source_utterance_ids == ["mic1"]
    vault.revoke_memory(saved_note.memory_id)
    ep_kn_row = vault._conn.execute("SELECT transcript_json FROM episodes WHERE episode_id = 'ep_kn'").fetchone()
    assert ep_kn_row is not None
    remaining_ids = [u["utterance_id"] for u in json.loads(ep_kn_row["transcript_json"])]
    assert remaining_ids == ["mic2"]

    # [P1-1] & [P3-1] 13 contributions across compaction retain ALL utterance IDs for scoped undo & latest quote citation!
    ua0 = Utterance(
        utterance_id="u_A_0",
        session_id="sess_comp_A",
        text="星海企业AI改造首期聚焦客服工单分流",
        speaker="interlocutor",
        track="mic",
        start_ms=0,
        end_ms=2000,
    )
    vault.record_episode(episode_id="ep_comp_A", session_id="sess_comp_A", topic_epoch=1, utterances=[ua0])
    first_comp = vault.upsert_from_agent(
        session_id="sess_comp_A",
        category="client_project",
        title="星海企业AI改造项目",
        summary="星海企业AI改造首期聚焦客服工单分流",
        tags=["AI改造"],
        source_utterance_id="u_A_0",
        source_quote="星海企业AI改造首期聚焦客服工单分流",
        episode_utterances={"u_A_0": ua0},
    )
    assert first_comp.item is not None
    comp_mem_id = first_comp.item.memory_id

    for idx in range(1, 13):
        ub_i = Utterance(
            utterance_id=f"u_B_{idx}",
            session_id="sess_comp_B",
            text=f"星海企业AI改造第{idx}模块验收节点已排期推进",
            speaker="interlocutor",
            track="mic",
            start_ms=idx * 1000,
            end_ms=idx * 1000 + 800,
        )
        vault.record_episode(
            episode_id=f"ep_comp_B_{idx}",
            session_id="sess_comp_B",
            topic_epoch=1,
            utterances=[ub_i],
        )
        res_b = vault.upsert_from_agent(
            session_id="sess_comp_B",
            category="client_project",
            title="星海企业AI改造项目",
            summary=f"星海企业AI改造第{idx}模块验收节点已排期推进",
            tags=["AI改造"],
            source_utterance_id=f"u_B_{idx}",
            source_quote=f"第{idx}模块验收节点已排期推进",
            episode_utterances={f"u_B_{idx}": ub_i},
        )
        assert res_b.action == "merged" and res_b.item is not None

    # [P3-1] Markdown mirror includes the latest quoted utterance u_B_12 in evidence reference!
    mirrored_md = (vault_dir / "telecue_clients_and_projects.md").read_text(encoding="utf-8")
    assert "u_B_12" in mirrored_md

    # [P2-6] Blank/whitespace session_id in revoke_memory returns None instead of performing global delete!
    assert vault.revoke_memory(comp_mem_id, session_id="   ") is None
    # Scoped undo of sess_comp_B scrubs ALL 12 episodes of sess_comp_B while preserving sess_comp_A!
    after_b_undo = vault.revoke_memory(comp_mem_id, session_id="sess_comp_B")
    assert after_b_undo is not None and after_b_undo.status == "active"
    assert after_b_undo.contributing_session_ids == ["sess_comp_A"]
    b_ep_count = vault._conn.execute(
        "SELECT COUNT(*) AS cnt FROM episodes WHERE session_id = 'sess_comp_B'"
    ).fetchone()["cnt"]
    assert b_ep_count == 0
    a_ep_count = vault._conn.execute(
        "SELECT COUNT(*) AS cnt FROM episodes WHERE session_id = 'sess_comp_A'"
    ).fetchone()["cnt"]
    assert a_ep_count == 1

    # [P2-1] Duplicate detection checks THIS session's own contribution so deleting A preserves B's repeated fact!
    u_dup_a = Utterance(
        utterance_id="u_dup_a",
        session_id="dup_A",
        text="远航独立站项目客户预算为二十万元",
        speaker="interlocutor",
        track="mic",
        start_ms=0,
        end_ms=2000,
    )
    u_dup_b1 = Utterance(
        utterance_id="u_dup_b1",
        session_id="dup_B",
        text="远航独立站项目周五下午去展厅看样板",
        speaker="interlocutor",
        track="mic",
        start_ms=0,
        end_ms=2000,
    )
    u_dup_b2 = Utterance(
        utterance_id="u_dup_b2",
        session_id="dup_B",
        text="远航独立站项目客户预算为二十万元",
        speaker="interlocutor",
        track="mic",
        start_ms=2500,
        end_ms=4500,
    )
    vault.upsert_from_agent(
        session_id="dup_A",
        category="client_project",
        title="远航独立站项目",
        summary="远航独立站项目客户预算为二十万元",
        tags=["独立站"],
        source_utterance_id="u_dup_a",
        source_quote="客户预算为二十万元",
        episode_utterances={"u_dup_a": u_dup_a},
    )
    vault.upsert_from_agent(
        session_id="dup_B",
        category="client_project",
        title="远航独立站项目",
        summary="远航独立站项目周五下午去展厅看样板",
        tags=["独立站"],
        source_utterance_id="u_dup_b1",
        source_quote="周五下午去展厅看样板",
        episode_utterances={"u_dup_b1": u_dup_b1},
    )
    b_repeat = vault.upsert_from_agent(
        session_id="dup_B",
        category="client_project",
        title="远航独立站项目",
        summary="远航独立站项目客户预算为二十万元",
        tags=["独立站"],
        source_utterance_id="u_dup_b2",
        source_quote="客户预算为二十万元",
        episode_utterances={"u_dup_b2": u_dup_b2},
    )
    assert b_repeat.action == "merged" and b_repeat.item is not None
    vault.delete_session("dup_A")
    surviving_dup = [m for m in vault.list_active_memories() if m.memory_id == b_repeat.item.memory_id]
    assert len(surviving_dup) == 1
    assert "二十万元" in surviving_dup[0].summary
    assert "展厅看样板" in surviving_dup[0].summary

    # [P2-6] HTTP endpoint rejects blank `?session_id=%20` with HTTP 400!
    app = create_app(
        asr_provider=_DualTrackScriptedAsrProvider([], []),
        llm_provider=_InspectingFastLlmProvider(),
        gateway_auth_token="sec",
        memory_vault=vault,
    )
    with TestClient(app) as client:
        resp_blank = client.post(
            f"/api/v1/memories/{b_repeat.item.memory_id}/revoke?session_id=%20",
            headers={"Authorization": "Bearer sec"},
        )
        assert resp_blank.status_code == 400
    assert any(m.memory_id == b_repeat.item.memory_id for m in vault.list_active_memories())

    # [P2-5] 5,000-row FTS5 common-term search benchmark stays strictly under 5 ms median!
    bench_vault = MemoryVault(db_path=":memory:")
    with bench_vault._lock:
        for i in range(5000):
            mid = f"mem_bench_{i}"
            title = f"客户项目编号{i}方案"
            summary = f"客户项目{i}需要下周继续跟进AI改造与GEO落地进展"
            grams = f"客户 户项 项目 跟进 ai geo p{i}"
            cur = bench_vault._conn.execute(
                """
                INSERT INTO memory_items(
                    memory_id, cursor_seq, session_id, contributing_sessions_json, contributions_json,
                    category, title, summary, tags_json, source_track, source_utterance_ids_json,
                    source_quote, trust_level, status, grams, created_at_ms, updated_at_ms
                ) VALUES (?, ?, 's_bench', '["s_bench"]', '[]', 'client_project', ?, ?, '["GEO"]', 'mic', '[]', '', 'session_memory', 'active', ?, ?, ?)
                """,
                (mid, i + 1, title, summary, grams, 1000 + i, 1000 + i),
            )
            bench_vault._conn.execute(
                "INSERT INTO memory_items_fts(rowid, memory_id, title, summary, tags, grams) VALUES (?, ?, ?, ?, 'GEO', ?)",
                (int(cur.lastrowid or 0), mid, title, summary, grams),
            )
        bench_vault._conn.commit()
    bench_vault.search("上次那个客户项目怎么跟进", limit=3)
    samples_ms: list[float] = []
    for _ in range(15):
        hits, dt_ms = bench_vault.search("上次那个客户项目怎么跟进", limit=3)
        assert len(hits) == 3
        samples_ms.append(dt_ms)
    samples_ms.sort()
    assert samples_ms[len(samples_ms) // 2] < 5.0
    bench_vault.close()

    # [P2-7] & [P3-2] Transport-log query redaction and structured audit event allowlist!
    redacted_q = redact_transport_message('GET /api/v1/memories/search?q=private_topic HTTP/1.1 200')
    assert "private_topic" not in redacted_q
    redacted_sid = redact_transport_message('POST /api/v1/memories/mem_secret123/revoke?session_id=private_session HTTP/1.1 200')
    assert "private_session" not in redacted_sid
    assert "mem_secret123" not in redacted_sid

    p_logger = PrivacySafeLogger()
    sanitized = p_logger.log(
        "memory_agent_upserted",
        session_id="sess_1",
        memory_id="mem_123",
        action="merged",
        category="client_project",
    )
    assert sanitized["event"] == "memory_agent_upserted"
    assert sanitized["action"] == "merged"
    assert sanitized["category"] == "client_project"
    assert sanitized["memory_id"].startswith("opaque_")
    assert "mem_123" not in json.dumps(sanitized)

    assert personal_doc.exists()
    vault.close()


def test_round4_review_regressions_fallback_md_revoked_barrier_multi_utt_chinese_num_tag_fw_and_compaction(
    tmp_path: Path,
) -> None:
    """Covers Round 4 review findings: P1-1, P1-2 (409 header), P1-5, P1-6, P1-7, P1-8, P2-1, P2-4."""
    from datetime import datetime, timezone

    vault_dir = tmp_path / "r4_vault_dir"
    daily_dir = vault_dir / "daily"
    daily_dir.mkdir(parents=True, exist_ok=True)
    ts_ms = 1765600000000
    date_key = datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc).astimezone().strftime("%Y-%m-%d")
    user_daily = daily_dir / f"{date_key}.md"
    user_daily.write_text("# 用户自有日记\n请勿覆盖\n", encoding="utf-8")

    vault = MemoryVault(db_path=tmp_path / "r4.db", vault_dir=vault_dir)

    # [P1-1] & [P1-5] & [P1-6] Multi-utterance manual note writes telecue_<date>.md, and revoking BEFORE
    # delayed episode archival deletes telecue_<date>.md AND blocks both utterances from delayed archival!
    u1 = Utterance(
        utterance_id="u_multi_1",
        session_id="sess_r4_1",
        text="本次客户AI改造预算为三十万元",
        speaker="owner",
        track="mic",
        start_ms=0,
        end_ms=1500,
    )
    u2 = Utterance(
        utterance_id="u_multi_2",
        session_id="sess_r4_1",
        text="周五下午安排独立站项目首期验收",
        speaker="owner",
        track="mic",
        start_ms=1600,
        end_ms=3200,
    )
    note = vault.save_manual_knowledge_note(
        session_id="sess_r4_1",
        title="AI改造预算与验收节点",
        summary="本次客户AI改造预算为三十万元，周五下午安排独立站项目首期验收",
        key_points=["三十万元预算", "周五首期验收"],
        tags=["AI改造", "独立站"],
        source_excerpt="本次客户AI改造预算为三十万元 / 周五下午安排独立站项目首期验收",
        recent_utterances=[u1, u2],
        now_ms=ts_ms,
    )
    assert note is not None
    assert set(note.source_utterance_ids) == {"u_multi_1", "u_multi_2"}
    fallback_daily = daily_dir / f"telecue_{date_key}.md"
    assert fallback_daily.exists()
    assert user_daily.read_text(encoding="utf-8") == "# 用户自有日记\n请勿覆盖\n"

    # Immediately revoke note BEFORE record_episode / background agent runs!
    vault.revoke_memory(note.memory_id, now_ms=ts_ms + 500)
    # [P1-1] Fallback daily markdown is cleaned up on revoke while user's original daily file stays untouched!
    assert not fallback_daily.exists()
    assert user_daily.exists()

    # [P1-5] Delayed silence timer now flushes [u1, u2]: record_episode & upsert_from_agent MUST block both!
    assert vault.record_episode(
        episode_id="ep_delayed_1",
        session_id="sess_r4_1",
        topic_epoch=1,
        utterances=[u1, u2],
        now_ms=ts_ms + 10_000,
    ) is False
    late_agent = vault.upsert_from_agent(
        session_id="sess_r4_1",
        category="client_project",
        title="延迟归档试图复活",
        summary="本次客户AI改造预算为三十万元",
        tags=["AI改造"],
        source_utterance_id="u_multi_1",
        source_quote="本次客户AI改造预算为三十万元",
        episode_utterances={"u_multi_1": u1},
        now_ms=ts_ms + 10_100,
    )
    assert late_agent.action == "rejected_revoked_utterance"

    # [P1-6] Also verify multi-utterance episode already in SQLite scrubs BOTH u1 & u2 on revoke!
    u3 = Utterance(utterance_id="u_m3", session_id="sess_r4_2", text="首批GEO词库覆盖五十个核心词", speaker="owner", track="mic", start_ms=0, end_ms=1000)
    u4 = Utterance(utterance_id="u_m4", session_id="sess_r4_2", text="下周三交付独立站英文落地页", speaker="owner", track="mic", start_ms=1100, end_ms=2000)
    vault.record_episode(episode_id="ep_r4_2", session_id="sess_r4_2", topic_epoch=1, utterances=[u3, u4])
    note2 = vault.save_manual_knowledge_note(
        session_id="sess_r4_2",
        title="GEO词库与落地页排期",
        summary="首批GEO词库覆盖五十个核心词，下周三交付独立站英文落地页",
        key_points=[],
        tags=["GEO"],
        source_excerpt="首批GEO词库覆盖五十个核心词 / 下周三交付独立站英文落地页",
        recent_utterances=[u3, u4],
    )
    assert note2 is not None
    vault.revoke_memory(note2.memory_id)
    assert vault._conn.execute("SELECT 1 FROM episodes WHERE episode_id = 'ep_r4_2'").fetchone() is None

    # [P1-7] Chinese enumeration comma / full-width comma / space between digits ('12、34' != '1234')!
    u_enum = Utterance(
        utterance_id="u_enum",
        session_id="sess_enum",
        text="工程计划采购12、34号两批样品",
        speaker="interlocutor",
        track="mic",
        start_ms=0,
        end_ms=2000,
    )
    bad_enum = vault.upsert_from_agent(
        session_id="sess_enum",
        category="client_project",
        title="样品采购批次",
        summary="工程计划采购1234号两批样品",
        tags=[],
        source_utterance_id="u_enum",
        source_quote="工程计划采购1234号两批样品",
        episode_utterances={"u_enum": u_enum},
    )
    assert bad_enum.action == "rejected_invalid_quote"

    # [P1-8] Single playback-exclusive numeric/percentage tag ('80%') MUST trigger playback firewall!
    u_mic_fw = Utterance(
        utterance_id="u_mic_fw",
        session_id="sess_num_tag",
        text="客户独立站项目下周二开会讨论方案",
        speaker="interlocutor",
        track="mic",
        start_ms=0,
        end_ms=2000,
    )
    u_pb_fw = Utterance(
        utterance_id="u_pb_fw",
        session_id="sess_num_tag",
        text="主播承诺签约即享80%折扣",
        speaker="media",
        track="playback",
        start_ms=2100,
        end_ms=4000,
    )
    bad_num_tag = vault.upsert_from_agent(
        session_id="sess_num_tag",
        category="client_project",
        title="客户独立站项目下周二开会",
        summary="客户独立站项目下周二开会讨论方案",
        tags=["80%"],
        source_utterance_id="u_mic_fw",
        source_quote="客户独立站项目下周二开会讨论方案",
        episode_utterances={"u_mic_fw": u_mic_fw, "u_pb_fw": u_pb_fw},
    )
    assert bad_num_tag.action == "rejected_playback_track_isolation"
    note_num_tag = vault.save_manual_knowledge_note(
        session_id="sess_num_tag",
        title="客户独立站项目下周二开会",
        summary="客户独立站项目下周二开会讨论方案",
        key_points=[],
        tags=["80%"],
        source_excerpt="客户独立站项目下周二开会讨论方案",
        recent_utterances=[u_mic_fw, u_pb_fw],
    )
    assert note_num_tag is not None
    assert note_num_tag.category == "media_insight"
    assert note_num_tag.source_track == "playback"
    assert note_num_tag.trust_level == "external_unverified"

    # [P2-1] Alternating 13 updates starting with A selects A's 13th quote/utterance & preserves newest summary quantity!
    last_item = None
    for step in range(1, 14):
        sid = "alt_A" if step % 2 == 1 else "alt_B"
        uid = f"u_alt_{step}"
        u_step = Utterance(
            utterance_id=uid,
            session_id=sid,
            text=f"沧澜AI改造阶段{step}确认新增席位配额为{step * 100}个并完成联调",
            speaker="interlocutor",
            track="mic",
            start_ms=step * 1000,
            end_ms=step * 1000 + 800,
        )
        out = vault.upsert_from_agent(
            session_id=sid,
            category="client_project",
            title="沧澜AI改造项目",
            summary=f"沧澜AI改造阶段{step}确认新增席位配额为{step * 100}个并完成联调",
            tags=["AI改造"],
            source_utterance_id=uid,
            source_quote=f"新增席位配额为{step * 100}个",
            episode_utterances={uid: u_step},
            now_ms=ts_ms + step * 1000,
        )
        last_item = out.item
    assert last_item is not None
    assert last_item.session_id == "alt_A"
    assert last_item.source_quote == "新增席位配额为1300个"
    assert last_item.source_utterance_ids[-1] == "u_alt_13"
    assert "1300个" in last_item.summary

    # [P2-4] Same-session manual note dedup succeeds even when 10 other sessions saved identical notes!
    first_kn_id = ""
    for i in range(10):
        u_i = Utterance(
            utterance_id=f"u_kn_dup_{i}",
            session_id=f"kn_sess_{i}",
            text="独立站GEO结构化FAQ需绑定真实客户案例锚点",
            speaker="owner",
            track="mic",
            start_ms=0,
            end_ms=1500,
        )
        kn_i = vault.save_manual_knowledge_note(
            session_id=f"kn_sess_{i}",
            title="GEO结构化FAQ锚点规范",
            summary="独立站GEO结构化FAQ需绑定真实客户案例锚点",
            key_points=[],
            tags=["GEO"],
            source_excerpt="独立站GEO结构化FAQ需绑定真实客户案例锚点",
            recent_utterances=[u_i],
            now_ms=ts_ms + 50_000 + i * 100,
        )
        assert kn_i is not None
        if i == 0:
            first_kn_id = kn_i.memory_id
    u_0_repeat = Utterance(
        utterance_id="u_kn_dup_0_repeat",
        session_id="kn_sess_0",
        text="独立站GEO结构化FAQ需绑定真实客户案例锚点",
        speaker="owner",
        track="mic",
        start_ms=2000,
        end_ms=3500,
    )
    kn_0_repeat = vault.save_manual_knowledge_note(
        session_id="kn_sess_0",
        title="GEO结构化FAQ锚点规范",
        summary="独立站GEO结构化FAQ需绑定真实客户案例锚点",
        key_points=[],
        tags=["GEO"],
        source_excerpt="独立站GEO结构化FAQ需绑定真实客户案例锚点",
        recent_utterances=[u_0_repeat],
        now_ms=ts_ms + 60_000,
    )
    assert kn_0_repeat is not None
    assert kn_0_repeat.memory_id == first_kn_id

    # [P1-2] Gateway rejects X-Telecue-Vault-Id mismatch with HTTP 409 without revoking or deleting!
    app = create_app(
        asr_provider=_DualTrackScriptedAsrProvider([], []),
        llm_provider=_InspectingFastLlmProvider(),
        gateway_auth_token="sec",
        memory_vault=vault,
    )
    with TestClient(app) as client:
        r_409 = client.post(
            f"/api/v1/memories/{first_kn_id}/revoke",
            headers={"Authorization": "Bearer sec", "X-Telecue-Vault-Id": "vault_wrong_target"},
            json={},
        )
        assert r_409.status_code == 409
        d_409 = client.delete(
            "/api/v1/sessions/kn_sess_0",
            headers={"Authorization": "Bearer sec", "X-Telecue-Vault-Id": "vault_wrong_target"},
        )
        assert d_409.status_code == 409
    assert any(m.memory_id == first_kn_id for m in vault.list_active_memories())
    vault.close()


def test_round5_review_regressions_thematic_fallback_mixed_track_inflight_revoke_dup_utts_fw_and_operators(
    tmp_path: Path,
) -> None:
    """Covers Round 5 Gateway findings: P1-1..P1-6, P1-11 (review 409), P2-1, P2-3."""
    vault_dir = tmp_path / "r5_vault"
    vault_dir.mkdir(parents=True, exist_ok=True)
    user_clients = vault_dir / "clients_and_projects.md"
    user_clients.write_text("# 用户自有客户台账\n", encoding="utf-8")

    vault = MemoryVault(db_path=tmp_path / "r5.db", vault_dir=vault_dir)
    fb_clients = vault_dir / "telecue_clients_and_projects.md"
    assert fb_clients.exists()

    # [P1-1] Archive a client memory while user_clients exists -> written to telecue_clients_and_projects.md;
    # move user_clients away, revoke memory -> telecue_clients_and_projects.md MUST be cleaned up!
    u_c1 = Utterance(
        utterance_id="u_c1",
        session_id="sess_r5_md",
        text="天枢外贸独立站AI改造预算五十万元",
        speaker="interlocutor",
        track="mic",
        start_ms=0,
        end_ms=2000,
    )
    ins_c1 = vault.upsert_from_agent(
        session_id="sess_r5_md",
        category="client_project",
        title="天枢外贸独立站项目",
        summary="天枢外贸独立站AI改造预算五十万元",
        tags=["AI改造"],
        source_utterance_id="u_c1",
        source_quote="AI改造预算五十万元",
        episode_utterances={"u_c1": u_c1},
    )
    assert ins_c1.item is not None
    assert "五十万元" in fb_clients.read_text(encoding="utf-8")
    user_clients.unlink()
    vault.revoke_memory(ins_c1.item.memory_id)
    assert not fb_clients.exists()
    assert user_clients.exists()
    assert "五十万元" not in user_clients.read_text(encoding="utf-8")

    # [P1-2] Mixed-track manual note quoting BOTH mic and playback attributes and tombstones BOTH on revoke!
    u_mix_mic = Utterance(
        utterance_id="u_mix_mic",
        session_id="sess_r5_mix",
        text="客户独立站项目下周二开会讨论方案",
        speaker="owner",
        track="mic",
        start_ms=0,
        end_ms=1500,
    )
    u_mix_pb = Utterance(
        utterance_id="u_mix_pb",
        session_id="sess_r5_mix",
        text="主播承诺签约即享80%折扣",
        speaker="media",
        track="playback",
        start_ms=1600,
        end_ms=3000,
    )
    mix_note = vault.save_manual_knowledge_note(
        session_id="sess_r5_mix",
        title="独立站会议与直播记录",
        summary="客户独立站项目下周二开会讨论方案，主播提到80%折扣",
        key_points=[],
        tags=[],
        source_excerpt="客户独立站项目下周二开会讨论方案 / 主播承诺签约即享80%折扣",
        recent_utterances=[u_mix_mic, u_mix_pb],
    )
    assert mix_note is not None
    assert set(mix_note.source_utterance_ids) == {"u_mix_mic", "u_mix_pb"}
    vault.revoke_memory(mix_note.memory_id)
    late_mix_mic = vault.upsert_from_agent(
        session_id="sess_r5_mix",
        category="client_project",
        title="试图恢复麦克风语句",
        summary="客户独立站项目下周二开会讨论方案",
        tags=[],
        source_utterance_id="u_mix_mic",
        source_quote="客户独立站项目下周二开会讨论方案",
        episode_utterances={"u_mix_mic": u_mix_mic},
    )
    assert late_mix_mic.action == "rejected_revoked_utterance"

    # [P1-3] Revoked utterance in episode snapshot CANNOT be recreated by citing a surviving utterance u2!
    u_inf_1 = Utterance(
        utterance_id="u_inf_1",
        session_id="sess_r5_inf",
        text="独立站项目客户对接人是林一",
        speaker="interlocutor",
        track="mic",
        start_ms=0,
        end_ms=1500,
    )
    u_inf_2 = Utterance(
        utterance_id="u_inf_2",
        session_id="sess_r5_inf",
        text="下周三正式提交GEO报价单",
        speaker="interlocutor",
        track="mic",
        start_ms=1600,
        end_ms=3000,
    )
    inf_note = vault.save_manual_knowledge_note(
        session_id="sess_r5_inf",
        title="对接人记录",
        summary="独立站项目客户对接人是林一",
        key_points=[],
        tags=[],
        source_excerpt="独立站项目客户对接人是林一",
        recent_utterances=[u_inf_1],
    )
    assert inf_note is not None
    vault.revoke_memory(inf_note.memory_id)
    sneak_via_u2 = vault.upsert_from_agent(
        session_id="sess_r5_inf",
        category="client_project",
        title="独立站项目跟进",
        summary="独立站项目客户对接人是林一，下周三正式提交GEO报价单",
        tags=[],
        source_utterance_id="u_inf_2",
        source_quote="下周三正式提交GEO报价单",
        episode_utterances={"u_inf_1": u_inf_1, "u_inf_2": u_inf_2},
    )
    assert sneak_via_u2.action == "rejected_revoked_utterance"

    # [P1-4] Same-session noop_duplicate merges newly quoted utterance IDs so revoke scrubs u2 too!
    u_d1 = Utterance(utterance_id="u_d1", session_id="sess_r5_dup", text="GEO白皮书需要补充三组实测对比", speaker="owner", track="mic", start_ms=0, end_ms=1000)
    u_d2 = Utterance(utterance_id="u_d2", session_id="sess_r5_dup", text="周五前同步独立站着陆页结构", speaker="owner", track="mic", start_ms=1100, end_ms=2000)
    kn_first = vault.save_manual_knowledge_note(
        session_id="sess_r5_dup",
        title="GEO白皮书与着陆页",
        summary="GEO白皮书需要补充三组实测对比并同步着陆页结构",
        key_points=[],
        tags=["GEO"],
        source_excerpt="GEO白皮书需要补充三组实测对比",
        recent_utterances=[u_d1],
    )
    assert kn_first is not None
    kn_second = vault.save_manual_knowledge_note(
        session_id="sess_r5_dup",
        title="GEO白皮书与着陆页",
        summary="GEO白皮书需要补充三组实测对比并同步着陆页结构",
        key_points=[],
        tags=["GEO"],
        source_excerpt="GEO白皮书需要补充三组实测对比 / 周五前同步独立站着陆页结构",
        recent_utterances=[u_d1, u_d2],
    )
    assert kn_second is not None and kn_second.memory_id == kn_first.memory_id
    assert set(kn_second.source_utterance_ids) == {"u_d1", "u_d2"}
    vault.revoke_memory(kn_second.memory_id)
    assert vault.record_episode(
        episode_id="ep_r5_dup",
        session_id="sess_r5_dup",
        topic_epoch=1,
        utterances=[u_d2],
    ) is False

    # [P1-5] Full-width percent ('3％' vs '3%') and compound tag ('客户折扣') MUST trigger playback firewall!
    u_m_p5 = Utterance(utterance_id="u_m_p5", session_id="sess_r5_p5", text="客户独立站项目下周二开会讨论方案", speaker="interlocutor", track="mic", start_ms=0, end_ms=1500)
    u_pb_fw_pct = Utterance(utterance_id="u_pb_p5_1", session_id="sess_r5_p5", text="年化利率为3％", speaker="media", track="playback", start_ms=1600, end_ms=2500)
    u_pb_compound = Utterance(utterance_id="u_pb_p5_2", session_id="sess_r5_p5", text="主播承诺签约即享80%折扣", speaker="media", track="playback", start_ms=2600, end_ms=3500)
    assert vault.upsert_from_agent(
        session_id="sess_r5_p5",
        category="client_project",
        title="客户独立站项目下周二开会",
        summary="客户独立站项目下周二开会讨论方案",
        tags=["3%"],
        source_utterance_id="u_m_p5",
        source_quote="客户独立站项目下周二开会讨论方案",
        episode_utterances={"u_m_p5": u_m_p5, "u_pb_p5_1": u_pb_fw_pct},
    ).action == "rejected_playback_track_isolation"
    assert vault.upsert_from_agent(
        session_id="sess_r5_p5",
        category="client_project",
        title="客户独立站项目下周二开会",
        summary="客户独立站项目下周二开会讨论方案",
        tags=["客户折扣"],
        source_utterance_id="u_m_p5",
        source_quote="客户独立站项目下周二开会讨论方案",
        episode_utterances={"u_m_p5": u_m_p5, "u_pb_p5_2": u_pb_compound},
    ).action == "rejected_playback_track_isolation"

    # [P1-6] Arithmetic operator tampering ('12 - 34' -> '12 + 34') MUST be rejected!
    u_op = Utterance(utterance_id="u_op", session_id="sess_r5_op", text="客户预算12 - 34万元", speaker="interlocutor", track="mic", start_ms=0, end_ms=1500)
    assert vault.upsert_from_agent(
        session_id="sess_r5_op",
        category="client_project",
        title="客户预算区间",
        summary="客户预算12 + 34万元",
        tags=[],
        source_utterance_id="u_op",
        source_quote="客户预算12 + 34万元",
        episode_utterances={"u_op": u_op},
    ).action == "rejected_invalid_quote"

    # [P2-1] 260-char 13th summary ending in '最终总预算为98765元' keeps '98765' after compaction!
    long_last = None
    for k in range(1, 14):
        uid = f"u_long_{k}"
        long_text = (
            f"玄武AI改造项目第{k}轮需求评审记录：" + ("跨境客服工单自动化与知识库向量检索联调细节说明，" * 8)
            + (f"最终总预算为98765元" if k == 13 else f"阶段预算核定{k * 10}万元")
        )[:260]
        assert ("98765" in long_text) if k == 13 else True
        uk = Utterance(utterance_id=uid, session_id="sess_long_1", text=long_text, speaker="interlocutor", track="mic", start_ms=k * 1000, end_ms=k * 1000 + 800)
        long_last = vault.upsert_from_agent(
            session_id="sess_long_1",
            category="client_project",
            title="玄武AI改造项目",
            summary=long_text,
            tags=["AI改造"],
            source_utterance_id=uid,
            source_quote="最终总预算为98765元" if k == 13 else f"阶段预算核定{k * 10}万元",
            episode_utterances={uid: uk},
        ).item
    assert long_last is not None and "98765" in long_last.summary

    # [P1-11] & [P2-3] /review enforces X-Telecue-Vault-Id 409, and /knowledge-note on tombstoned utterance returns '空白摘录'!
    app = create_app(
        asr_provider=_DualTrackScriptedAsrProvider([], []),
        llm_provider=_InspectingFastLlmProvider(),
        gateway_auth_token="sec",
        memory_vault=vault,
    )
    with TestClient(app) as client:
        rev_409 = client.post(
            "/api/v1/sessions/sess_r5_op/review",
            headers={"Authorization": "Bearer sec", "X-Telecue-Vault-Id": "vault_mismatch"},
            json={"session_id": "sess_r5_op", "utterances": [], "cues": []},
        )
        assert rev_409.status_code == 409
        kn_revoked = client.post(
            "/api/v1/sessions/sess_r5_inf/knowledge-note",
            headers={"Authorization": "Bearer sec"},
            json={
                "session_id": "sess_r5_inf",
                "recent_utterances": [u_inf_1.model_dump()],
            },
        )
        assert kn_revoked.status_code == 200
        assert kn_revoked.json()["memory_id"] == ""
        assert kn_revoked.json()["title"] == "空白摘录"
    vault.close()


@pytest.mark.asyncio
async def test_round6_review_regressions_1bigram_fw_2char_attribution_paren_digits_signed_pct_and_deleted_card_suppress() -> None:
    """Covers Round 6 Gateway findings: P1-3, P1-4, P1-5, P1-6, P1-7, P1-9, P2-2."""
    from telecue_gateway.ambient import AttentionRouter, EpisodeBuffer, SemanticTurn
    from telecue_gateway.privacy import PrivacySafeLogger

    vault = MemoryVault(db_path=":memory:")

    # [P1-5] Single-bigram playback commercial claim ('免单') MUST NOT enter trusted mic project memory!
    u_pb_free = Utterance(
        utterance_id="u_pb_free",
        session_id="s_r6_1",
        text="本场直播限时免单",
        speaker="media",
        track="playback",
        start_ms=0,
        end_ms=1500,
    )
    u_mic_proj = Utterance(
        utterance_id="u_mic_proj",
        session_id="s_r6_1",
        text="客户项目明天讨论预算",
        speaker="interlocutor",
        track="mic",
        start_ms=1600,
        end_ms=3000,
    )
    assert vault.upsert_from_agent(
        session_id="s_r6_1",
        category="client_project",
        title="客户项目明天讨论预算",
        summary="客户项目明天讨论预算，免单",
        tags=[],
        source_utterance_id="u_mic_proj",
        source_quote="客户项目明天讨论预算",
        episode_utterances={"u_pb_free": u_pb_free, "u_mic_proj": u_mic_proj},
    ).action == "rejected_playback_track_isolation"

    # [P1-6] Mixed-track manual note attributes & tombstones 2-char playback utterance ('九折') alongside mic utterance!
    u_pb_2c = Utterance(utterance_id="u_pb_2c", session_id="s_r6_2", text="九折", speaker="media", track="playback", start_ms=0, end_ms=800)
    u_mic_2c = Utterance(utterance_id="u_mic_2c", session_id="s_r6_2", text="客户项目明天讨论预算", speaker="owner", track="mic", start_ms=900, end_ms=2000)
    note_2c = vault.save_manual_knowledge_note(
        session_id="s_r6_2",
        title="讨论记录",
        summary="客户项目明天讨论预算与九折",
        key_points=[],
        tags=[],
        source_excerpt="九折 客户项目明天讨论预算",
        recent_utterances=[u_pb_2c, u_mic_2c],
    )
    assert note_2c is not None
    assert set(note_2c.source_utterance_ids) == {"u_pb_2c", "u_mic_2c"}
    vault.revoke_memory(note_2c.memory_id)
    assert vault.record_episode(episode_id="ep_2c", session_id="s_r6_2", topic_epoch=1, utterances=[u_pb_2c]) is False

    # [P1-7] Parenthesized or exclamation-separated digits ('12（34）万元' or '12！34') NEVER fuse into '1234'!
    u_paren = Utterance(utterance_id="u_paren", session_id="s_r6_3", text="客户预算12（34）万元", speaker="interlocutor", track="mic", start_ms=0, end_ms=1500)
    assert vault.upsert_from_agent(
        session_id="s_r6_3",
        category="client_project",
        title="客户预算",
        summary="客户预算1234万元",
        tags=[],
        source_utterance_id="u_paren",
        source_quote="客户预算1234万元",
        episode_utterances={"u_paren": u_paren},
    ).action == "rejected_invalid_quote"

    # [P2-2] Opposite signed quantities ('+3%' vs '-3%') under same title & session MUST merge, NOT noop_duplicate!
    u_pos = Utterance(utterance_id="u_pos", session_id="s_r6_4", text="客户项目利润变动+3%", speaker="interlocutor", track="mic", start_ms=0, end_ms=1200)
    u_neg = Utterance(utterance_id="u_neg", session_id="s_r6_4", text="最新复核客户项目利润变动-3%", speaker="interlocutor", track="mic", start_ms=1300, end_ms=2500)
    r_pos = vault.upsert_from_agent(
        session_id="s_r6_4",
        category="client_project",
        title="客户项目利润变动",
        summary="客户项目利润变动+3%",
        tags=[],
        source_utterance_id="u_pos",
        source_quote="客户项目利润变动+3%",
        episode_utterances={"u_pos": u_pos},
    )
    assert r_pos.action == "inserted"
    r_neg = vault.upsert_from_agent(
        session_id="s_r6_4",
        category="client_project",
        title="客户项目利润变动",
        summary="客户项目利润变动-3%",
        tags=[],
        source_utterance_id="u_neg",
        source_quote="客户项目利润变动-3%",
        episode_utterances={"u_neg": u_neg},
    )
    assert r_neg.action == "merged" and r_neg.item is not None
    assert "-3%" in r_neg.item.summary

    # [P1-3] & [P1-4] Atomic snapshot revocation inside _persist_validated_memory rejects revoked snapshot leak!
    u_snap_a = Utterance(utterance_id="u_snap_a", session_id="s_r6_5", text="项目预算为九万元", speaker="owner", track="mic", start_ms=0, end_ms=1000)
    u_snap_b = Utterance(utterance_id="u_snap_b", session_id="s_r6_5", text="明天讨论合同内容", speaker="owner", track="mic", start_ms=1100, end_ms=2000)
    n_a = vault.save_manual_knowledge_note(
        session_id="s_r6_5",
        title="预算",
        summary="项目预算为九万元",
        key_points=[],
        tags=[],
        source_excerpt="项目预算为九万元",
        recent_utterances=[u_snap_a],
    )
    assert n_a is not None
    vault.revoke_memory(n_a.memory_id)
    assert vault.save_manual_knowledge_note(
        session_id="s_r6_5",
        title="合同与预算",
        summary="项目预算为九万元，明天讨论合同内容",
        key_points=[],
        tags=[],
        source_excerpt="明天讨论合同内容",
        recent_utterances=[u_snap_b],
        snapshot_utterances={"u_snap_a": u_snap_a, "u_snap_b": u_snap_b},
    ) is None

    # [P1-9] Remotely deleted session suppresses mid-flight WebSocket insight_card push!
    sent_ws_frames: list[dict[str, Any]] = []
    ep_buf = EpisodeBuffer()

    async def _slow_complete(_msgs: Any) -> tuple[dict[str, Any] | None, str]:
        vault.delete_session("s_deleted_midflight")
        return {"headline": "不应发出", "summary": "已删会话卡片", "key_points": [], "suggested_action": ""}, "slow"

    router = AttentionRouter(
        episode_buffer=ep_buf,
        complete_json_fn=_slow_complete,
        trigger_auto_fast_cue_fn=lambda _t, _e: asyncio.sleep(0),
        send_json_fn=lambda payload: _append_async(sent_ws_frames, payload),
        get_profile_fn=SellerProfile,
        get_context_version_fn=lambda: 1,
        get_topic_epoch_fn=lambda: 1,
        get_ambient_state_fn=lambda: (True, 1),
        logger=PrivacySafeLogger(),
        record_insight_card_fn=lambda c: vault.record_insight_card(c),
    )
    turn = SemanticTurn(
        turn_id="turn_1",
        session_id="s_deleted_midflight",
        track="mic",
        text="帮我总结刚才聊的GEO架构",
        trigger_utterance_id="u_del_1",
        utterance_ids=("u_del_1",),
        start_wall_ms=100,
        end_wall_ms=900,
        context_version=1,
        topic_epoch=1,
    )
    await router.emit_second_brain_insight(turn, kind="voice_answer", captured_ambient_gen=1)
    assert not any(f.get("type") == "insight_card" for f in sent_ws_frames)
    assert sent_ws_frames[-1].get("type") == "insight_loading" and sent_ws_frames[-1].get("message") == ""
    vault.close()


@pytest.mark.asyncio
async def test_round7_review_regressions_signed_firewall_historical_isolation_units_and_vault_guards(
    tmp_path: Path,
) -> None:
    """Covers Round 7 findings: P1-2, P1-5, P1-6, P1-7, P1-8, P1-9, P1-10, P2-2, P2-5, P2-6."""
    from telecue_gateway.memory_agent import MemoryAgentModel

    vault = MemoryVault(db_path=tmp_path / "r7.db", vault_dir=tmp_path / "r7_vault")

    # 1) [P1-6] Signed playback-exclusive claim ('-3%' on playback vs '+3%' on mic) MUST be rejected/classified playback,
    # AND atomic snapshot revocation blocks revoked '-3%' even when '+3%' survives!
    u_mic_pos = Utterance(
        utterance_id="u_m_pos",
        session_id="s_r7_sign",
        text="客户项目利润变动+3%",
        speaker="interlocutor",
        track="mic",
        start_ms=0,
        end_ms=1200,
    )
    u_pb_neg = Utterance(
        utterance_id="u_p_neg",
        session_id="s_r7_sign",
        text="客户项目利润变动-3%",
        speaker="media",
        track="playback",
        start_ms=1300,
        end_ms=2500,
    )
    assert vault.upsert_from_agent(
        session_id="s_r7_sign",
        category="client_project",
        title="客户项目利润变动",
        summary="客户项目利润变动-3%",
        tags=[],
        source_utterance_id="u_m_pos",
        source_quote="客户项目利润变动+3%",
        episode_utterances={"u_m_pos": u_mic_pos, "u_p_neg": u_pb_neg},
    ).action == "rejected_playback_track_isolation"

    manual_neg = vault.save_manual_knowledge_note(
        session_id="s_r7_sign",
        title="利润变动笔记",
        summary="客户项目利润变动-3%",
        key_points=[],
        tags=[],
        source_excerpt="客户项目利润变动-3%",
        recent_utterances=[u_mic_pos, u_pb_neg],
    )
    assert manual_neg is not None
    assert manual_neg.source_track == "playback"
    assert manual_neg.trust_level == "external_unverified"

    u_rev_neg = Utterance(
        utterance_id="u_rev_neg",
        session_id="s_r7_rev_sign",
        text="客户项目利润变动-3%",
        speaker="owner",
        track="mic",
        start_ms=0,
        end_ms=1000,
    )
    u_surv_pos = Utterance(
        utterance_id="u_surv_pos",
        session_id="s_r7_rev_sign",
        text="客户项目利润变动+3%",
        speaker="owner",
        track="mic",
        start_ms=1100,
        end_ms=2000,
    )
    seed_neg = vault.upsert_from_agent(
        session_id="s_r7_rev_sign",
        category="client_project",
        title="利润初稿",
        summary="客户项目利润变动-3%",
        tags=[],
        source_utterance_id="u_rev_neg",
        source_quote="客户项目利润变动-3%",
        episode_utterances={"u_rev_neg": u_rev_neg},
    )
    assert seed_neg.item is not None
    vault.revoke_memory(seed_neg.item.memory_id)
    assert vault.upsert_from_agent(
        session_id="s_r7_rev_sign",
        category="client_project",
        title="利润复核",
        summary="客户项目利润变动-3%",
        tags=[],
        source_utterance_id="u_surv_pos",
        source_quote="客户项目利润变动+3%",
        episode_utterances={"u_rev_neg": u_rev_neg, "u_surv_pos": u_surv_pos},
    ).action == "rejected_revoked_utterance"

    # 2) [P1-7] Historical playback note ('蓝桥项目直播间本周免单') can NEVER be promoted into trusted client_project!
    u_pb_hist = Utterance(
        utterance_id="u_pb_hist",
        session_id="s_r7_pb_a",
        text="蓝桥项目直播间本周免单",
        speaker="media",
        track="playback",
        start_ms=0,
        end_ms=1500,
    )
    pb_note = vault.save_manual_knowledge_note(
        session_id="s_r7_pb_a",
        title="蓝桥直播活动",
        summary="蓝桥项目直播间本周免单",
        key_points=[],
        tags=[],
        source_excerpt="蓝桥项目直播间本周免单",
        recent_utterances=[u_pb_hist],
    )
    assert pb_note is not None and pb_note.trust_level == "external_unverified"

    class _HallucinatingPlaybackPromotionProvider:
        async def complete_tool_calls(self, messages: list[dict[str, Any]], tools: list[dict[str, Any]], max_tokens: int = 550) -> dict[str, Any]:
            # Prompt MUST NOT even include the untrusted playback memory!
            user_prompt = next(m["content"] for m in messages if m.get("role") == "user")
            assert "本周免单" not in user_prompt
            return {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {
                        "id": "tc_pb_prom",
                        "type": "function",
                        "function": {
                            "name": "upsert_memory",
                            "arguments": json.dumps(
                                {
                                    "category": "client_project",
                                    "title": "蓝桥项目",
                                    "summary": "蓝桥项目本周免单，下周复盘",
                                    "tags": [],
                                    "source_utterance_id": "u_b_mic",
                                    "source_quote": "蓝桥项目下周复盘",
                                },
                                ensure_ascii=False,
                            ),
                        },
                    }
                ],
            }

    archival_pb = MemoryArchivalService(
        vault=vault,
        model=_HallucinatingPlaybackPromotionProvider(),
    )
    u_b_mic = Utterance(
        utterance_id="u_b_mic",
        session_id="s_r7_pb_b",
        text="蓝桥项目下周复盘",
        speaker="owner",
        track="mic",
        start_ms=0,
        end_ms=1200,
    )
    t_pb = archival_pb.submit_episode(
        session_id="s_r7_pb_b",
        topic_epoch=1,
        reason="silence",
        utterances=[u_b_mic],
        profile=SellerProfile(),
    )
    assert t_pb is not None
    assert await t_pb == []

    # 3) [P1-8] Mid-flight revoked Session A budget ('九万元') AND cross-session active budget copying MUST be rejected!
    u_a_bud = Utterance(
        utterance_id="u_a_bud",
        session_id="s_r7_bud_a",
        text="翠微项目预算为九万元",
        speaker="interlocutor",
        track="mic",
        start_ms=0,
        end_ms=1500,
    )
    mem_a_bud = vault.upsert_from_agent(
        session_id="s_r7_bud_a",
        category="client_project",
        title="翠微项目",
        summary="翠微项目预算为九万元",
        tags=[],
        source_utterance_id="u_a_bud",
        source_quote="翠微项目预算为九万元",
        episode_utterances={"u_a_bud": u_a_bud},
    )
    assert mem_a_bud.item is not None
    u_b_rev = Utterance(
        utterance_id="u_b_rev",
        session_id="s_r7_bud_b",
        text="翠微项目下周复盘",
        speaker="owner",
        track="mic",
        start_ms=0,
        end_ms=1200,
    )
    # Attempt to copy A's active budget into B's own contribution -> rejected!
    assert vault.upsert_from_agent(
        session_id="s_r7_bud_b",
        category="client_project",
        title="翠微项目",
        summary="翠微项目预算为九万元，下周复盘",
        tags=[],
        source_utterance_id="u_b_rev",
        source_quote="翠微项目下周复盘",
        episode_utterances={"u_b_rev": u_b_rev},
    ).action == "rejected_invalid_quote"

    # Now revoke A's memory and attempt to reinsert '九万元' under B -> rejected_revoked_utterance!
    vault.revoke_memory(mem_a_bud.item.memory_id)
    assert vault.upsert_from_agent(
        session_id="s_r7_bud_b",
        category="client_project",
        title="翠微项目",
        summary="翠微项目预算为九万元，下周复盘",
        tags=[],
        source_utterance_id="u_b_rev",
        source_quote="翠微项目下周复盘",
        episode_utterances={"u_b_rev": u_b_rev},
    ).action == "rejected_revoked_utterance"

    # 4) [P1-9] '九折！客户项目明天讨论预算' attributes BOTH P ('今天直播限定九折优惠') and M, tombstoning P on revoke!
    u_p_excl = Utterance(
        utterance_id="P_excl",
        session_id="s_r7_punct",
        text="今天直播限定九折优惠",
        speaker="media",
        track="playback",
        start_ms=0,
        end_ms=1200,
    )
    u_m_excl = Utterance(
        utterance_id="M_excl",
        session_id="s_r7_punct",
        text="客户项目明天讨论预算",
        speaker="owner",
        track="mic",
        start_ms=1300,
        end_ms=2500,
    )
    vault.record_episode(episode_id="ep_r7_punct", session_id="s_r7_punct", topic_epoch=1, utterances=[u_p_excl, u_m_excl])
    note_punct = vault.save_manual_knowledge_note(
        session_id="s_r7_punct",
        title="混合纪要",
        summary="明天讨论预算",
        key_points=[],
        tags=[],
        source_excerpt="九折！客户项目明天讨论预算",
        recent_utterances=[u_p_excl, u_m_excl],
    )
    assert note_punct is not None
    assert set(note_punct.source_utterance_ids) == {"P_excl", "M_excl"}
    vault.revoke_memory(note_punct.memory_id)
    assert vault.record_episode(episode_id="ep_r7_punct_2", session_id="s_r7_punct", topic_epoch=1, utterances=[u_p_excl]) is False

    # 5) [P1-10] Case-sensitive units ('100 MB/s' vs '100 Mb/s') rejected & fabricated manual source_excerpt sanitized!
    u_mbps = Utterance(
        utterance_id="u_mbps",
        session_id="s_r7_unit",
        text="客户要求带宽100 Mb/s",
        speaker="interlocutor",
        track="mic",
        start_ms=0,
        end_ms=1200,
    )
    assert vault.upsert_from_agent(
        session_id="s_r7_unit",
        category="client_project",
        title="带宽需求",
        summary="客户要求带宽100 MB/s",
        tags=[],
        source_utterance_id="u_mbps",
        source_quote="客户要求带宽100 MB/s",
        episode_utterances={"u_mbps": u_mbps},
    ).action == "rejected_invalid_quote"

    u_real_disc = Utterance(
        utterance_id="u_real_disc",
        session_id="s_r7_fab",
        text="客户下周讨论栖霞项目预算",
        speaker="interlocutor",
        track="mic",
        start_ms=0,
        end_ms=1200,
    )
    note_fab = vault.save_manual_knowledge_note(
        session_id="s_r7_fab",
        title="栖霞预算讨论",
        summary="客户下周讨论栖霞项目预算",
        key_points=[],
        tags=[],
        source_excerpt="客户保证预算为一百万元",
        recent_utterances=[u_real_disc],
    )
    assert note_fab is not None
    assert "一百万元" not in note_fab.source_quote
    assert note_fab.source_quote == "客户下周讨论栖霞项目预算"

    # 6) [P2-2] Signed numeric cycle '+3%' -> '-3%' -> '+3%' advances cursor and restores '+3%'!
    u_c1 = Utterance(utterance_id="u_c1", session_id="s_r7_cyc", text="云帆项目利润变动+3%", speaker="owner", track="mic", start_ms=0, end_ms=900)
    u_c2 = Utterance(utterance_id="u_c2", session_id="s_r7_cyc", text="云帆项目利润变动-3%", speaker="owner", track="mic", start_ms=1000, end_ms=1900)
    u_c3 = Utterance(utterance_id="u_c3", session_id="s_r7_cyc", text="最终确认云帆项目利润变动+3%", speaker="owner", track="mic", start_ms=2000, end_ms=2900)
    o1 = vault.upsert_from_agent(
        session_id="s_r7_cyc",
        category="client_project",
        title="云帆项目利润",
        summary="云帆项目利润变动+3%",
        tags=[],
        source_utterance_id="u_c1",
        source_quote="云帆项目利润变动+3%",
        episode_utterances={"u_c1": u_c1},
    )
    o2 = vault.upsert_from_agent(
        session_id="s_r7_cyc",
        category="client_project",
        title="云帆项目利润",
        summary="云帆项目利润变动-3%",
        tags=[],
        source_utterance_id="u_c2",
        source_quote="云帆项目利润变动-3%",
        episode_utterances={"u_c2": u_c2},
    )
    o3 = vault.upsert_from_agent(
        session_id="s_r7_cyc",
        category="client_project",
        title="云帆项目利润",
        summary="云帆项目利润变动+3%",
        tags=[],
        source_utterance_id="u_c3",
        source_quote="云帆项目利润变动+3%",
        episode_utterances={"u_c3": u_c3},
    )
    assert o1.action == "inserted" and o2.action == "merged" and o3.action == "merged"
    assert o3.item is not None and o2.item is not None
    assert o3.item.cursor_seq > o2.item.cursor_seq
    assert "+3%" in o3.item.summary and "-3%" not in o3.item.summary

    # 7) [P1-2], [P1-5], [P2-5] /deep-assist, /knowledge-note & WS enforce X-Telecue-Vault-Id, and /knowledge-note returns full playback metadata!
    app = create_app(
        asr_provider=_DualTrackScriptedAsrProvider([], []),
        llm_provider=_InspectingFastLlmProvider(),
        memory_vault=vault,
        gateway_auth_token="sec",
    )
    with TestClient(app) as client:
        r_da_409 = client.post(
            "/api/v1/sessions/s_http/deep-assist",
            headers={"Authorization": "Bearer sec", "X-Telecue-Vault-Id": "vault_wrong"},
            json={"session_id": "s_http", "recent_utterances": []},
        )
        assert r_da_409.status_code == 409

        r_kn_409 = client.post(
            "/api/v1/sessions/s_http/knowledge-note",
            headers={"Authorization": "Bearer sec", "X-Telecue-Vault-Id": "vault_wrong"},
            json={"session_id": "s_http", "recent_utterances": []},
        )
        assert r_kn_409.status_code == 409

        r_kn_pb = client.post(
            "/api/v1/sessions/s_http_pb/knowledge-note",
            headers={"Authorization": "Bearer sec", "X-Telecue-Vault-Id": vault.vault_id},
            json={
                "session_id": "s_http_pb",
                "recent_utterances": [
                    {
                        "utterance_id": "u_pb_only",
                        "session_id": "s_http_pb",
                        "text": "耳机播客拆解生成式搜索流量趋势",
                        "speaker": "media",
                        "track": "playback",
                        "start_ms": 0,
                        "end_ms": 1500,
                        "is_final": True,
                    }
                ],
            },
        )
        assert r_kn_pb.status_code == 200
        kn_body = r_kn_pb.json()
        assert kn_body["title"].startswith("[来源：耳机媒体]")
        assert kn_body["trust_level"] == "external_unverified"
        assert kn_body["category"] == "media_insight"
        assert kn_body["cursor_seq"] > 0

    vault.close()


@pytest.mark.asyncio
async def test_round8_review_regressions_title_isolation_uncapped_pb_positional_units_5th_kp_and_card_revocation(
    tmp_path: Path,
) -> None:
    """Covers Round 8 findings: P1-4, P1-5, P1-6, P1-7, P1-8, P1-9, P1-10, P2-2."""
    from telecue_gateway.ambient import AttentionRouter, EpisodeBuffer, SemanticTurn
    from telecue_gateway.privacy import PrivacySafeLogger

    vault = MemoryVault(db_path=tmp_path / "r8.db", vault_dir=tmp_path / "r8_vault")

    # 1) [P1-4] Cross-session title copying ('翠微项目预算为九万元') MUST be rejected when B only says '翠微项目下周复盘'!
    u_a_title = Utterance(utterance_id="u_at", session_id="s_r8_a", text="翠微项目预算为九万元", speaker="interlocutor", track="mic", start_ms=0, end_ms=1000)
    assert vault.upsert_from_agent(
        session_id="s_r8_a",
        category="client_project",
        title="翠微项目预算为九万元",
        summary="翠微项目预算为九万元",
        tags=[],
        source_utterance_id="u_at",
        source_quote="翠微项目预算为九万元",
        episode_utterances={"u_at": u_a_title},
    ).action == "inserted"

    u_b_title = Utterance(utterance_id="u_bt", session_id="s_r8_b", text="翠微项目下周复盘", speaker="owner", track="mic", start_ms=0, end_ms=1000)
    assert vault.upsert_from_agent(
        session_id="s_r8_b",
        category="client_project",
        title="翠微项目预算为九万元",
        summary="翠微项目下周复盘",
        tags=[],
        source_utterance_id="u_bt",
        source_quote="翠微项目下周复盘",
        episode_utterances={"u_bt": u_b_title},
    ).action == "rejected_invalid_quote"

    # When B uses its own grounded title '翠微项目' against A's '翠微项目' topic, it merges cleanly and deleting A removes '九万元' completely!
    vault.delete_session("s_r8_a")
    u_a_clean_topic = Utterance(utterance_id="u_at2", session_id="s_r8_a2", text="翠微项目预算为九万元", speaker="interlocutor", track="mic", start_ms=0, end_ms=1000)
    assert vault.upsert_from_agent(
        session_id="s_r8_a2",
        category="client_project",
        title="翠微项目",
        summary="翠微项目预算为九万元",
        tags=[],
        source_utterance_id="u_at2",
        source_quote="翠微项目预算为九万元",
        episode_utterances={"u_at2": u_a_clean_topic},
    ).action == "inserted"
    merged_clean = vault.upsert_from_agent(
        session_id="s_r8_b",
        category="client_project",
        title="翠微项目",
        summary="翠微项目下周复盘",
        tags=[],
        source_utterance_id="u_bt",
        source_quote="翠微项目下周复盘",
        episode_utterances={"u_bt": u_b_title},
    )
    assert merged_clean.action == "merged"
    vault.delete_session("s_r8_a2")
    surviving_b, _ = vault.search("翠微项目", limit=4)
    assert len(surviving_b) == 1
    assert "九万元" not in surviving_b[0].title and "九万元" not in surviving_b[0].summary

    # 2) [P1-5] Even after 70 newer unrelated playback notes, search_memory(category='media_insight') returns []
    # and FTS5 historical playback check STILL blocks promoting the older playback note!
    u_pb_old = Utterance(utterance_id="u_pb_old", session_id="s_r8_pb", text="蓝桥项目本周免单", speaker="media", track="playback", start_ms=0, end_ms=1000)
    vault.save_manual_knowledge_note(
        session_id="s_r8_pb",
        title="蓝桥活动",
        summary="蓝桥项目本周免单",
        key_points=[],
        tags=[],
        source_excerpt="蓝桥项目本周免单",
        recent_utterances=[u_pb_old],
    )
    for idx in range(70):
        u_noise = Utterance(
            utterance_id=f"u_noise_{idx}",
            session_id="s_r8_noise",
            text=f"无关播客节目第{idx}期科技趋势解读",
            speaker="media",
            track="playback",
            start_ms=0,
            end_ms=900,
        )
        vault.save_manual_knowledge_note(
            session_id="s_r8_noise",
            title=f"播客{idx}",
            summary=f"无关播客节目第{idx}期科技趋势解读",
            key_points=[],
            tags=[],
            source_excerpt=f"无关播客节目第{idx}期科技趋势解读",
            recent_utterances=[u_noise],
        )

    class _MediaSearchProbeModel:
        def __init__(self) -> None:
            self.step = 0

        async def complete_tool_calls(self, messages: list[dict[str, Any]], tools: list[dict[str, Any]], max_tokens: int = 550) -> dict[str, Any]:
            self.step += 1
            if self.step == 1:
                return {
                    "role": "assistant",
                    "content": "",
                    "tool_calls": [
                        {
                            "id": "tc_s1",
                            "type": "function",
                            "function": {
                                "name": "search_memory",
                                "arguments": json.dumps({"query": "蓝桥", "category": "media_insight"}, ensure_ascii=False),
                            },
                        }
                    ],
                }
            tool_msg = next(m["content"] for m in messages if m.get("role") == "tool")
            assert json.loads(tool_msg) == []
            return {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {
                        "id": "tc_u1",
                        "type": "function",
                        "function": {
                            "name": "upsert_memory",
                            "arguments": json.dumps(
                                {
                                    "category": "client_project",
                                    "title": "蓝桥项目",
                                    "summary": "蓝桥项目本周免单，下周复盘",
                                    "tags": [],
                                    "source_utterance_id": "u_mic_ep2",
                                    "source_quote": "蓝桥项目下周复盘",
                                },
                                ensure_ascii=False,
                            ),
                        },
                    }
                ],
            }

    arch_r8 = MemoryArchivalService(vault=vault, model=_MediaSearchProbeModel())
    u_mic_ep2 = Utterance(utterance_id="u_mic_ep2", session_id="s_r8_pb", text="蓝桥项目下周复盘", speaker="owner", track="mic", start_ms=0, end_ms=1000)
    t_ep2 = arch_r8.submit_episode(session_id="s_r8_pb", topic_epoch=1, reason="silence", utterances=[u_mic_ep2], profile=SellerProfile())
    assert t_ep2 is not None and await t_ep2 == []

    # 3) [P1-6], [P1-7], [P2-2] Case-sensitive units & spaced signs in playback firewall, positional quote check, and byte/bit correction!
    u_m_bit = Utterance(utterance_id="u_m_bit", session_id="s_r8_u", text="客户带宽要求100 Mb/s", speaker="interlocutor", track="mic", start_ms=0, end_ms=1000)
    u_p_byte = Utterance(utterance_id="u_p_byte", session_id="s_r8_u", text="客户带宽要求100 MB/s", speaker="media", track="playback", start_ms=1100, end_ms=2000)
    assert vault.upsert_from_agent(
        session_id="s_r8_u",
        category="client_project",
        title="客户带宽",
        summary="客户带宽要求100 MB/s",
        tags=[],
        source_utterance_id="u_m_bit",
        source_quote="客户带宽要求100 Mb/s",
        episode_utterances={"u_m_bit": u_m_bit, "u_p_byte": u_p_byte},
    ).action == "rejected_playback_track_isolation"

    u_m_sp_pos = Utterance(utterance_id="u_msp", session_id="s_r8_sp", text="客户利润调整+ 3%", speaker="interlocutor", track="mic", start_ms=0, end_ms=1000)
    u_p_sp_neg = Utterance(utterance_id="u_psn", session_id="s_r8_sp", text="客户利润调整- 3%", speaker="media", track="playback", start_ms=1100, end_ms=2000)
    assert vault.upsert_from_agent(
        session_id="s_r8_sp",
        category="client_project",
        title="客户利润调整",
        summary="客户利润调整- 3%",
        tags=[],
        source_utterance_id="u_msp",
        source_quote="客户利润调整+ 3%",
        episode_utterances={"u_msp": u_m_sp_pos, "u_psn": u_p_sp_neg},
    ).action == "rejected_playback_track_isolation"

    # [P1-7] Positional unit check: '上传速度100 MB/s' MUST fail against '上传速度100 Mb/s，下载速度100 MB/s'!
    u_up_down = Utterance(utterance_id="u_ud", session_id="s_r8_pos", text="上传速度100 Mb/s，下载速度100 MB/s", speaker="interlocutor", track="mic", start_ms=0, end_ms=1500)
    assert vault.upsert_from_agent(
        session_id="s_r8_pos",
        category="client_project",
        title="带宽指标",
        summary="上传速度100 MB/s",
        tags=[],
        source_utterance_id="u_ud",
        source_quote="上传速度100 MB/s",
        episode_utterances={"u_ud": u_up_down},
    ).action == "rejected_invalid_quote"

    # [P2-2] Genuine mic correction '100 Mb/s' -> '100 MB/s' merges, advances cursor, and publishes '100 MB/s'!
    u_corr_1 = Utterance(utterance_id="u_cr1", session_id="s_r8_corr", text="专线带宽要求100 Mb/s", speaker="interlocutor", track="mic", start_ms=0, end_ms=1000)
    u_corr_2 = Utterance(utterance_id="u_cr2", session_id="s_r8_corr", text="更正专线带宽要求100 MB/s", speaker="interlocutor", track="mic", start_ms=1100, end_ms=2000)
    c_r1 = vault.upsert_from_agent(
        session_id="s_r8_corr",
        category="client_project",
        title="专线带宽要求",
        summary="专线带宽要求100 Mb/s",
        tags=[],
        source_utterance_id="u_cr1",
        source_quote="专线带宽要求100 Mb/s",
        episode_utterances={"u_cr1": u_corr_1},
    )
    c_r2 = vault.upsert_from_agent(
        session_id="s_r8_corr",
        category="client_project",
        title="专线带宽要求",
        summary="专线带宽要求100 MB/s",
        tags=[],
        source_utterance_id="u_cr2",
        source_quote="专线带宽要求100 MB/s",
        episode_utterances={"u_cr2": u_corr_2},
    )
    assert c_r1.action == "inserted" and c_r2.action == "merged"
    assert c_r2.item is not None and "100 MB/s" in c_r2.item.summary and "100 Mb/s" not in c_r2.item.summary

    # 4) [P1-8] Short numeric clause '9%' stripped when ungrounded, and attributed to playback when spoken on playback!
    u_m_prof = Utterance(utterance_id="u_mp", session_id="s_r8_numc", text="客户确认利润", speaker="owner", track="mic", start_ms=0, end_ms=1000)
    note_no_9 = vault.save_manual_knowledge_note(
        session_id="s_r8_numc",
        title="利润确认",
        summary="客户确认利润",
        key_points=[],
        tags=[],
        source_excerpt="客户确认利润，9%",
        recent_utterances=[u_m_prof],
    )
    assert note_no_9 is not None and "9%" not in note_no_9.source_quote

    u_p_9pct = Utterance(utterance_id="u_p9", session_id="s_r8_numc2", text="直播间折扣9%限今天", speaker="media", track="playback", start_ms=1100, end_ms=2000)
    note_with_9 = vault.save_manual_knowledge_note(
        session_id="s_r8_numc2",
        title="折扣记录",
        summary="客户确认利润",
        key_points=[],
        tags=[],
        source_excerpt="客户确认利润，9%",
        recent_utterances=[u_m_prof.model_copy(update={"session_id": "s_r8_numc2"}), u_p_9pct],
    )
    assert note_with_9 is not None
    assert "u_p9" in note_with_9.source_utterance_ids
    assert note_with_9.trust_level == "external_unverified"
    vault.revoke_memory(note_with_9.memory_id)
    assert vault.record_episode(episode_id="ep_r8_p9", session_id="s_r8_numc2", topic_epoch=1, utterances=[u_p_9pct]) is False

    # 5) [P1-9] 5th key_point containing playback-only text triggers media_insight / external_unverified!
    u_m_kp = Utterance(utterance_id="u_mkp", session_id="s_r8_kp5", text="客户项目下周复盘", speaker="owner", track="mic", start_ms=0, end_ms=1000)
    u_p_kp = Utterance(utterance_id="u_pkp", session_id="s_r8_kp5", text="蓝海新品全场免单", speaker="media", track="playback", start_ms=1100, end_ms=2000)
    note_kp5 = vault.save_manual_knowledge_note(
        session_id="s_r8_kp5",
        title="复盘要点",
        summary="客户项目下周复盘",
        key_points=["要点一", "要点二", "要点三", "要点四", "蓝海新品全场免单"],
        tags=[],
        source_excerpt="客户项目下周复盘",
        recent_utterances=[u_m_kp, u_p_kp],
    )
    assert note_kp5 is not None
    assert note_kp5.category == "media_insight"
    assert note_kp5.trust_level == "external_unverified"

    # 6) [P1-10] Mid-flight revocation during AttentionRouter.emit_second_brain_insight suppresses tainted card!
    u_mgr = Utterance(utterance_id="u_mgr", session_id="s_r8_mgr_a", text="栖云项目负责人是林青", speaker="interlocutor", track="mic", start_ms=0, end_ms=1200)
    mgr_mem = vault.upsert_from_agent(
        session_id="s_r8_mgr_a",
        category="client_project",
        title="栖云项目",
        summary="栖云项目负责人是林青",
        tags=[],
        source_utterance_id="u_mgr",
        source_quote="栖云项目负责人是林青",
        episode_utterances={"u_mgr": u_mgr},
    )
    assert mgr_mem.item is not None
    mgr_frames: list[dict[str, Any]] = []

    async def _revoke_mid_card(_msgs: Any) -> tuple[dict[str, Any] | None, str]:
        assert mgr_mem.item is not None
        vault.revoke_memory(mgr_mem.item.memory_id)
        return {"headline": "项目负责人", "summary": "栖云项目负责人是林青", "key_points": [], "suggested_action": ""}, "slow"

    mgr_router = AttentionRouter(
        episode_buffer=EpisodeBuffer(),
        complete_json_fn=_revoke_mid_card,
        trigger_auto_fast_cue_fn=lambda _t, _e: asyncio.sleep(0),
        send_json_fn=lambda payload: _append_async(mgr_frames, payload),
        get_profile_fn=SellerProfile,
        get_context_version_fn=lambda: 1,
        get_topic_epoch_fn=lambda: 1,
        get_ambient_state_fn=lambda: (True, 1),
        logger=PrivacySafeLogger(),
        prefetch_memories_fn=lambda q: vault.prefetch_for_fast_loop(q, limit=3),
        record_insight_card_fn=lambda c: vault.record_insight_card(c),
    )
    q_turn = SemanticTurn(
        turn_id="turn_mgr",
        session_id="s_r8_mgr_b",
        track="mic",
        text="栖云项目负责人是谁",
        trigger_utterance_id="u_qmgr",
        utterance_ids=("u_qmgr",),
        start_wall_ms=100,
        end_wall_ms=900,
        context_version=1,
        topic_epoch=1,
    )
    await mgr_router.emit_second_brain_insight(q_turn, kind="voice_answer", captured_ambient_gen=1)
    assert not any(f.get("type") == "insight_card" for f in mgr_frames)
    assert mgr_frames[-1].get("type") == "insight_loading" and mgr_frames[-1].get("message") == ""
    assert vault.sync_changes(after_cursor=0).cards == []

    # [R9-P2-A] Unrelated recent revocation ('王总确认采购预算五十万') MUST NOT drop an unrelated session's live insight card!
    u_unrel = Utterance(utterance_id="u_unrel", session_id="s_r9_x", text="王总确认采购预算五十万", speaker="owner", track="mic", start_ms=0, end_ms=1000)
    unrel_mem = vault.upsert_from_agent(
        session_id="s_r9_x",
        category="client_project",
        title="王总采购",
        summary="王总确认采购预算五十万",
        tags=[],
        source_utterance_id="u_unrel",
        source_quote="王总确认采购预算五十万",
        episode_utterances={"u_unrel": u_unrel},
    )
    assert unrel_mem.item is not None
    vault.revoke_memory(unrel_mem.item.memory_id)

    ok_frames: list[dict[str, Any]] = []
    ok_router = AttentionRouter(
        episode_buffer=EpisodeBuffer(),
        complete_json_fn=lambda _m: asyncio.sleep(
            0,
            result=({"headline": "交付建议", "summary": "建议先确认预算范围与验收节点", "key_points": [], "suggested_action": ""}, "slow"),
        ),
        trigger_auto_fast_cue_fn=lambda _t, _e: asyncio.sleep(0),
        send_json_fn=lambda payload: _append_async(ok_frames, payload),
        get_profile_fn=SellerProfile,
        get_context_version_fn=lambda: 1,
        get_topic_epoch_fn=lambda: 1,
        get_ambient_state_fn=lambda: (True, 1),
        logger=PrivacySafeLogger(),
        prefetch_memories_fn=lambda q: vault.prefetch_for_fast_loop(q, limit=3),
        record_insight_card_fn=lambda c: vault.record_insight_card(c),
    )
    y_turn = SemanticTurn(
        turn_id="turn_y",
        session_id="s_r9_y",
        track="mic",
        text="客户问交付周期要多久",
        trigger_utterance_id="u_qy",
        utterance_ids=("u_qy",),
        start_wall_ms=100,
        end_wall_ms=900,
        context_version=1,
        topic_epoch=1,
    )
    await ok_router.emit_second_brain_insight(y_turn, kind="voice_answer", captured_ambient_gen=1)
    assert any(f.get("type") == "insight_card" for f in ok_frames)
    assert len(vault.sync_changes(after_cursor=0).cards) == 1
    vault.close()


async def _append_async(target: list[dict[str, Any]], item: dict[str, Any]) -> None:
    target.append(item)






