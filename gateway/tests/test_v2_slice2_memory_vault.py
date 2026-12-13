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


