from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator

import httpx
import pytest
from fastapi.testclient import TestClient

from telecue_gateway.app import create_app
from telecue_gateway.deep_pipeline import AsyncDeepPipeline, RetrievedSnippet
from telecue_gateway.domain import CommercialFact, CueGenerationRequest, SellerProfile
from telecue_gateway.policy import validate_cue_commercial_safety
from telecue_gateway.ports import AsrEvent, AsrStream, LlmCueChunk
from telecue_gateway.protocol import encode_v2_audio_frame, parse_binary_audio_frame
from telecue_gateway.providers import (
    MockAsrProvider,
    MockLlmProvider,
    OpenAITranscriptionsAsrProvider,
)


def test_p0_01_policy_blocks_substring_plain_yuan_question_and_clarification_bypasses() -> None:
    profile = SellerProfile(
        owner_name="Owner",
        profile_revision=2,
        pricing_boundaries=["标准版 ¥9900/年"],
    )
    bypasses = [
        "报价¥99",
        "成交价5000元",
        "保证明天交付，请问谁验收？",
        "先确认数量，再直接打6折",
    ]
    for line in bypasses:
        res = validate_cue_commercial_safety([line], profile)
        assert res.downgraded is True, f"Bypass was not blocked: {line}"

    # Direct same-clause negation and exact approved token remain allowed
    assert validate_cue_commercial_safety(["标准版 ¥9900/年"], profile).downgraded is False
    assert validate_cue_commercial_safety(["不口头承诺打6折，先确认需求。"], profile).downgraded is False


def test_p0_02_and_p1_08_profile_revision_initialized_on_start_and_rollback_rejected() -> None:
    app = create_app(asr_provider=MockAsrProvider(), llm_provider=MockLlmProvider())
    with TestClient(app) as client:
        with client.websocket_connect("/ws/sessions/sess_p0_02") as ws:
            ws.send_json(
                {
                    "type": "session_start",
                    "protocol_version": 2,
                    "context_version": 1,
                    "seller_profile": {
                        "owner_name": "Owner",
                        "profile_revision": 5,
                        "commercial_facts": [
                            {"fact_id": "f1", "kind": "capability", "approved_value": "支持合规审计", "approved": True}
                        ],
                    },
                }
            )
            assert ws.receive_json()["type"] == "session_ack"

            # Attempt stale rollback to revision 2 containing revoked price
            ws.send_json(
                {
                    "type": "profile_update",
                    "seller_profile": {
                        "owner_name": "Owner",
                        "profile_revision": 2,
                        "pricing_boundaries": ["¥9900"],
                    },
                }
            )
            err = ws.receive_json()
            assert err["type"] == "error"
            assert err["code"] == "stale_profile_revision"

            # Local deep_research at rev 5 before any cue must classify as context_cache (P1-08)
            ws.send_json(
                {
                    "type": "deep_research",
                    "topic_key": "audit",
                    "query": "合规审计",
                    "context_version": 1,
                    "allow_external_search": "false",  # P0-05 string "false" must NOT trigger external search
                }
            )
            assert ws.receive_json()["type"] == "deep_research_accepted"

            # P1-10: null context_version returns error without killing WS
            ws.send_json({"type": "deep_research", "query": "cap", "context_version": None})
            bad = ws.receive_json()
            assert bad["type"] == "error"
            assert bad["code"] == "invalid_deep_research"

            ws.send_json({"type": "session_end"})
            assert ws.receive_json()["type"] == "session_ended"


def test_p0_05_string_false_never_invokes_external_search() -> None:
    class _SpySearch:
        def __init__(self) -> None:
            self.calls = 0

        async def search(self, query: str, timeout_sec: float = 4.0) -> list[RetrievedSnippet]:
            self.calls += 1
            return [RetrievedSnippet(summary="x", source_ref="https://example.invalid")]

    spy = _SpySearch()
    app = create_app(asr_provider=MockAsrProvider(), llm_provider=MockLlmProvider(), search_tool=spy)
    with TestClient(app) as client:
        with client.websocket_connect("/ws/sessions/sess_p0_05") as ws:
            ws.send_json({"type": "session_start", "protocol_version": 2, "context_version": 1})
            assert ws.receive_json()["type"] == "session_ack"
            ws.send_json(
                {
                    "type": "deep_research",
                    "query": "private query",
                    "context_version": 1,
                    "allow_external_search": "false",
                }
            )
            assert ws.receive_json()["type"] == "deep_research_accepted"
            ws.send_json({"type": "session_end"})
            assert ws.receive_json()["type"] == "session_ended"
    assert spy.calls == 0


def test_p0_06_http_asr_defers_ack_until_transcribed_and_flushes_short_tail() -> None:
    calls = 0

    def handler(_req: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, json={"text": "短尾音已识别"})

    provider = OpenAITranscriptionsAsrProvider(
        http_url="http://127.0.0.1:3425/v1",
        api_key="k",
        model="workbuddy/workbuddy-transcribe",
        chunk_ms=500,
        transport=httpx.MockTransport(handler),
    )
    app = create_app(asr_provider=provider, llm_provider=MockLlmProvider())
    with TestClient(app) as client:
        with client.websocket_connect("/ws/sessions/sess_p0_06") as ws:
            ws.send_json({"type": "session_start", "protocol_version": 2, "stream_epoch": 1, "context_version": 1})
            assert ws.receive_json()["type"] == "session_ack"
            # Send 100ms (<160ms old threshold, <500ms chunk) and end cleanly -> MUST transcribe & ACK!
            ws.send_bytes(encode_v2_audio_frame(1, 1, b"\x10\x00" * 1600))
            ws.send_json({"type": "session_end"})
            events = []
            while True:
                ev = ws.receive_json()
                events.append(ev)
                if ev["type"] == "session_ended":
                    break
            assert calls == 1
            assert any(e["type"] == "utterance" and e["utterance"]["text"] == "短尾音已识别" for e in events)
            assert events[-1]["last_acked_seq"] == 1


def test_p1_01_v2_enforces_epoch_dedup_gaps_and_v1_preserves_tcq2_pcm() -> None:
    # v1 must NOT strip TCQ2 prefix from raw PCM
    raw_v1 = b"TCQ2" + b"\x00" * 30
    parsed = parse_binary_audio_frame(raw_v1, negotiated_v2=False)
    assert parsed.is_v2 is False
    assert parsed.pcm_bytes == raw_v1

    received_pcm: list[bytes] = []

    class _SpyAsrStream:
        def __init__(self) -> None:
            self._done = asyncio.Event()

        async def send_audio(self, pcm_bytes: bytes) -> None:
            received_pcm.append(pcm_bytes)

        async def finish(self) -> None:
            self._done.set()

        async def events(self) -> AsyncIterator[AsrEvent]:
            await self._done.wait()
            if False:
                yield AsrEvent("x", "", True, 0, 0)

        async def close(self) -> None:
            self._done.set()

    class _SpyProvider:
        async def open_stream(self, session_id: str, sample_rate_hz: int = 16000) -> AsrStream:
            return _SpyAsrStream()

    app = create_app(asr_provider=_SpyProvider(), llm_provider=MockLlmProvider())
    with TestClient(app) as client:
        with client.websocket_connect("/ws/sessions/sess_p1_01") as ws:
            ws.send_json({"type": "session_start", "protocol_version": 2, "stream_epoch": 1, "context_version": 1})
            assert ws.receive_json()["type"] == "session_ack"

            # (1,1), duplicate (1,1), wrong epoch (2,2), sequence gap (1,3)
            ws.send_bytes(encode_v2_audio_frame(1, 1, b"\x01\x01"))
            ws.send_bytes(encode_v2_audio_frame(1, 1, b"\x02\x02"))
            ws.send_bytes(encode_v2_audio_frame(2, 2, b"\x03\x03"))
            ws.send_bytes(encode_v2_audio_frame(1, 3, b"\x04\x04"))
            ws.send_json({"type": "session_end"})

            gaps = []
            while True:
                ev = ws.receive_json()
                if ev["type"] == "audio_gap":
                    gaps.append(ev)
                elif ev["type"] == "session_ended":
                    assert ev["audio_gap_count"] == 2
                    break

    assert received_pcm == [b"\x01\x01", b"\x04\x04"]
    assert any(g["reason"] == "epoch_mismatch" for g in gaps)
    assert any(g["reason"] == "sequence_gap" and g["from_seq"] == 2 and g["to_seq"] == 2 for g in gaps)


def test_p0_08_and_p0_09_v1_backpressure_never_drops_and_writer_failure_never_deadlocks() -> None:
    delivered = 0

    class _SlowAsrStream:
        def __init__(self, fail_after: int | None = None) -> None:
            self._done = asyncio.Event()
            self._fail_after = fail_after
            self._count = 0

        async def send_audio(self, pcm_bytes: bytes) -> None:
            nonlocal delivered
            self._count += 1
            await asyncio.sleep(0.002)
            if self._fail_after is not None and self._count >= self._fail_after:
                raise RuntimeError("asr_write_boom")
            delivered += len(pcm_bytes)

        async def finish(self) -> None:
            self._done.set()

        async def events(self) -> AsyncIterator[AsrEvent]:
            await self._done.wait()
            if False:
                yield AsrEvent("x", "", True, 0, 0)

        async def close(self) -> None:
            self._done.set()

    # P0-08: 40 frames on v1 must all be delivered (no silent drops)
    class _SlowProvider:
        async def open_stream(self, session_id: str, sample_rate_hz: int = 16000) -> AsrStream:
            return _SlowAsrStream()

    app = create_app(asr_provider=_SlowProvider(), llm_provider=MockLlmProvider())
    with TestClient(app) as client:
        with client.websocket_connect("/ws/sessions/sess_p0_08") as ws:
            ws.send_json({"type": "session_start", "context_version": 1})
            assert ws.receive_json()["type"] == "session_ack"
            for _ in range(40):
                ws.send_bytes(b"\x01\x02" * 32)  # 64 bytes each
            ws.send_json({"type": "session_end"})
            assert ws.receive_json()["type"] == "session_ended"
    assert delivered == 40 * 64

    # P0-09A: Failing ASR writer with full queue + session_end must terminate without deadlock
    class _FailProvider:
        async def open_stream(self, session_id: str, sample_rate_hz: int = 16000) -> AsrStream:
            return _SlowAsrStream(fail_after=1)

    app2 = create_app(asr_provider=_FailProvider(), llm_provider=MockLlmProvider())
    with TestClient(app2) as client:
        with client.websocket_connect("/ws/sessions/sess_p0_09a") as ws:
            ws.send_json({"type": "session_start", "protocol_version": 2, "context_version": 1})
            assert ws.receive_json()["type"] == "session_ack"
            try:
                for seq in range(1, 36):
                    ws.send_bytes(encode_v2_audio_frame(0, seq, b"\x01\x02"))
                ws.send_json({"type": "session_end"})
                while True:
                    ws.receive_json()
            except Exception:
                pass


def test_p1_07_auto_cue_higher_context_never_kills_inflight_manual_rescue() -> None:
    class _SlowLlm:
        async def stream_merged_gate_and_cue(
            self, request: CueGenerationRequest
        ) -> AsyncIterator[LlmCueChunk]:
            await asyncio.sleep(0.05)
            yield LlmCueChunk(
                delta="手动急救正常完成",
                should_cue=True,
                topic_key="manual_ok",
                category="blind_spot_rescue",
                priority=95,
                done=True,
            )

    app = create_app(asr_provider=MockAsrProvider(), llm_provider=_SlowLlm())
    with TestClient(app) as client:
        with client.websocket_connect("/ws/sessions/sess_p1_07") as ws:
            ws.send_json({"type": "session_start", "protocol_version": 2, "context_version": 1})
            assert ws.receive_json()["type"] == "session_ack"

            ws.send_json({"type": "manual_cue", "trace_id": "tr_m1", "context_version": 1})
            # Auto live arrives with HIGHER context_version=2 while manual is running
            ws.send_json({"type": "auto_cue", "trace_id": "tr_a2", "context_version": 2, "mode": "auto_live"})

            saw_auto_cancelled = False
            saw_manual_final = False
            while not (saw_auto_cancelled and saw_manual_final):
                ev = ws.receive_json()
                if ev["type"] == "cue_cancelled" and ev["trace_id"] == "tr_a2":
                    saw_auto_cancelled = True
                elif ev["type"] == "cue_final" and ev["cue"]["trace_id"] == "tr_m1":
                    saw_manual_final = True

            assert saw_auto_cancelled and saw_manual_final
            ws.send_json({"type": "session_end"})
            assert ws.receive_json()["type"] == "session_ended"


@pytest.mark.asyncio
async def test_p1_09_deep_pipeline_enforces_hard_timeout_and_releases_semaphore() -> None:
    class _HangingSearch:
        async def search(self, query: str, timeout_sec: float = 4.0) -> list[RetrievedSnippet]:
            await asyncio.Event().wait()
            return []

    pipeline = AsyncDeepPipeline(
        search_tool=_HangingSearch(),
        max_concurrency=2,
        search_timeout_sec=0.05,
        retrieve_timeout_sec=0.05,
        reason_timeout_sec=0.05,
    )
    profile = SellerProfile(
        owner_name="Owner",
        profile_revision=1,
        commercial_facts=[CommercialFact(fact_id="c1", kind="capability", approved_value="合规支持", approved=True)],
    )
    t1 = pipeline.submit_research(
        session_id="s", trigger_utterance_id="u1", topic_key="k", query="x",
        profile=profile, context_version=1,
        current_context_version_fn=lambda: 1, current_profile_revision_fn=lambda: 1,
        allow_external_search=True,
    )
    t2 = pipeline.submit_research(
        session_id="s", trigger_utterance_id="u2", topic_key="k", query="x",
        profile=profile, context_version=1,
        current_context_version_fn=lambda: 1, current_profile_revision_fn=lambda: 1,
        allow_external_search=True,
    )
    t3 = pipeline.submit_research(
        session_id="s", trigger_utterance_id="u3", topic_key="k", query="合规",
        profile=profile, context_version=1,
        current_context_version_fn=lambda: 1, current_profile_revision_fn=lambda: 1,
        allow_external_search=False,
    )
    ev1, ev2, ev3 = await asyncio.wait_for(asyncio.gather(t1, t2, t3), timeout=1.0)
    assert ev3.disposition == "context_cache"
    assert "合规支持" in ev3.summary
