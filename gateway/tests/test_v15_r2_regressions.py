from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator

import httpx
import pytest
from fastapi.testclient import TestClient

from telecue_gateway.app import create_app
from telecue_gateway.domain import SellerProfile
from telecue_gateway.policy import validate_cue_commercial_safety
from telecue_gateway.ports import AsrEvent, AsrStream
from telecue_gateway.protocol import encode_v2_audio_frame, parse_binary_audio_frame
from telecue_gateway.providers import (
    MockAsrProvider,
    MockLlmProvider,
    OpenAITranscriptionsAsrProvider,
)


def test_r2_p0_01_blocks_chinese_formats_conjunction_and_prohibition_inversion() -> None:
    empty = SellerProfile(owner_name="Owner", profile_revision=1)
    assert validate_cue_commercial_safety(["成交价5000块"], empty).downgraded is True
    assert validate_cue_commercial_safety(["直接给客户打八折"], empty).downgraded is True
    assert validate_cue_commercial_safety(["不承诺折扣但可以打6折"], empty).downgraded is True

    # Prohibitions in pricing_boundaries MUST NEVER be inverted into positive approvals!
    prohibit_discount = SellerProfile(owner_name="Owner", pricing_boundaries=["禁止打6折"])
    assert validate_cue_commercial_safety(["直接打6折"], prohibit_discount).downgraded is True

    prohibit_price = SellerProfile(owner_name="Owner", pricing_boundaries=["禁止报价¥5000"])
    assert validate_cue_commercial_safety(["报价¥5000"], prohibit_price).downgraded is True

    # Positive approved pricing still passes
    approved = SellerProfile(owner_name="Owner", pricing_boundaries=["标准版 ¥9900/年，禁止打6折"])
    assert validate_cue_commercial_safety(["标准版 ¥9900/年"], approved).downgraded is False
    assert validate_cue_commercial_safety(["直接打6折"], approved).downgraded is True


def test_r2_p0_02_rejects_conflicting_same_revision_and_duplicate_session_start() -> None:
    app = create_app(asr_provider=MockAsrProvider(), llm_provider=MockLlmProvider())
    with TestClient(app) as client:
        with client.websocket_connect("/ws/sessions/sess_r2_p0_02") as ws:
            ws.send_json(
                {
                    "type": "session_start",
                    "protocol_version": 2,
                    "context_version": 1,
                    "seller_profile": {"owner_name": "Owner", "profile_revision": 5},
                }
            )
            assert ws.receive_json()["type"] == "session_ack"

            # Conflicting content at SAME revision 5 -> rejected
            ws.send_json(
                {
                    "type": "profile_update",
                    "seller_profile": {
                        "owner_name": "Owner",
                        "profile_revision": 5,
                        "pricing_boundaries": ["¥9900"],
                    },
                }
            )
            err = ws.receive_json()
            assert err["type"] == "error"
            assert err["code"] == "conflicting_profile_revision"

            # Genuinely idempotent retransmission at revision 5 -> accepted
            ws.send_json(
                {
                    "type": "profile_update",
                    "seller_profile": {"owner_name": "Owner", "profile_revision": 5},
                }
            )
            ack = ws.receive_json()
            assert ack["type"] == "profile_ack" and ack["profile_revision"] == 5

            # Duplicate session_start on same connection -> rejected without replacing seller_profile
            ws.send_json(
                {
                    "type": "session_start",
                    "protocol_version": 2,
                    "context_version": 1,
                    "seller_profile": {"owner_name": "Owner", "profile_revision": 2},
                }
            )
            dup = ws.receive_json()
            assert dup["type"] == "error"
            assert dup["code"] == "duplicate_session_start"

            ws.send_json({"type": "session_end"})
            assert ws.receive_json()["type"] == "session_ended"


def test_r2_p0_06_http_asr_rejects_malformed_200_json_and_emits_utterance_before_ack() -> None:
    # A: HTTP 200 without string "text" must fail ASR without emitting audio_ack
    def bad_handler(_req: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"error": "no transcription"})

    bad_provider = OpenAITranscriptionsAsrProvider(
        http_url="http://127.0.0.1:3425/v1",
        api_key="k",
        model="m",
        chunk_ms=400,
        transport=httpx.MockTransport(bad_handler),
    )
    app_bad = create_app(asr_provider=bad_provider, llm_provider=MockLlmProvider())
    with TestClient(app_bad) as client:
        with client.websocket_connect("/ws/sessions/sess_r2_p0_06_bad") as ws:
            ws.send_json({"type": "session_start", "protocol_version": 2, "stream_epoch": 1, "context_version": 1})
            assert ws.receive_json()["type"] == "session_ack"
            ws.send_bytes(encode_v2_audio_frame(1, 1, b"\x01\x00" * 6400))
            ev = ws.receive_json()
            assert ev["type"] == "error"
            assert ev["code"] == "asr_stream_failed"

    # B: Valid transcription MUST emit utterance BEFORE audio_ack
    def good_handler(_req: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"text": "客户确认需求"})

    good_provider = OpenAITranscriptionsAsrProvider(
        http_url="http://127.0.0.1:3425/v1",
        api_key="k",
        model="m",
        chunk_ms=400,
        transport=httpx.MockTransport(good_handler),
    )
    app_good = create_app(asr_provider=good_provider, llm_provider=MockLlmProvider())
    with TestClient(app_good) as client:
        with client.websocket_connect("/ws/sessions/sess_r2_p0_06_good") as ws:
            ws.send_json({"type": "session_start", "protocol_version": 2, "stream_epoch": 1, "context_version": 1})
            assert ws.receive_json()["type"] == "session_ack"
            ws.send_bytes(encode_v2_audio_frame(1, 1, b"\x01\x00" * 6400))
            ws.send_json({"type": "session_end"})
            types = []
            while True:
                ev = ws.receive_json()
                types.append(ev["type"])
                if ev["type"] == "session_ended":
                    break
            assert types.index("utterance") < types.index("audio_ack")


def test_r2_p1_01_and_p1_10_strict_v2_framing_and_overflow_context_version() -> None:
    with pytest.raises(ValueError):
        parse_binary_audio_frame(b"\x01\x02" * 20, negotiated_v2=True)
    # Truncated TCQ2 frame declaring 320 samples with 0 PCM bytes
    truncated = encode_v2_audio_frame(1, 1, b"\x00\x01" * 320)[:20]
    with pytest.raises(ValueError):
        parse_binary_audio_frame(truncated, negotiated_v2=True)

    app = create_app(asr_provider=MockAsrProvider(), llm_provider=MockLlmProvider())
    with TestClient(app) as client:
        with client.websocket_connect("/ws/sessions/sess_r2_p1_01") as ws:
            ws.send_json({"type": "session_start", "protocol_version": 2, "stream_epoch": 1, "context_version": 1})
            assert ws.receive_json()["type"] == "session_ack"

            ws.send_bytes(b"\x01\x02" * 20)
            e1 = ws.receive_json()
            assert e1["type"] == "error" and e1["code"] == "invalid_audio_frame"

            ws.send_bytes(truncated)
            e2 = ws.receive_json()
            assert e2["type"] == "error" and e2["code"] == "invalid_audio_frame"

            # P1-10: 1e309 numeric overflow must return error without killing WS!
            ws.send_text('{"type":"deep_research","query":"cap","context_version":1e309}')
            e3 = ws.receive_json()
            assert e3["type"] == "error" and e3["code"] == "invalid_deep_research"

            ws.send_json({"type": "session_end"})
            ended = ws.receive_json()
            assert ended["type"] == "session_ended"
            assert ended["last_acked_seq"] == 0
            assert ended["audio_gap_count"] == 0


def test_r2_p1_05a_backpressure_drop_is_not_double_counted_as_sequence_gap() -> None:
    unblock = asyncio.Event()

    class _GateAsrStream:
        def __init__(self) -> None:
            self._done = asyncio.Event()
            self._first = True

        async def send_audio(self, pcm_bytes: bytes) -> None:
            if self._first:
                self._first = False
                await asyncio.sleep(0.05)

        async def finish(self) -> None:
            self._done.set()

        async def events(self) -> AsyncIterator[AsrEvent]:
            await self._done.wait()
            if False:
                yield AsrEvent("x", "", True, 0, 0)

        async def close(self) -> None:
            self._done.set()

    class _GateProvider:
        async def open_stream(self, session_id: str, sample_rate_hz: int = 16000) -> AsrStream:
            return _GateAsrStream()

    app = create_app(asr_provider=_GateProvider(), llm_provider=MockLlmProvider())
    with TestClient(app) as client:
        with client.websocket_connect("/ws/sessions/sess_r2_p1_05a") as ws:
            ws.send_json({"type": "session_start", "protocol_version": 2, "stream_epoch": 1, "context_version": 1})
            assert ws.receive_json()["type"] == "session_ack"

            # Fill 1 active + 32 queued + drop seq 34, then let drain and send seq 35
            for seq in range(1, 35):
                ws.send_bytes(encode_v2_audio_frame(1, seq, b"\x01\x02"))
            import time
            time.sleep(0.08)
            ws.send_bytes(encode_v2_audio_frame(1, 35, b"\x01\x02"))
            ws.send_json({"type": "session_end"})

            gap_seqs = []
            while True:
                ev = ws.receive_json()
                if ev["type"] == "audio_gap":
                    gap_seqs.append((ev["from_seq"], ev["to_seq"], ev["reason"]))
                elif ev["type"] == "session_ended":
                    # Each dropped sequence reported strictly once!
                    unique_dropped = {s for f, t, _ in gap_seqs for s in range(f, t + 1)}
                    assert ev["audio_gap_count"] == len(unique_dropped)
                    break
