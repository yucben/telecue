from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator

from fastapi.testclient import TestClient

from telecue_gateway.app import create_app
from telecue_gateway.domain import CueGenerationRequest
from telecue_gateway.ports import LlmCueChunk
from telecue_gateway.protocol import encode_v2_audio_frame, parse_binary_audio_frame
from telecue_gateway.providers import MockAsrProvider


def test_binary_audio_v2_roundtrip_and_v1_fallback() -> None:
    pcm = b"\x01\x02" * 512
    wire = encode_v2_audio_frame(stream_epoch=3, audio_seq=42, pcm_bytes=pcm)
    decoded = parse_binary_audio_frame(wire)
    assert decoded.is_v2 is True
    assert decoded.stream_epoch == 3
    assert decoded.audio_seq == 42
    assert decoded.sample_count == 512
    assert decoded.pcm_bytes == pcm

    raw_v1 = parse_binary_audio_frame(pcm, negotiated_v2=False)
    assert raw_v1.is_v2 is False
    assert raw_v1.pcm_bytes == pcm


class _CaptureLlm:
    def __init__(self, slow_sec: float = 0.0) -> None:
        self.slow_sec = slow_sec
        self.requests: list[CueGenerationRequest] = []

    async def stream_merged_gate_and_cue(
        self, request: CueGenerationRequest
    ) -> AsyncIterator[LlmCueChunk]:
        self.requests.append(request)
        if self.slow_sec > 0:
            await asyncio.sleep(self.slow_sec)
        yield LlmCueChunk(
            delta="基于恢复上下文确认交付边界",
            should_cue=True,
            topic_key="reconnect_ctx",
            category="requirement_probe",
            priority=85,
            done=True,
        )


def test_ws_v2_audio_ack_and_reconnect_context_restoration() -> None:
    llm = _CaptureLlm()
    app = create_app(asr_provider=MockAsrProvider(), llm_provider=llm)
    with TestClient(app) as client:
        with client.websocket_connect("/ws/sessions/sess_u3_v2") as ws:
            ws.send_json(
                {
                    "type": "session_start",
                    "protocol_version": 2,
                    "stream_epoch": 2,
                    "context_version": 4,
                    "recent_utterances": [
                        {
                            "utterance_id": "utt_prev_1",
                            "session_id": "sess_u3_v2",
                            "text": "上一轮客户问私有化部署报价",
                            "speaker": "interlocutor",
                            "start_ms": 0,
                            "end_ms": 2000,
                            "is_final": True,
                        }
                    ],
                }
            )
            ack = ws.receive_json()
            assert ack["type"] == "session_ack"
            assert ack["protocol_version"] == 2
            assert ack["stream_epoch"] == 2
            assert "cumulative_ack" in ack["capabilities"]

            # Send 2 sequenced v2 audio frames and expect cumulative audio_ack
            ws.send_bytes(encode_v2_audio_frame(2, 10, b"\x00\x01" * 1600))
            ws.send_bytes(encode_v2_audio_frame(2, 11, b"\x00\x01" * 1600))

            acked = 0
            while acked < 11:
                ev = ws.receive_json()
                if ev["type"] == "audio_ack":
                    acked = max(acked, ev["acked_seq"])
            assert acked == 11

            # Trigger manual cue immediately -> must see restored recent_utterances from reconnect
            ws.send_json({"type": "manual_cue", "trace_id": "tr_reconn", "context_version": 4})
            while True:
                ev = ws.receive_json()
                if ev["type"] == "cue_final":
                    break

            ws.send_json({"type": "session_end"})
            while True:
                ev = ws.receive_json()
                if ev["type"] == "session_ended":
                    assert ev["last_acked_seq"] == 11
                    assert ev["audio_gap_count"] == 0
                    break

    assert len(llm.requests) == 1
    assert any(u.utterance_id == "utt_prev_1" for u in llm.requests[0].recent_utterances)


def test_session_end_cancels_inflight_slow_cue_immediately() -> None:
    llm = _CaptureLlm(slow_sec=5.0)
    app = create_app(asr_provider=MockAsrProvider(), llm_provider=llm)
    with TestClient(app) as client:
        with client.websocket_connect("/ws/sessions/sess_u3_end") as ws:
            ws.send_json({"type": "session_start", "protocol_version": 2, "context_version": 1})
            assert ws.receive_json()["type"] == "session_ack"
            ws.send_json({"type": "manual_cue", "trace_id": "tr_slow", "context_version": 1})
            ws.send_json({"type": "session_end"})
            ended = False
            while not ended:
                ev = ws.receive_json()
                if ev["type"] == "session_ended":
                    ended = True
            assert ended
