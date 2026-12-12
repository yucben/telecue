from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import av
import pytest
from fastapi.testclient import TestClient

from telecue_gateway.app import create_app
from telecue_gateway.audio_decode import BYTES_PER_SAMPLE, _extract_valid_pcm_bytes
from telecue_gateway.config import GatewaySettings
from telecue_gateway.domain import CueGenerationRequest, Utterance
from telecue_gateway.eval_cli import run_replay_eval
from telecue_gateway.fast_cue import FastCueConfig
from telecue_gateway.ports import LlmCueChunk
from telecue_gateway.privacy import sanitize_log_fields
from telecue_gateway.providers import (
    DashScopeParaformerAsrStream,
    MockAsrProvider,
    MockLlmProvider,
    ProviderRequestError,
)
from telecue_gateway.review import parse_review_json

REPO_ROOT = Path(__file__).resolve().parents[2]
LOCAL_FIXTURE = REPO_ROOT / "素材" / "2026年11月24日 11点15分.m4a"


class FailingLlmProvider:
    async def stream_merged_gate_and_cue(
        self, request: CueGenerationRequest
    ) -> AsyncIterator[LlmCueChunk]:
        if False:
            yield LlmCueChunk()
        raise ProviderRequestError("upstream 500")


class SlowFinalDeliveryLlmProvider:
    async def stream_merged_gate_and_cue(
        self, request: CueGenerationRequest
    ) -> AsyncIterator[LlmCueChunk]:
        await asyncio.sleep(0.04)
        yield LlmCueChunk(delta="line1", should_cue=True, topic_key="t", done=False)
        await asyncio.sleep(0.12)
        yield LlmCueChunk(delta="line2", done=True)


def test_provider_exception_emits_terminal_cue_cancelled() -> None:
    app = create_app(asr_provider=MockAsrProvider(), llm_provider=FailingLlmProvider())
    client = TestClient(app)
    with client.websocket_connect("/ws/sessions/sess_err") as ws:
        ws.send_json({"type": "session_start", "context_version": 1})
        assert ws.receive_json()["type"] == "session_ack"

        ws.send_json({"type": "manual_cue", "trace_id": "tr_err", "context_version": 1})
        frames = [ws.receive_json(), ws.receive_json()]
        cancelled = next(f for f in frames if f["type"] == "cue_cancelled")
        assert cancelled["trace_id"] == "tr_err"
        assert cancelled["reason"] == "provider_error"


def test_deadline_blocks_late_final_cue_transmission() -> None:
    app = create_app(
        asr_provider=MockAsrProvider(),
        llm_provider=SlowFinalDeliveryLlmProvider(),
        fast_cue_config=FastCueConfig(deadline_ms=90),
    )
    client = TestClient(app)
    with client.websocket_connect("/ws/sessions/sess_late") as ws:
        ws.send_json({"type": "session_start", "context_version": 1})
        assert ws.receive_json()["type"] == "session_ack"

        ws.send_json({"type": "manual_cue", "trace_id": "tr_late", "context_version": 1})
        seen_types = []
        while True:
            msg = ws.receive_json()
            seen_types.append(msg["type"])
            if msg["type"] in ("cue_final", "cue_cancelled"):
                assert msg["type"] == "cue_cancelled"
                assert msg["reason"] == "deadline_exceeded"
                break
        assert "cue_final" not in seen_types


def test_commitment_evidence_rejects_fabricated_or_empty_quotes() -> None:
    utterances = [
        Utterance(
            utterance_id="utt_real",
            session_id="sess_1",
            text="周五前我把产品手册发你",
            speaker="owner",
            start_ms=0,
            end_ms=2000,
        )
    ]
    raw = json.dumps(
        {
            "new_knowledge_and_blind_spots": [],
            "requirement_gaps_and_next_steps": [],
            "commitment_candidates": [
                {
                    "commitment_id": "cm_valid",
                    "summary": "周五前发产品手册",
                    "source_utterance_id": "utt_real",
                    "source_quote": "周五前我把产品手册发你",
                    "confidence": 0.85,
                },
                {
                    "commitment_id": "cm_fake_quote",
                    "summary": "打五折",
                    "source_utterance_id": "utt_real",
                    "source_quote": "我答应给你打五折",
                    "confidence": 0.9,
                },
                {
                    "commitment_id": "cm_missing_utt",
                    "summary": "空承诺",
                    "source_utterance_id": "utt_nonexistent",
                    "source_quote": "周五前我把产品手册发你",
                    "confidence": 0.9,
                },
                {
                    "commitment_id": "cm_empty",
                    "summary": "",
                    "source_utterance_id": "utt_real",
                    "source_quote": "",
                    "confidence": 0.5,
                },
            ],
            "seller_communication_upgrades": [],
        },
        ensure_ascii=False,
    )
    parsed = parse_review_json(raw, session_id="sess_1", utterances=utterances)
    assert len(parsed.commitment_candidates) == 1
    assert parsed.commitment_candidates[0].source_quote == "周五前我把产品手册发你"
    assert parsed.commitment_candidates[0].status == "unconfirmed"


def test_duplicate_model_commitment_ids_get_distinct_stable_ids() -> None:
    utterances = [
        Utterance(utterance_id="utt_a", session_id="s", text="明天发报价", speaker="owner", start_ms=0, end_ms=1000),
        Utterance(utterance_id="utt_b", session_id="s", text="周五安排演示", speaker="owner", start_ms=1000, end_ms=2000),
    ]
    raw = json.dumps(
        {
            "commitment_candidates": [
                {"commitment_id": "cm_1", "summary": "发报价", "source_utterance_id": "utt_a", "source_quote": "明天发报价", "confidence": 0.8},
                {"commitment_id": "cm_1", "summary": "安排演示", "source_utterance_id": "utt_b", "source_quote": "周五安排演示", "confidence": 0.8},
            ]
        },
        ensure_ascii=False,
    )
    parsed = parse_review_json(raw, session_id="s", utterances=utterances)
    assert len(parsed.commitment_candidates) == 2
    assert parsed.commitment_candidates[0].commitment_id != parsed.commitment_candidates[1].commitment_id


@pytest.mark.asyncio
async def test_slow_circuit_breaker_opens_on_synthesis_failures_despite_healthy_probes() -> None:
    import httpx
    from telecue_gateway.config import SlowChannelCircuitBreaker
    from telecue_gateway.privacy import PrivacySafeLogger
    from telecue_gateway.review import SellerReviewRequest, generate_seller_review

    breaker = SlowChannelCircuitBreaker(failure_threshold=2, recovery_timeout_sec=60.0)

    def ok_probe(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200)

    def bad_401_probe(request: httpx.Request) -> httpx.Response:
        return httpx.Response(401)

    async with httpx.AsyncClient(transport=httpx.MockTransport(bad_401_probe)) as client_401:
        assert await breaker.probe_health("https://magpie.example/v1", client=client_401) is False
    breaker.record_success()  # Reset before testing synthesis failure persistence across healthy 200 probes

    class AlwaysFailSummary:
        async def synthesize_review_json(self, messages: list[dict[str, str]]) -> str:
            raise RuntimeError("synthesis failed")

    req = SellerReviewRequest(
        session_id="s",
        utterances=[Utterance(utterance_id="u1", session_id="s", text="明天发你", start_ms=0, end_ms=1000)],
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(ok_probe)) as client_200:
        assert await breaker.probe_health("https://magpie.example/v1", client=client_200) is True
        await generate_seller_review(req, slow_provider=AlwaysFailSummary(), circuit_breaker=breaker, logger=PrivacySafeLogger())
        assert breaker.is_open is False
        # Healthy 200 probe MUST NOT reset previous synthesis failure!
        assert await breaker.probe_health("https://magpie.example/v1", client=client_200) is True
        await generate_seller_review(req, slow_provider=AlwaysFailSummary(), circuit_breaker=breaker, logger=PrivacySafeLogger())
        assert breaker.is_open is True


def test_privacy_sanitizer_hashes_arbitrary_ascii_ids_and_rejects_query_token() -> None:
    from telecue_gateway.privacy import redact_transport_message

    sanitized = sanitize_log_fields(
        {
            "event": "cue_complete",
            "trace_id": "Call.Maria.at.5550123",
            "session_id": "sess_0123abcd",
            "reason": "raw prose with spaces",
        }
    )
    assert sanitized["session_id"].startswith("opaque_")
    assert "Maria" not in sanitized["trace_id"]
    assert "5550123" not in sanitized["trace_id"]
    assert sanitized["trace_id"].startswith("opaque_")
    assert sanitized["reason"] == "other_reason"
    assert redact_transport_message('WebSocket /ws/sessions/Call.Maria.at.5550123 [accepted]') == (
        "WebSocket /ws/sessions/<redacted> [accepted]"
    )

    app = create_app(
        asr_provider=MockAsrProvider(),
        llm_provider=MockLlmProvider(),
        gateway_auth_token="tok-xyz",
    )
    client = TestClient(app)
    with pytest.raises(Exception):
        with client.websocket_connect("/ws/sessions/s1?token=tok-xyz"):
            pass
    with client.websocket_connect("/ws/sessions/s1", headers={"Authorization": "Bearer tok-xyz"}) as ws:
        ws.send_json({"type": "session_start", "context_version": 1})
        assert ws.receive_json()["type"] == "session_ack"


def test_unicode_escapes_and_non_string_lines_validation() -> None:
    from telecue_gateway.providers import extract_partial_cue_lines, parse_merged_cue_json

    escaped_prefix = '{"should_cue": true, "lines": ["\\u8bf7\\u786e\\u8ba4\\u62a5\\u4ef7"]}'
    assert extract_partial_cue_lines(escaped_prefix) == "请确认报价"
    assert extract_partial_cue_lines('{"lines": [null]}') == ""
    assert extract_partial_cue_lines('{"lines": [{"text": "hello"}]}') == ""
    assert extract_partial_cue_lines('{"lines": null, "notes": ["unrelated"]}') == ""
    # Split high surrogate at prefix tail MUST NOT emit an unpaired surrogate character!
    split_surrogate = extract_partial_cue_lines('{"lines": ["ok \\ud83d')
    assert not any(0xD800 <= ord(c) <= 0xDFFF for c in split_surrogate)

    with pytest.raises(ProviderRequestError):
        parse_merged_cue_json('{"should_cue": true, "lines": [null]}')
    with pytest.raises(ProviderRequestError):
        parse_merged_cue_json('{"should_cue": true, "lines": [{"text": "hello"}]}')
    with pytest.raises(ProviderRequestError):
        parse_merged_cue_json('{"should_cue": true, "lines": "plain"}')


def test_distinct_promises_sharing_same_quote_and_case_sensitive_units_keep_distinct_ids() -> None:
    utt = Utterance(
        utterance_id="utt_multi",
        session_id="s",
        text="Provide 100 Mb/s or 100 MB/s and demo",
        speaker="owner",
        start_ms=0,
        end_ms=2500,
    )
    raw = json.dumps(
        {
            "commitment_candidates": [
                {
                    "commitment_id": "cm_1",
                    "summary": "Provide 100 Mb/s",
                    "source_utterance_id": "utt_multi",
                    "source_quote": utt.text,
                    "confidence": 0.85,
                },
                {
                    "commitment_id": "cm_2",
                    "summary": "Provide 100 MB/s",
                    "source_utterance_id": "utt_multi",
                    "source_quote": utt.text,
                    "confidence": 0.85,
                },
            ]
        },
        ensure_ascii=False,
    )
    parsed = parse_review_json(raw, session_id="s", utterances=[utt])
    assert len(parsed.commitment_candidates) == 2
    assert parsed.commitment_candidates[0].commitment_id != parsed.commitment_candidates[1].commitment_id


def test_asr_send_failure_and_premature_iterator_end_close_with_1011() -> None:
    from starlette.websockets import WebSocketDisconnect

    class SendFailAsrStream:
        async def send_audio(self, pcm_bytes: bytes) -> None:
            raise RuntimeError("broken pipe")

        async def finish(self) -> None:
            return None

        async def events(self) -> AsyncIterator[Any]:
            await asyncio.sleep(5.0)
            if False:
                yield None

        async def close(self) -> None:
            return None

    class PrematureEndAsrStream:
        async def send_audio(self, pcm_bytes: bytes) -> None:
            return None

        async def finish(self) -> None:
            return None

        async def events(self) -> AsyncIterator[Any]:
            if False:
                yield None

        async def close(self) -> None:
            return None

    class SingleStreamProvider:
        def __init__(self, stream: Any) -> None:
            self._stream = stream

        async def open_stream(self, session_id: str, sample_rate_hz: int = 16000) -> Any:
            return self._stream

    client1 = TestClient(create_app(asr_provider=SingleStreamProvider(SendFailAsrStream()), llm_provider=MockLlmProvider()))
    with client1.websocket_connect("/ws/sessions/sess_00001111") as ws:
        ws.send_bytes(b"\x00\x01" * 160)
        err = ws.receive_json()
        assert err["type"] == "error"
        assert err["code"] == "asr_send_failed"
        with pytest.raises(WebSocketDisconnect) as exc_info:
            ws.receive_json()
        assert exc_info.value.code == 1011

    client2 = TestClient(create_app(asr_provider=SingleStreamProvider(PrematureEndAsrStream()), llm_provider=MockLlmProvider()))
    with client2.websocket_connect("/ws/sessions/sess_00002222") as ws:
        err = ws.receive_json()
        assert err["type"] == "error"
        assert err["code"] == "asr_stream_ended_unexpectedly"
        with pytest.raises(WebSocketDisconnect) as exc_info2:
            ws.receive_json()
        assert exc_info2.value.code == 1011


def test_empty_structured_cue_rejected_and_sse_never_streams_raw_json() -> None:
    from telecue_gateway.providers import extract_partial_cue_lines

    prefix = '{"should_cue": true, "topic_key": "price", "lines": ["先守住报价红线", "反问对方'
    extracted = extract_partial_cue_lines(prefix)
    assert "should_cue" not in extracted
    assert "{" not in extracted
    assert "先守住报价红线" in extracted
    assert "反问对方" in extracted

    class EmptyCueLlm:
        async def stream_merged_gate_and_cue(
            self, request: CueGenerationRequest
        ) -> AsyncIterator[LlmCueChunk]:
            yield LlmCueChunk(delta="", should_cue=False, topic_key="empty", done=True)

    app = create_app(asr_provider=MockAsrProvider(), llm_provider=EmptyCueLlm())
    client = TestClient(app)
    with client.websocket_connect("/ws/sessions/s_empty_cue") as ws:
        ws.send_json({"type": "session_start", "context_version": 1})
        assert ws.receive_json()["type"] == "session_ack"
        ws.send_json({"type": "manual_cue", "trace_id": "tr_e", "context_version": 1})
        msg = ws.receive_json()
        assert msg["type"] == "cue_cancelled"
        assert msg["reason"] == "empty_cue"


def test_asr_runtime_failure_terminates_ws_session() -> None:
    class FailingAsrStream:
        async def send_audio(self, pcm_bytes: bytes) -> None:
            return None

        async def finish(self) -> None:
            return None

        async def events(self) -> AsyncIterator[Any]:
            if False:
                yield None
            raise RuntimeError("asr disconnected")

        async def close(self) -> None:
            return None

    class FailingAsrProvider:
        async def open_stream(self, session_id: str, sample_rate_hz: int = 16000) -> Any:
            return FailingAsrStream()

    app = create_app(asr_provider=FailingAsrProvider(), llm_provider=MockLlmProvider())
    client = TestClient(app)
    with client.websocket_connect("/ws/sessions/s_asr_fail") as ws:
        err = ws.receive_json()
        assert err["type"] == "error"
        assert err["code"] == "asr_stream_failed"


@pytest.mark.asyncio
async def test_dashscope_waits_for_task_started_and_generates_unique_utterance_ids() -> None:
    class FakeDashScopeWs:
        def __init__(self, startup_event: str) -> None:
            self.sent: list[Any] = []
            self._incoming = [
                json.dumps({"header": {"event": startup_event}}),
                json.dumps(
                    {
                        "header": {"event": "result-generated"},
                        "payload": {
                            "output": {
                                "sentence": {
                                    "text": "测试句子",
                                    "sentence_end": True,
                                    "begin_time": 0,
                                    "end_time": 1200,
                                }
                            }
                        },
                    }
                ),
                json.dumps({"header": {"event": "task-finished"}}),
            ]
            self.closed = False

        async def send(self, data: Any) -> None:
            self.sent.append(data)

        async def recv(self) -> str:
            return self._incoming.pop(0)

        def __aiter__(self) -> AsyncIterator[str]:
            async def gen() -> AsyncIterator[str]:
                while self._incoming:
                    yield self._incoming.pop(0)
            return gen()

        async def close(self) -> None:
            self.closed = True

    ws1 = FakeDashScopeWs("task-started")
    ws2 = FakeDashScopeWs("task-started")

    s1 = DashScopeParaformerAsrStream("wss://x", "key", "m", "sess_same", ws_factory=lambda u, k: asyncio.sleep(0, result=ws1))
    s2 = DashScopeParaformerAsrStream("wss://x", "key", "m", "sess_same", ws_factory=lambda u, k: asyncio.sleep(0, result=ws2))
    await s1.connect()
    await s2.connect()
    await s1.send_audio(b"\x00\x01" * 160)
    ev1 = [e async for e in s1.events()]
    ev2 = [e async for e in s2.events()]
    assert ev1[0].utterance_id != ev2[0].utterance_id

    ws_fail = FakeDashScopeWs("task-failed")
    s_fail = DashScopeParaformerAsrStream("wss://x", "key", "m", "sess_fail", ws_factory=lambda u, k: asyncio.sleep(0, result=ws_fail))
    with pytest.raises(ProviderRequestError):
        await s_fail.connect()


def test_live_replay_cli_rejects_magpie_even_when_settings_default_to_mock(tmp_path: Path) -> None:
    if not LOCAL_FIXTURE.exists():
        pytest.skip("Local private .m4a fixture not present")
    cfg = GatewaySettings(
        fast_llm_provider="mock",
        fast_llm_base_url="https://magpie-proxy.example.com/v1",
    )
    with pytest.raises(ValueError, match="forbidden on the latency-critical fast Cue channel"):
        run_replay_eval(
            audio_path=LOCAL_FIXTURE,
            out_dir=tmp_path,
            mode="live",
            start_sec=0.0,
            duration_sec=2.0,
            settings=cfg,
        )


def test_privacy_logger_drops_nested_objects_and_auth_token_enforced() -> None:
    sanitized = sanitize_log_fields(
        {
            "event": "ws_session_connected",
            "session_id": "sess_0123abcd",
            "reason": {"nested_secret": "绝密对话"},
            "provider": ["list_smuggle"],
        }
    )
    assert sanitized["event"] == "ws_session_connected"
    assert sanitized["session_id"].startswith("opaque_")
    assert set(sanitized.keys()) == {"event", "session_id"}

    app = create_app(
        asr_provider=MockAsrProvider(),
        llm_provider=MockLlmProvider(),
        gateway_auth_token="secret-token-123",
    )
    client = TestClient(app)
    assert client.post("/api/v1/sessions/s1/review", json={"utterances": []}).status_code == 401
    assert (
        client.post(
            "/api/v1/sessions/s1/review",
            json={"utterances": []},
            headers={"Authorization": "Bearer secret-token-123"},
        ).status_code
        == 200
    )


@pytest.mark.skipif(not LOCAL_FIXTURE.exists(), reason="Local private .m4a fixture not present")
def test_pyav_extract_valid_pcm_strips_plane_padding() -> None:
    resampler = av.AudioResampler(format="s16", layout="mono", rate=16000)
    checked = 0
    with av.open(str(LOCAL_FIXTURE)) as container:
        stream = next(s for s in container.streams if s.type == "audio")
        for packet in container.demux(stream):
            for frame in packet.decode():
                for resampled in resampler.resample(frame):
                    raw = _extract_valid_pcm_bytes(resampled)
                    assert len(raw) == resampled.samples * BYTES_PER_SAMPLE
                    checked += 1
                    if checked >= 50:
                        return
    assert checked >= 10
