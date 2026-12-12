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
    assert [c.commitment_id for c in parsed.commitment_candidates] == ["cm_valid"]
    assert parsed.commitment_candidates[0].status == "unconfirmed"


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
            "event": "test",
            "session_id": "sess_1",
            "reason": {"nested_secret": "绝密对话"},
            "provider": ["list_smuggle"],
        }
    )
    assert sanitized == {"event": "test", "session_id": "sess_1"}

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
