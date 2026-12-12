from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator

from fastapi.testclient import TestClient

from telecue_gateway.app import create_app
from telecue_gateway.domain import CueGenerationRequest
from telecue_gateway.fast_cue import FastCueConfig
from telecue_gateway.ports import AsrEvent, LlmCueChunk
from telecue_gateway.privacy import PrivacySafeLogger
from telecue_gateway.prompts import build_fast_cue_messages


class FakeAsrStream:
    def __init__(self, script: list[AsrEvent]) -> None:
        self._queue: asyncio.Queue[AsrEvent | None] = asyncio.Queue()
        self._script = list(script)
        self.received_bytes = 0

    async def send_audio(self, pcm_bytes: bytes) -> None:
        self.received_bytes += len(pcm_bytes)
        if self._script:
            await self._queue.put(self._script.pop(0))

    async def finish(self) -> None:
        while self._script:
            await self._queue.put(self._script.pop(0))
        await self._queue.put(None)

    async def events(self) -> AsyncIterator[AsrEvent]:
        while True:
            item = await self._queue.get()
            if item is None:
                break
            yield item

    async def close(self) -> None:
        await self._queue.put(None)


class FakeAsrProvider:
    def __init__(self, script: list[AsrEvent]) -> None:
        self._script = script
        self.last_stream: FakeAsrStream | None = None

    async def open_stream(
        self, session_id: str, sample_rate_hz: int = 16000
    ) -> FakeAsrStream:
        stream = FakeAsrStream(self._script)
        self.last_stream = stream
        return stream


class FakeLlmProvider:
    def __init__(
        self,
        chunks: list[LlmCueChunk],
        delay_sec: float = 0.0,
    ) -> None:
        self._chunks = chunks
        self._delay_sec = delay_sec
        self.requests: list[CueGenerationRequest] = []
        self.built_prompts: list[list[dict[str, str]]] = []

    async def stream_merged_gate_and_cue(
        self, request: CueGenerationRequest
    ) -> AsyncIterator[LlmCueChunk]:
        self.requests.append(request)
        self.built_prompts.append(build_fast_cue_messages(request))
        for chunk in self._chunks:
            if self._delay_sec > 0:
                await asyncio.sleep(self._delay_sec)
            yield chunk


class ListHandler(logging.Handler):
    def __init__(self) -> None:
        super().__init__()
        self.messages: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.messages.append(record.getMessage())


def test_health_and_manual_fast_cue_flow_with_privacy_audit() -> None:
    secret_utterance = "客户问私有化部署含SOC2合规能不能本周五交付并且打六折"
    asr = FakeAsrProvider(
        [
            AsrEvent(
                utterance_id="utt_01",
                text=secret_utterance,
                is_final=True,
                start_ms=100,
                end_ms=2600,
            )
        ]
    )
    llm = FakeLlmProvider(
        [
            LlmCueChunk(
                delta="先确认合规审计范围，不口头承诺六折或本周交付。\n",
                should_cue=True,
                topic_key="soc2_pricing_delivery",
                category="blind_spot_rescue",
                priority=92,
            ),
            LlmCueChunk(
                delta="反问：贵司上线节点是试点还是全量合规验收？",
                done=True,
            ),
        ]
    )

    py_logger = logging.getLogger("telecue.test.privacy")
    py_logger.setLevel(logging.INFO)
    py_logger.propagate = False
    handler = ListHandler()
    py_logger.handlers = [handler]

    app = create_app(
        asr_provider=asr,
        llm_provider=llm,
        logger=PrivacySafeLogger(py_logger),
    )
    client = TestClient(app)

    assert client.get("/health").json() == {"status": "ok", "service": "telecue-gateway"}

    with client.websocket_connect("/ws/sessions/sess_01") as ws:
        ws.send_json(
            {
                "type": "session_start",
                "context_version": 1,
                "seller_profile": {
                    "owner_name": "Alex",
                    "product_summary": "Telecue enterprise SaaS",
                    "capabilities": ["标准云端部署", "角色权限管理"],
                    "pricing_boundaries": ["年付最低9折，不接受口头特批"],
                    "delivery_boundaries": ["标准交付周期2周，不支持无评估加急"],
                },
            }
        )
        ack = ws.receive_json()
        assert ack == {"type": "session_ack", "session_id": "sess_01", "context_version": 1}

        ws.send_bytes(b"\x01\x02" * 1600)
        frames = [ws.receive_json(), ws.receive_json()]
        types = {f["type"] for f in frames}
        assert types == {"telemetry", "utterance"}
        utt_frame = next(f for f in frames if f["type"] == "utterance")
        assert utt_frame["utterance"]["utterance_id"] == "utt_01"

        ws.send_json(
            {
                "type": "manual_cue",
                "trace_id": "tr_rescue_1",
                "trigger_utterance_id": "utt_01",
                "context_version": 1,
            }
        )

        received = []
        while True:
            msg = ws.receive_json()
            received.append(msg)
            if msg["type"] == "cue_final":
                break

        stages = [m["stage"] for m in received if m["type"] == "telemetry"]
        assert "llm_first_token" in stages
        assert "llm_complete" in stages
        deltas = [m for m in received if m["type"] == "cue_delta"]
        assert len(deltas) == 2

        cue = received[-1]["cue"]
        assert cue["trace_id"] == "tr_rescue_1"
        assert cue["trigger_utterance_id"] == "utt_01"
        assert cue["topic_key"] == "soc2_pricing_delivery"
        assert cue["category"] == "blind_spot_rescue"
        assert cue["context_version"] == 1
        assert cue["source"] == "manual"
        assert 1 <= len(cue["lines"]) <= 2
        assert cue["expires_at_ms"] > 0

        ws.send_json({"type": "session_end"})
        end_msg = ws.receive_json()
        assert end_msg == {"type": "session_ended", "session_id": "sess_01"}

    # Verify Seller Profile commercial fact guardrails were injected into the prompt.
    assert len(llm.built_prompts) == 1
    sys_prompt = llm.built_prompts[0][0]["content"]
    assert "年付最低9折" in sys_prompt
    assert "标准交付周期2周" in sys_prompt

    # Privacy audit: no log line may contain any substring of the raw transcript.
    assert len(handler.messages) > 0
    for line in handler.messages:
        assert "SOC2" not in line
        assert "私有化" not in line
        assert "打六折" not in line
        assert "先确认合规" not in line


def test_context_version_supersedes_inflight_cue() -> None:
    asr = FakeAsrProvider([])
    llm = FakeLlmProvider(
        chunks=[
            LlmCueChunk(delta="旧话题线索第一段", should_cue=True, topic_key="old_topic"),
            LlmCueChunk(delta="旧话题线索第二段", done=True),
        ],
        delay_sec=0.15,
    )
    app = create_app(asr_provider=asr, llm_provider=llm)
    client = TestClient(app)

    with client.websocket_connect("/ws/sessions/sess_cancel") as ws:
        ws.send_json({"type": "session_start", "context_version": 1})
        assert ws.receive_json()["type"] == "session_ack"

        ws.send_json({"type": "manual_cue", "trace_id": "tr_old", "context_version": 1})
        ws.send_json({"type": "context_update", "context_version": 2})

        cancelled = None
        for _ in range(6):
            msg = ws.receive_json()
            if msg["type"] == "cue_cancelled":
                cancelled = msg
                break
        assert cancelled is not None
        assert cancelled["trace_id"] == "tr_old"
        assert cancelled["reason"] == "context_version_superseded"
        assert cancelled["context_version"] == 2


def test_hard_deadline_aborts_slow_cue() -> None:
    asr = FakeAsrProvider([])
    llm = FakeLlmProvider(
        chunks=[LlmCueChunk(delta="too slow", should_cue=True, done=True)],
        delay_sec=0.25,
    )
    app = create_app(
        asr_provider=asr,
        llm_provider=llm,
        fast_cue_config=FastCueConfig(deadline_ms=60),
    )
    client = TestClient(app)

    with client.websocket_connect("/ws/sessions/sess_timeout") as ws:
        ws.send_json({"type": "session_start", "context_version": 1})
        assert ws.receive_json()["type"] == "session_ack"

        ws.send_json({"type": "manual_cue", "trace_id": "tr_slow", "context_version": 1})
        messages = [ws.receive_json(), ws.receive_json()]
        cancelled = next(m for m in messages if m["type"] == "cue_cancelled")
        assert cancelled["trace_id"] == "tr_slow"
        assert cancelled["reason"] == "deadline_exceeded"


def test_auto_cue_gated_out_emits_cancellation() -> None:
    asr = FakeAsrProvider([])
    llm = FakeLlmProvider(
        chunks=[LlmCueChunk(should_cue=False, topic_key="smalltalk", done=True)],
    )
    app = create_app(asr_provider=asr, llm_provider=llm)
    client = TestClient(app)

    with client.websocket_connect("/ws/sessions/sess_gate") as ws:
        ws.send_json({"type": "session_start", "context_version": 1})
        assert ws.receive_json()["type"] == "session_ack"

        ws.send_json({"type": "auto_cue", "trace_id": "tr_auto_1", "context_version": 1})
        msg = ws.receive_json()
        assert msg["type"] == "cue_cancelled"
        assert msg["trace_id"] == "tr_auto_1"
        assert msg["reason"] == "gated_out"
