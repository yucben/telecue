from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from pathlib import Path

import httpx
import pytest
from fastapi.testclient import TestClient

from telecue_gateway.app import create_app
from telecue_gateway.domain import CueGenerationRequest
from telecue_gateway.eval_cli import run_replay_eval
from telecue_gateway.ports import AsrEvent, AsrStream, LlmCueChunk
from telecue_gateway.providers import (
    DashScopeParaformerAsrProvider,
    OpenAICompatibleLlmProvider,
)


class _PartialThenFinalAsrStream:
    def __init__(self) -> None:
        self._q: asyncio.Queue[AsrEvent | None] = asyncio.Queue()

    async def send_audio(self, pcm_bytes: bytes) -> None:
        if len(pcm_bytes) > 0:
            await self._q.put(
                AsrEvent(
                    utterance_id="utt_live_1",
                    text="客户正在问私有化部署价格",
                    is_final=False,
                    start_ms=0,
                    end_ms=1200,
                    revision=1,
                    stability=0.8,
                )
            )

    async def finish(self) -> None:
        await self._q.put(
            AsrEvent(
                utterance_id="utt_live_1",
                text="客户正在问私有化部署价格和交付周期",
                is_final=True,
                start_ms=0,
                end_ms=2000,
                revision=2,
                stability=1.0,
            )
        )
        await self._q.put(None)

    async def events(self) -> AsyncIterator[AsrEvent]:
        while True:
            item = await self._q.get()
            if item is None:
                break
            yield item

    async def close(self) -> None:
        await self._q.put(None)


class _PartialAsrProvider:
    async def open_stream(self, session_id: str, sample_rate_hz: int = 16000) -> AsrStream:
        return _PartialThenFinalAsrStream()


class _RecordingLlmProvider:
    def __init__(self) -> None:
        self.requests: list[CueGenerationRequest] = []

    async def stream_merged_gate_and_cue(
        self, request: CueGenerationRequest
    ) -> AsyncIterator[LlmCueChunk]:
        self.requests.append(request)
        yield LlmCueChunk(
            delta="确认部署范围后再报正式价",
            should_cue=True,
            topic_key="private_deploy",
            category="requirement_probe",
            priority=90,
            done=True,
        )


def test_manual_rescue_uses_stable_partial_while_auto_waits_for_final() -> None:
    llm = _RecordingLlmProvider()
    app = create_app(asr_provider=_PartialAsrProvider(), llm_provider=llm)
    with TestClient(app) as client:
        with client.websocket_connect("/ws/sessions/sess_u1_partial") as ws:
            ws.send_json({"type": "session_start", "context_version": 1})
            assert ws.receive_json()["type"] == "session_ack"

            ws.send_bytes(b"\x10\x00" * 512)
            partial_msg = ws.receive_json()
            assert partial_msg["type"] == "utterance"
            assert partial_msg["utterance"]["is_final"] is False
            assert partial_msg["utterance"]["revision"] == 1

            # Auto cue before final must NOT see unfinalized partial in recent_utterances.
            ws.send_json({"type": "auto_cue", "trace_id": "tr_auto", "context_version": 1})
            while True:
                ev = ws.receive_json()
                if ev["type"] in ("cue_final", "cue_cancelled"):
                    break

            # Manual rescue MUST see the stable in-flight partial.
            ws.send_json({"type": "manual_cue", "trace_id": "tr_man", "context_version": 2})
            while True:
                ev = ws.receive_json()
                if ev["type"] == "cue_final":
                    break

            ws.send_json({"type": "session_end"})
            while True:
                ev = ws.receive_json()
                if ev["type"] == "session_ended":
                    break

    assert len(llm.requests) == 2
    assert llm.requests[0].recent_utterances == []
    assert len(llm.requests[1].recent_utterances) == 1
    assert llm.requests[1].recent_utterances[0].utterance_id == "utt_live_1"
    assert llm.requests[1].recent_utterances[0].is_final is False


@pytest.mark.asyncio
async def test_dashscope_keeps_stable_utterance_id_and_increments_revision_until_final() -> None:
    frames = [
        json.dumps({"header": {"event": "task-started"}}),
        json.dumps({
            "header": {"event": "result-generated"},
            "payload": {"output": {"sentence": {"text": "我们想", "sentence_end": False, "begin_time": 0, "end_time": 400}}},
        }),
        json.dumps({
            "header": {"event": "result-generated"},
            "payload": {"output": {"sentence": {"text": "我们想要私有化", "sentence_end": False, "begin_time": 0, "end_time": 900}}},
        }),
        json.dumps({
            "header": {"event": "result-generated"},
            "payload": {"output": {"sentence": {"text": "我们想要私有化部署", "sentence_end": True, "begin_time": 0, "end_time": 1300}}},
        }),
        json.dumps({
            "header": {"event": "result-generated"},
            "payload": {"output": {"sentence": {"text": "什么时候能上", "sentence_end": True, "begin_time": 1400, "end_time": 2100}}},
        }),
        json.dumps({"header": {"event": "task-finished"}}),
    ]

    class _FakeWs:
        def __init__(self) -> None:
            self._idx = 0

        async def send(self, _data: object) -> None:
            return None

        async def recv(self) -> str:
            val = frames[self._idx]
            self._idx += 1
            return val

        def __aiter__(self):
            return self

        async def __anext__(self) -> str:
            if self._idx >= len(frames):
                raise StopAsyncIteration
            return await self.recv()

        async def close(self) -> None:
            return None

    async def ws_factory(_url: str, _key: str) -> _FakeWs:
        return _FakeWs()

    provider = DashScopeParaformerAsrProvider("wss://example.invalid", "k", "paraformer", ws_factory=ws_factory)
    stream = await provider.open_stream("sess_rev")
    events = [ev async for ev in stream.events()]
    await stream.close()

    assert len(events) == 4
    assert events[0].utterance_id == events[1].utterance_id == events[2].utterance_id
    assert [events[0].revision, events[1].revision, events[2].revision] == [1, 2, 3]
    assert events[2].is_final is True
    assert events[3].utterance_id != events[2].utterance_id
    assert events[3].revision == 1


@pytest.mark.asyncio
async def test_openai_llm_provider_reuses_pooled_http_client() -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"choices": [{"message": {"content": '{"ok":true}'}}]})

    provider = OpenAICompatibleLlmProvider(
        base_url="https://api.deepseek.com/v1",
        api_key="test-key",
        model="deepseek-chat",
        transport=httpx.MockTransport(handler),
    )
    out1 = await provider.complete_json([{"role": "user", "content": "hi"}])
    client1 = provider._pooled_client
    out2 = await provider.complete_json([{"role": "user", "content": "hi2"}])
    client2 = provider._pooled_client
    assert out1 == '{"ok":true}' and out2 == '{"ok":true}'
    assert client1 is not None and client1 is client2
    await provider.aclose()
    assert provider._pooled_client is None


def test_eval_cli_supports_vad_streaming_mode(tmp_path: Path) -> None:
    import wave

    wav_path = tmp_path / "tone.wav"
    # 1s loud speech-like pulse + 1s silence
    loud = (b"\x00\x20" * 16000)
    quiet = (b"\x00\x00" * 16000)
    with wave.open(str(wav_path), "wb") as wf:
        wf.setnchannels(1)
        wf.setsampwidth(2)
        wf.setframerate(16000)
        wf.writeframes(loud + quiet)

    summary = run_replay_eval(
        audio_path=wav_path,
        out_dir=tmp_path / "out",
        mode="mock",
        duration_sec=2.0,
        vad_streaming=True,
    )
    assert summary.vad_streaming is True
    assert summary.speech_frames_sent > 0
    assert summary.cues_received >= 1
