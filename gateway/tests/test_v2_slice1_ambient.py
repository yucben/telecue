from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
import json
import struct
import time
from typing import Any

from fastapi.testclient import TestClient
import httpx
import pytest

from telecue_gateway.ambient import DualTrackAckTracker
from telecue_gateway.app import create_app
from telecue_gateway.domain import CueGenerationRequest
from telecue_gateway.ports import AsrEvent, LlmCueChunk
from telecue_gateway.protocol import (
    encode_v2_audio_frame,
    encode_v3_audio_frame,
    parse_binary_audio_frame,
)
from telecue_gateway.providers import (
    OpenAITranscriptionsAsrStream,
    parse_merged_cue_json,
)


def test_tcq3_dual_track_frame_roundtrip_and_tcq2_compat() -> None:
    pcm = b"\x10\x00" * 160
    v3_pb = encode_v3_audio_frame(
        2,
        42,
        pcm,
        track="playback",
        capture_wall_ms=1797127400123,
    )
    decoded_v3 = parse_binary_audio_frame(v3_pb, negotiated_v2=True)
    assert decoded_v3.is_v2 is True
    assert decoded_v3.frame_version == 3
    assert decoded_v3.stream_epoch == 2
    assert decoded_v3.audio_seq == 42
    assert decoded_v3.track == "playback"
    assert decoded_v3.capture_wall_ms == 1797127400123
    assert decoded_v3.pcm_bytes == pcm

    v2 = encode_v2_audio_frame(1, 7, pcm)
    decoded_v2 = parse_binary_audio_frame(v2, negotiated_v2=True)
    assert decoded_v2.frame_version == 2
    assert decoded_v2.track == "mic"
    assert decoded_v2.capture_wall_ms == 0


def test_dual_track_ack_tracker_never_prematurely_acks_slower_track() -> None:
    tracker = DualTrackAckTracker()
    for seq in range(1, 6):
        tracker.enqueue("playback", seq)
    tracker.enqueue("mic", 6)

    # Mic finishes seq 6 early while playback 1..5 are still in flight: cumulative ACK must stay 0!
    assert tracker.complete_through("mic", 6) == 0
    # Playback finishes 1..3: cumulative ACK advances only to 3
    assert tracker.complete_through("playback", 3) == 3
    # Playback finishes 4..5: both 1..5 and 6 are complete -> cumulative ACK jumps to 6!
    assert tracker.complete_through("playback", 5) == 6


def test_strict_should_cue_boolean_parsing() -> None:
    parsed_str_false = parse_merged_cue_json(
        '{"should_cue": "false", "topic_key": "noise", "lines": ["bad"]}'
    )
    assert parsed_str_false.should_cue is False

    parsed_missing = parse_merged_cue_json('{"topic_key": "noise", "lines": ["bad"]}')
    assert parsed_missing.should_cue is False

    parsed_true = parse_merged_cue_json(
        '{"should_cue": true, "topic_key": "ok", "lines": ["good"]}'
    )
    assert parsed_true.should_cue is True


@pytest.mark.asyncio
async def test_http_asr_smart_split_never_prematurely_acks_untranscribed_tail() -> None:
    """Regression test for P0-8: 63 frames (4032ms) split at 2000ms must ACK 31, never 62."""
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, json={"text": f"分段{calls}"})

    transport = httpx.MockTransport(handler)
    stream = OpenAITranscriptionsAsrStream(
        endpoint_url="http://127.0.0.1:3425/v1/audio/transcriptions",
        api_key="test-key",
        model="mock-asr",
        session_id="sess_ack",
        chunk_ms=2000,
        idle_flush_ms=0,
        transport=transport,
    )
    await stream.start()

    # Construct 63 frames of 64ms each (2048 bytes = 1024 samples per frame -> total 4032ms):
    # Frames 1..30 are loud speech (RMS ~2000), frame 31..32 around 2000ms has quiet pause (RMS 0),
    # Frames 33..63 are loud speech again (untranscribed tail in buffer after first 2000ms split!).
    loud_frame = struct.pack("<1024h", *([2000, -2000] * 512))
    quiet_frame = b"\x00\x00" * 1024

    for seq in range(1, 64):
        frame = quiet_frame if seq in (31, 32) else loud_frame
        await stream.send_audio(frame, audio_seq=seq)

    await stream.finish()
    events: list[AsrEvent] = []
    async for ev in stream.events():
        events.append(ev)
    await stream.close()

    assert len(events) >= 2
    # First chunk split near 2000ms (31..32 frames): MUST NOT prematurely ACK seq 62!
    assert 30 <= events[0].ack_seq <= 32
    assert events[-1].ack_seq == 63


class DualTrackScriptedAsrStream:
    def __init__(self, track_tag: str) -> None:
        self._track_tag = track_tag
        self._q: asyncio.Queue[AsrEvent | None] = asyncio.Queue()
        self._idx = 0

    async def send_audio(self, pcm_bytes: bytes) -> None:
        self._idx += 1
        text = pcm_bytes.decode("utf-8")
        await self._q.put(
            AsrEvent(
                utterance_id=f"utt_{self._track_tag}_{self._idx}",
                text=text,
                is_final=True,
                start_ms=(self._idx - 1) * 2000,
                end_ms=self._idx * 2000,
            )
        )

    async def finish(self) -> None:
        await self._q.put(None)

    async def events(self) -> AsyncIterator[AsrEvent]:
        while True:
            item = await self._q.get()
            if item is None:
                break
            yield item

    async def close(self) -> None:
        return


class DualTrackScriptedAsrProvider:
    async def open_stream(self, session_id: str, sample_rate_hz: int = 16000) -> DualTrackScriptedAsrStream:
        tag = "pb" if session_id.endswith("_pb") else "mic"
        return DualTrackScriptedAsrStream(tag)


class AmbientFakeLlmProvider:
    def __init__(self) -> None:
        self.fast_requests: list[CueGenerationRequest] = []
        self.complete_json_calls: list[list[dict[str, str]]] = []

    async def stream_merged_gate_and_cue(
        self, request: CueGenerationRequest
    ) -> AsyncIterator[LlmCueChunk]:
        self.fast_requests.append(request)
        yield LlmCueChunk(
            delta="日区电商客户询价要求打折并关注AI改造\n先锚定最耗人环节谈试点，折扣绑定年度规模",
            should_cue=True,
            topic_key="jp_discount_rescue",
            category="blind_spot_rescue",
            priority=85,
            done=True,
        )

    async def complete_json(self, messages: list[dict[str, str]], max_tokens: int = 700) -> str:
        self.complete_json_calls.append(messages)
        user_content = messages[-1]["content"]
        if "Intent Kind:" in user_content:
            assert "生死有命，富贵在天" in user_content
            assert "帮我看一下这个。视频可以悟出道。" in user_content
            return json.dumps(
                {
                    "headline": "果决破局胜过坐等命数",
                    "summary": "这段《陆判》故事表面讲生死命数，实则对比了听天由命与主动借势破局的两种姿态。",
                    "key_points": [
                        "不要拿“生死有命”当被动等待的借口",
                        "真正的机会属于敢在关键节点果决出手的人",
                    ],
                    "suggested_action": "放到创业与业务推进上：先锁定关键筹码果断验证，而非等外部条件完美。",
                },
                ensure_ascii=False,
            )
        return json.dumps({"action": "STAY_SILENT"})


def _utf8_pcm(text: str) -> bytes:
    raw = text.encode("utf-8")
    if len(raw) % 2 == 1:
        raw += b" "
    return raw


def test_v2_slice1_zero_click_media_silence_and_voice_query_insight() -> None:
    asr = DualTrackScriptedAsrProvider()
    llm = AmbientFakeLlmProvider()
    app = create_app(asr_provider=asr, llm_provider=llm, ambient_settle_ms=60)
    client = TestClient(app)

    with client.websocket_connect("/ws/sessions/sess_v2_media") as ws:
        ws.send_json({"type": "session_start", "protocol_version": 3, "stream_epoch": 1, "context_version": 1})
        ack = ws.receive_json()
        assert ack["type"] == "session_ack"
        assert ack["protocol_version"] == 3
        assert "dual_track_audio" in ack["capabilities"]

        # 1) Passive Douyin playback on track="playback": 0 LLM calls, 0 cues/cards!
        t_base = 1797127400000
        ws.send_bytes(
            encode_v3_audio_frame(
                1,
                1,
                _utf8_pcm("生死有命，富贵在天。"),
                track="playback",
                capture_wall_ms=t_base,
            )
        )
        ws.send_bytes(
            encode_v3_audio_frame(
                1,
                2,
                _utf8_pcm("送一颗顶好的美人头来，陆判你真会挑地方下手。"),
                track="playback",
                capture_wall_ms=t_base + 2000,
            )
        )

        utts_seen = 0
        while utts_seen < 2:
            msg = ws.receive_json()
            if msg["type"] == "utterance":
                assert msg["utterance"]["track"] == "playback"
                assert msg["utterance"]["speaker"] == "media"
                utts_seen += 1

        time.sleep(0.12)
        assert len(llm.fast_requests) == 0
        assert len(llm.complete_json_calls) == 0

        # 2) Owner speaks two split 2s shards on track="mic" without pressing ANY button!
        ws.send_bytes(
            encode_v3_audio_frame(
                1,
                3,
                _utf8_pcm("帮我看一下这个。"),
                track="mic",
                capture_wall_ms=t_base + 10000,
            )
        )
        ws.send_bytes(
            encode_v3_audio_frame(
                1,
                4,
                _utf8_pcm("视频可以悟出道。"),
                track="mic",
                capture_wall_ms=t_base + 10800,
            )
        )

        got_loading = False
        insight_card: dict[str, Any] | None = None
        for _ in range(15):
            msg = ws.receive_json()
            if msg["type"] == "insight_loading":
                got_loading = True
            elif msg["type"] == "insight_card":
                insight_card = msg["card"]
                break

        assert got_loading is True
        assert insight_card is not None
        assert insight_card["kind"] == "voice_answer"
        assert "果决破局" in insight_card["headline"]
        assert len(insight_card["key_points"]) == 2

        ws.send_json({"type": "session_end"})


def test_v2_slice1_zero_click_commercial_rescue_and_topic_reset_isolation() -> None:
    asr = DualTrackScriptedAsrProvider()
    llm = AmbientFakeLlmProvider()
    app = create_app(asr_provider=asr, llm_provider=llm, ambient_settle_ms=60)
    client = TestClient(app)

    with client.websocket_connect("/ws/sessions/sess_v2_sales") as ws:
        ws.send_json({"type": "session_start", "protocol_version": 3, "stream_epoch": 1, "context_version": 1})
        assert ws.receive_json()["type"] == "session_ack"

        # Prospect asks "多少钱？能不能打7折？" -> zero-click FAST_RESCUE fires automatically!
        ws.send_bytes(
            encode_v3_audio_frame(
                1,
                1,
                _utf8_pcm("多少钱？能不能打7折？"),
                track="mic",
                capture_wall_ms=1797128000000,
            )
        )

        auto_cue = None
        for _ in range(12):
            msg = ws.receive_json()
            if msg["type"] == "cue_final":
                auto_cue = msg["cue"]
                break
        assert auto_cue is not None
        assert auto_cue["source"] == "auto_live"
        assert llm.fast_requests[-1].cue_source == "auto_live"

        # Advance topic ("换话题"): old utterances must NOT leak into subsequent topic prompts!
        ws.send_json({"type": "context_update", "context_version": 2, "reset_topic": True})
        ws.send_bytes(
            encode_v3_audio_frame(
                1,
                2,
                _utf8_pcm("新话题：我们聊聊私有化部署方案。"),
                track="mic",
                capture_wall_ms=1797128020000,
            )
        )
        ws.receive_json()  # telemetry or ack
        ws.send_json({"type": "manual_cue", "trace_id": "tr_new_topic", "context_version": 2})
        for _ in range(12):
            msg = ws.receive_json()
            if msg["type"] == "cue_final" and msg["cue"]["trace_id"] == "tr_new_topic":
                break

        latest_req = [r for r in llm.fast_requests if r.trace_id == "tr_new_topic"][-1]
        texts_in_req = [u.text for u in latest_req.recent_utterances]
        assert all("打7折" not in t for t in texts_in_req)
        assert "打7折" not in latest_req.episode_context

        ws.send_json({"type": "session_end"})
