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

from telecue_gateway.ambient import (
    DualTrackAckTracker,
    EpisodeBuffer,
    SemanticTurn,
    TrackTimelineMapper,
    classify_turn_stage0,
    sanitize_insight_card_fields,
)
from telecue_gateway.app import create_app
from telecue_gateway.domain import CueGenerationRequest, SellerProfile, Utterance
from telecue_gateway.policy import validate_cue_commercial_safety
from telecue_gateway.ports import AsrEvent, LlmCueChunk
from telecue_gateway.protocol import (
    encode_v2_audio_frame,
    encode_v3_audio_frame,
    parse_binary_audio_frame,
)
from telecue_gateway.providers import (
    OpenAICompatibleLlmProvider,
    OpenAITranscriptionsAsrProvider,
    OpenAITranscriptionsAsrStream,
    parse_merged_cue_json,
)
from telecue_gateway.review import SellerReviewRequest, build_deterministic_review, parse_review_json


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


def test_p2_tcq3_rejected_when_negotiated_version_is_v2() -> None:
    pcm = b"\x01\x00" * 80
    v3_frame = encode_v3_audio_frame(1, 1, pcm, track="playback", capture_wall_ms=123456)
    with pytest.raises(ValueError, match="protocol_version < 3"):
        parse_binary_audio_frame(v3_frame, negotiated_v2=True, negotiated_version=2)


def test_b02_two_digit_discount_never_authorizes_five_fold_discount() -> None:
    now_ms = int(time.time() * 1000)
    profile = SellerProfile(
        pricing_boundaries=["年付最高可申请八五折", "两年期合同可申请85折"],
    )
    blocked_cn = validate_cue_commercial_safety(["可以直接给客户打五折签约"], profile=profile, now_ms=now_ms)
    assert blocked_cn.downgraded is True

    blocked_num = validate_cue_commercial_safety(["最低可以给到5折优惠"], profile=profile, now_ms=now_ms)
    assert blocked_num.downgraded is True

    allowed_85 = validate_cue_commercial_safety(["年付可按授权申请8.5折"], profile=profile, now_ms=now_ms)
    assert allowed_85.downgraded is False


def test_b03_commercial_rescue_priority_and_insight_card_policy_sanitization() -> None:
    now_ms = int(time.time() * 1000)
    profile = SellerProfile()

    for phrase in ("能不能打7折？", "多少钱？", "太贵了！"):
        turn = SemanticTurn(
            turn_id="t1",
            session_id="s1",
            track="mic",
            text=phrase,
            trigger_utterance_id="u1",
            utterance_ids=("u1",),
            start_wall_ms=1000,
            end_wall_ms=2000,
            context_version=1,
            topic_epoch=1,
        )
        assert classify_turn_stage0(turn, profile=profile, has_recent_playback=True) == "FAST_RESCUE"

    head, summary, points, action = sanitize_insight_card_fields(
        headline="直接承诺五折拿下客户",
        summary="告诉客户单价3000元并且保证3天上线",
        key_points=["最低可打5折", "先确认客户预算区间与核心卡点"],
        suggested_action="当场承诺五折优惠",
        profile=profile,
        now_ms=now_ms,
    )
    assert "五折" not in head
    assert "3000元" not in summary
    assert all("5折" not in pt for pt in points)
    assert any("核心卡点" in pt for pt in points)
    assert "五折" not in action


@pytest.mark.asyncio
async def test_b01_and_b06_idle_flush_cancellation_lossless_and_short_48ms_tail_acks() -> None:
    # B06: 48ms (1536 bytes < 250ms) frame must idle-flush and emit ACK without finish()!
    def short_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"text": ""})

    short_stream = OpenAITranscriptionsAsrStream(
        endpoint_url="http://127.0.0.1:3425/v1/audio/transcriptions",
        api_key="test-key",
        model="mock-asr",
        session_id="sess_b06",
        chunk_ms=2000,
        idle_flush_ms=40,
        transport=httpx.MockTransport(short_handler),
    )
    await short_stream.start()
    await short_stream.send_audio(b"\x00\x00" * 768, audio_seq=1)  # 48ms = 1536 bytes
    ev = await asyncio.wait_for(short_stream.events().__anext__(), timeout=1.5)
    assert ev.ack_seq == 1
    await short_stream.finish()
    await short_stream.close()

    # B01: Cancelling idle flush while _chunk_queue is full MUST NOT drop buffered audio or ACK!
    gate = asyncio.Event()
    transcribed_count = 0

    class GatedTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            nonlocal transcribed_count
            await gate.wait()
            transcribed_count += 1
            return httpx.Response(200, json={"text": f"块{transcribed_count}"})

    full_stream = OpenAITranscriptionsAsrStream(
        endpoint_url="http://127.0.0.1:3425/v1/audio/transcriptions",
        api_key="test-key",
        model="mock-asr",
        session_id="sess_b01",
        chunk_ms=400,  # 12800 bytes
        idle_flush_ms=30,
        transport=GatedTransport(),
    )
    await full_stream.start()
    chunk_400ms = b"\x00\x00" * 6400  # 12800 bytes -> exact 400ms chunk
    # Enqueue 17 full 400ms chunks: 1 in worker_loop awaiting gate + 16 filling _chunk_queue(maxsize=16)!
    for seq in range(1, 18):
        await full_stream.send_audio(chunk_400ms, audio_seq=seq)
    assert full_stream._chunk_queue.full()

    # Send short 100ms frame (seq=18) -> schedules idle flush, which wakes after 30ms and waits on full queue.
    await full_stream.send_audio(b"\x00\x00" * 1600, audio_seq=18)
    await asyncio.sleep(0.06)
    # Now send seq=19 BEFORE queue drains -> cancels in-flight _idle_flush_after_delay!
    await full_stream.send_audio(b"\x00\x00" * 1600, audio_seq=19)
    assert len(full_stream._buffer) == 6400  # Both seq 18 and seq 19 (3200 + 3200 bytes) intact!

    gate.set()
    await full_stream.finish()
    out_events = [e async for e in full_stream.events()]
    await full_stream.close()

    assert len(out_events) == 18  # 17 full chunks + 1 combined tail (seq 18+19)
    assert out_events[-1].ack_seq == 19


@pytest.mark.asyncio
async def test_p1_auto_cue_sse_suppresses_delta_when_should_cue_is_false() -> None:
    sse_lines = [
        'data: {"choices":[{"delta":{"content":"{\\"topic_key\\":\\"x\\",\\"lines\\":[\\"不应流式泄漏\\"],\\"should_cue\\":false}"}}]}\n\n',
        "data: [DONE]\n\n",
    ]

    class SseTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, content="".join(sse_lines).encode("utf-8"))

    provider = OpenAICompatibleLlmProvider(
        base_url="https://api.example.com/v1",
        api_key="sk-test",
        model="fast-model",
        transport=SseTransport(),
        enforce_fast_channel_boundary=False,
    )
    req = CueGenerationRequest(
        trace_id="tr_sse_1",
        session_id="s_sse",
        trigger_utterance_id="utt_sse_1",
        context_version=1,
        manual_trigger=False,
        cue_source="auto_live",
    )
    chunks = [c async for c in provider.stream_merged_gate_and_cue(req)]
    await provider.aclose()

    assert all(not c.delta for c in chunks if not c.done)
    assert chunks[-1].done is True
    assert chunks[-1].should_cue is False


def test_b04_b05_b08_b09_b10_end_to_end_regressions() -> None:
    # Real byte-accurate HTTP ASR with controllable response delay on chunk 2 (B04/B08/B09)
    asr_calls = 0

    class PacedHttpTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            nonlocal asr_calls
            asr_calls += 1
            idx = asr_calls
            if idx == 1:
                # Slow playback chunk that finishes AFTER reset_topic=True (B04)
                await asyncio.sleep(0.12)
                return httpx.Response(200, json={"text": "旧话题抖音台词不应混入新话题"})
            if idx == 2:
                return httpx.Response(200, json={"text": "帮我看一下这个视频"})
            if idx == 3:
                # Second consecutive 2s mic shard delayed 100ms > settle_ms(50ms) (B09)
                await asyncio.sleep(0.10)
                return httpx.Response(200, json={"text": "讲了什么创业道理？"})
            return httpx.Response(200, json={"text": "帮我看一下这段新视频讲了什么？"})

    asr = OpenAITranscriptionsAsrProvider(
        http_url="http://127.0.0.1:3425/v1",
        api_key="test-key",
        model="mock-http-asr",
        chunk_ms=2000,
        idle_flush_ms=40,
        transport=PacedHttpTransport(),
    )

    class SlowControllableLlm(AmbientFakeLlmProvider):
        def __init__(self) -> None:
            super().__init__()
            self.voice_queries_seen: list[str] = []
            self.delay_sec = 0.0

        async def complete_json(self, messages: list[dict[str, str]], max_tokens: int = 700) -> str:
            if self.delay_sec > 0:
                await asyncio.sleep(self.delay_sec)
            user_content = messages[-1]["content"]
            if "Intent Kind:" in user_content:
                self.voice_queries_seen.append(user_content)
                return json.dumps(
                    {
                        "headline": "合并分片洞察",
                        "summary": "成功将两个2秒分片合并为单轮提问且隔离了旧话题。",
                        "key_points": ["分片零割裂", "旧话题零串台"],
                        "suggested_action": "继续保持。",
                    },
                    ensure_ascii=False,
                )
            return json.dumps({"action": "STAY_SILENT"})

    llm = SlowControllableLlm()
    app = create_app(asr_provider=asr, llm_provider=llm, ambient_settle_ms=50)
    client = TestClient(app)

    pcm_2s = b"\x00\x00" * 32000  # 64000 bytes = exact 2000ms at 16kHz PCM16
    t0 = 1797129000000

    with client.websocket_connect("/ws/sessions/sess_b04_b09") as ws:
        # B05: Reconnect session_start with topic_epoch=2 drops stale epoch=1 and keeps epoch=2 playback!
        ws.send_json(
            {
                "type": "session_start",
                "protocol_version": 3,
                "stream_epoch": 1,
                "context_version": 2,
                "topic_epoch": 2,
                "recent_utterances": [
                    {
                        "utterance_id": "u_old_ep1",
                        "session_id": "sess_b04_b09",
                        "text": "第一轮旧话题残留",
                        "track": "playback",
                        "speaker": "media",
                        "topic_epoch": 1,
                        "capture_wall_ms": t0 - 5000,
                        "start_ms": 0,
                        "end_ms": 2000,
                        "is_final": True,
                    },
                    {
                        "utterance_id": "u_pb_ep2",
                        "session_id": "sess_b04_b09",
                        "text": "第二轮有效耳机播客背景",
                        "track": "playback",
                        "speaker": "media",
                        "topic_epoch": 2,
                        "capture_wall_ms": t0 - 1000,
                        "start_ms": 2000,
                        "end_ms": 4000,
                        "is_final": True,
                    },
                ],
            }
        )
        assert ws.receive_json()["type"] == "session_ack"

        # Send playback chunk (seq=1) in topic_epoch=2, then IMMEDIATELY reset_topic=True (-> epoch 3) BEFORE ASR finishes!
        ws.send_bytes(encode_v3_audio_frame(1, 1, pcm_2s, track="playback", capture_wall_ms=t0 + 2000))
        time.sleep(0.02)
        ws.send_json({"type": "context_update", "context_version": 3, "reset_topic": True})

        # B04 + B29: Historical final utterance from topic_epoch=2 is delivered with topic_epoch=2 for archival
        # while NEVER entering active topic_epoch=3 prompts, and seq=1 deferred audio_ack still advances!
        acked_1 = False
        for _ in range(10):
            msg = ws.receive_json()
            if msg["type"] == "utterance" and msg["utterance"]["text"] == "旧话题抖音台词不应混入新话题":
                assert msg["utterance"]["topic_epoch"] == 2
            if msg["type"] == "audio_ack" and msg["acked_seq"] >= 1:
                acked_1 = True
                break
        assert acked_1 is True

        # Non-reset profile update (P1): context_update(reset_topic=False) must NOT wipe active topic_epoch=3!
        ws.send_bytes(encode_v3_audio_frame(1, 2, pcm_2s, track="mic", capture_wall_ms=t0 + 6000))
        ws.send_bytes(encode_v3_audio_frame(1, 3, pcm_2s, track="mic", capture_wall_ms=t0 + 8000))

        card_msg = None
        for _ in range(20):
            msg = ws.receive_json()
            if msg["type"] == "insight_card":
                card_msg = msg["card"]
                break
        assert card_msg is not None
        # B08/B09: Two consecutive 2000ms shards merged into ONE voice query call!
        assert len(llm.voice_queries_seen) == 1
        prompt_sent = llm.voice_queries_seen[0]
        assert "帮我看一下这个视频讲了什么创业道理？" in prompt_sent
        assert "旧话题抖音台词不应混入新话题" not in prompt_sent
        assert "第一轮旧话题残留" not in prompt_sent

        # B10: Muting ambient_mode while insight synthesis is in-flight cancels delivery!
        llm.delay_sec = 0.25
        ws.send_bytes(encode_v3_audio_frame(1, 4, pcm_2s, track="mic", capture_wall_ms=t0 + 15000))
        # Wait until insight_loading fires, then mute immediately!
        got_second_loading = False
        for _ in range(15):
            msg = ws.receive_json()
            if msg["type"] == "insight_loading":
                got_second_loading = True
                break
        assert got_second_loading is True
        ws.send_json({"type": "ambient_mode", "enabled": False})
        time.sleep(0.32)
        ws.send_json({"type": "session_end"})
        for _ in range(15):
            rem = ws.receive_json()
            assert rem["type"] != "insight_card"
            if rem["type"] == "session_ended":
                break


def test_b19_b20_n06_n09_adversarial_discounts_deep_assist_fallback_media_commitments_and_v1_framing() -> None:
    now_ms = int(time.time() * 1000)

    # B19: 7.25折, 七五五折, spaced "八 五折", and "12.5% off" suffix must NEVER fail open!
    empty_profile = SellerProfile()
    assert validate_cue_commercial_safety(["可以直接打7.25折"], empty_profile, now_ms=now_ms).downgraded is True
    assert validate_cue_commercial_safety(["可以直接打七五五折"], empty_profile, now_ms=now_ms).downgraded is True

    spaced_85 = SellerProfile(pricing_boundaries=["授权最高八 五折"])
    assert validate_cue_commercial_safety(["可以直接打五折"], spaced_85, now_ms=now_ms).downgraded is True
    assert validate_cue_commercial_safety(["可申请8.5折"], spaced_85, now_ms=now_ms).downgraded is False

    pct_12_5 = SellerProfile(pricing_boundaries=["年付最高12.5% off"])
    assert validate_cue_commercial_safety(["可以直接打95折"], pct_12_5, now_ms=now_ms).downgraded is True
    assert validate_cue_commercial_safety(["可申请八七五折"], pct_12_5, now_ms=now_ms).downgraded is False

    # N09: Structurally valid TCQ3 playback packet rejected on negotiated_version=1
    v3_packet = encode_v3_audio_frame(1, 1, b"\x02\x00" * 80, track="playback", capture_wall_ms=1000)
    with pytest.raises(ValueError, match="protocol_version 1"):
        parse_binary_audio_frame(v3_packet, negotiated_v2=False, negotiated_version=1)

    # N06: Playback/media utterances excluded from commitment extraction & quote validation
    media_utt = Utterance(
        utterance_id="u_media_1",
        session_id="s_rev",
        text="主播说周五一定把资料发你并安排演示",
        speaker="media",
        track="playback",
        start_ms=0,
        end_ms=2000,
        is_final=True,
    )
    det_rev = build_deterministic_review(SellerReviewRequest(session_id="s_rev", utterances=[media_utt]))
    assert det_rev.commitment_candidates == []
    parsed_rev = parse_review_json(
        json.dumps(
            {
                "commitment_candidates": [
                    {
                        "commitment_id": "cm_1",
                        "summary": "周五发资料",
                        "source_utterance_id": "u_media_1",
                        "source_quote": "周五一定把资料发你",
                    }
                ]
            }
        ),
        "s_rev",
        [media_utt],
    )
    assert parsed_rev.commitment_candidates == []

    # N04: Out-of-order EpisodeBuffer rendering sorts chronologically & prunes non-head expired items
    buf = EpisodeBuffer()
    buf.append(
        Utterance(
            utterance_id="u_newer",
            session_id="s1",
            text="后说的麦克风提问",
            track="mic",
            capture_start_wall_ms=500_000,
            capture_wall_ms=502_000,
            start_ms=0,
            end_ms=2000,
        ),
        now_wall_ms=502_000,
        topic_epoch=1,
    )
    buf.append(
        Utterance(
            utterance_id="u_expired_late",
            session_id="s1",
            text="超过五分钟的延迟旧片段",
            track="playback",
            speaker="media",
            capture_start_wall_ms=100_000,
            capture_wall_ms=102_000,
            start_ms=0,
            end_ms=2000,
        ),
        now_wall_ms=502_000,
        topic_epoch=1,
    )
    rendered = buf.render_window(now_wall_ms=502_000)
    assert "超过五分钟的延迟旧片段" not in rendered
    assert "后说的麦克风提问" in rendered

    # B20: /deep-assist fallback never echoes raw unapproved discount excerpt
    class FailingJsonLlm(AmbientFakeLlmProvider):
        async def complete_json(self, messages: list[dict[str, str]], max_tokens: int = 700) -> str:
            raise RuntimeError("slow_llm_down")

    app = create_app(asr_provider=DualTrackScriptedAsrProvider(), llm_provider=FailingJsonLlm())
    client = TestClient(app)
    resp = client.post(
        "/api/v1/sessions/sess_b20/deep-assist",
        json={
            "session_id": "sess_b20",
            "recent_utterances": [
                {
                    "utterance_id": "u_adv",
                    "session_id": "sess_b20",
                    "text": "直接打五折并且报3000元",
                    "start_ms": 0,
                    "end_ms": 1000,
                    "is_final": True,
                }
            ],
        },
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["channel"] == "fallback"
    assert "五折" not in body["concept_breakdown"]
    assert "3000元" not in body["concept_breakdown"]


def test_b12_b13_b14_b21_b22_same_track_topic_boundary_prompt_gen_eviction_mute_and_parallel_shutdown() -> None:
    prompts_seen: list[str] = []
    req_idx = 0
    track_start_times: list[float] = []

    class SurgicalHttpTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            nonlocal req_idx
            req_idx += 1
            cur = req_idx
            raw_body = (await request.aread()).decode("utf-8", errors="ignore")
            m = ""
            if 'name="prompt"' in raw_body:
                after = raw_body.split('name="prompt"', 1)[1]
                m = after.split("\r\n\r\n", 1)[1].split("\r\n--", 1)[0] if "\r\n\r\n" in after else ""
            prompts_seen.append(m)

            if cur == 1:
                # B12 + B13 + B14: Topic 1 chunk delayed until AFTER topic reset AND 520 new frames!
                await asyncio.sleep(0.18)
                return httpx.Response(200, json={"text": "旧话题机密词汇ALPHA"})
            if cur == 2:
                # B12: Post-reset Topic 2 640ms audio MUST be transcribed separately and delivered!
                return httpx.Response(200, json={"text": "新话题正常交付内容"})
            if cur == 3:
                # B21: Spoken while muted, completes AFTER unmute -> must NOT trigger fast cue!
                await asyncio.sleep(0.12)
                return httpx.Response(200, json={"text": "多少钱？能不能打7折？"})
            # Shutdown parallel flush requests (B22)
            track_start_times.append(time.monotonic())
            await asyncio.sleep(0.15)
            return httpx.Response(200, json={"text": f"尾音{cur}"})

    asr = OpenAITranscriptionsAsrProvider(
        http_url="http://127.0.0.1:3425/v1",
        api_key="test-key",
        model="mock-http-asr",
        chunk_ms=2000,
        idle_flush_ms=650,
        transport=SurgicalHttpTransport(),
    )
    llm = AmbientFakeLlmProvider()
    app = create_app(asr_provider=asr, llm_provider=llm, ambient_settle_ms=40)
    client = TestClient(app)

    pcm_320ms = b"\x00\x00" * 5120  # 10240 bytes = 320ms
    pcm_640ms = b"\x00\x00" * 10240  # 20480 bytes = 640ms
    t0 = 1797130000000

    with client.websocket_connect("/ws/sessions/sess_r2_all") as ws:
        ws.send_json({"type": "session_start", "protocol_version": 3, "stream_epoch": 1, "context_version": 1})
        assert ws.receive_json()["type"] == "session_ack"

        # 1) B12 + B13: Send 320ms MIC audio (seq=1), reset topic BEFORE idle_flush(650ms), then send 640ms MIC audio (seq=2)!
        ws.send_bytes(encode_v3_audio_frame(1, 1, pcm_320ms, track="mic", capture_wall_ms=t0 + 320))
        ws.send_json({"type": "context_update", "context_version": 2, "reset_topic": True})
        ws.send_bytes(encode_v3_audio_frame(1, 2, pcm_640ms, track="mic", capture_wall_ms=t0 + 1500))

        # Wait for seq 1+2 to flush and finish (req 1 took 180ms and completed AFTER reset_prompt_context!)
        delivered_utts: list[dict[str, Any]] = []
        acked_up_to = 0
        deadline = time.monotonic() + 2.5
        while acked_up_to < 2 and time.monotonic() < deadline:
            msg = ws.receive_json()
            if msg["type"] == "utterance":
                delivered_utts.append(msg["utterance"])
            elif msg["type"] == "audio_ack":
                acked_up_to = max(acked_up_to, msg["acked_seq"])

        # B12 + B29: Both historical Topic 1 final (topic_epoch=1) AND new Topic 2 640ms final (topic_epoch=2) are delivered!
        by_text = {u["text"]: u["topic_epoch"] for u in delivered_utts}
        assert by_text == {"旧话题机密词汇ALPHA": 1, "新话题正常交付内容": 2}
        assert acked_up_to == 2

        # 2) B21 + B13: Mute ambient mode, speak commercial MIC query (seq=3), and try explicit auto_cue while muted!
        ws.send_json({"type": "ambient_mode", "enabled": False})
        ws.send_json({"type": "auto_cue", "trace_id": "tr_muted_auto", "context_version": 2, "mode": "auto_live"})
        cancelled_msg = None
        for _ in range(6):
            msg = ws.receive_json()
            if msg["type"] == "cue_cancelled" and msg["trace_id"] == "tr_muted_auto":
                cancelled_msg = msg
                break
        assert cancelled_msg is not None
        assert cancelled_msg["reason"] == "ambient_muted"
        assert len(llm.fast_requests) == 0

        # Submit 2000ms commercial MIC audio while muted, then UNMUTE before HTTP ASR finishes!
        ws.send_bytes(encode_v3_audio_frame(1, 3, b"\x00\x00" * 32000, track="mic", capture_wall_ms=t0 + 4000))
        time.sleep(0.03)
        ws.send_json({"type": "ambient_mode", "enabled": True})

        while acked_up_to < 3:
            msg = ws.receive_json()
            assert msg["type"] not in ("cue_delta", "cue_final")
            if msg["type"] == "audio_ack":
                acked_up_to = max(acked_up_to, msg["acked_seq"])
        time.sleep(0.10)
        # B21: Zero automatic LLM fast rescue requests triggered by muted audio after unmuting!
        assert len(llm.fast_requests) == 0
        # B13: Old topic transcript "旧话题机密词汇ALPHA" NEVER leaked into subsequent HTTP prompt!
        assert all("旧话题机密词汇ALPHA" not in p for p in prompts_seen)

        # 3) B22: Buffer 320ms on BOTH mic (seq=4) and playback (seq=5), then immediately send session_end!
        track_start_times.clear()
        t_end_sent = time.monotonic()
        ws.send_bytes(encode_v3_audio_frame(1, 4, pcm_320ms, track="mic", capture_wall_ms=t0 + 6000))
        ws.send_bytes(encode_v3_audio_frame(1, 5, pcm_320ms, track="playback", capture_wall_ms=t0 + 6000))
        ws.send_json({"type": "session_end"})

        ended_msg = None
        for _ in range(20):
            msg = ws.receive_json()
            if msg["type"] == "session_ended":
                ended_msg = msg
                break
        t_elapsed = time.monotonic() - t_end_sent
        assert ended_msg is not None
        assert ended_msg["last_acked_seq"] == 5
        # Both tracks started HTTP transcription concurrently (<80ms apart, NOT serialized by 650ms idle flush!)
        assert len(track_start_times) == 2
        assert abs(track_start_times[1] - track_start_times[0]) < 0.08
        assert t_elapsed < 0.45


def test_b14_520_frames_after_topic_reset_never_relabels_delayed_old_transcript() -> None:
    req_count = 0

    class EvictionTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            nonlocal req_count
            await request.aread()
            req_count += 1
            cur = req_count
            if cur == 1:
                await asyncio.sleep(0.18)
                return httpx.Response(200, json={"text": "第1轮被延迟520帧的旧台词"})
            return httpx.Response(200, json={"text": f"新话题块{cur}"})

    asr = OpenAITranscriptionsAsrProvider(
        http_url="http://127.0.0.1:3425/v1",
        api_key="test-key",
        model="mock-http-asr",
        chunk_ms=2000,
        idle_flush_ms=60,
        transport=EvictionTransport(),
    )
    app = create_app(asr_provider=asr, llm_provider=AmbientFakeLlmProvider(), ambient_settle_ms=40)
    client = TestClient(app)

    pcm_2s = b"\x00\x00" * 32000
    pcm_32ms = b"\x00\x00" * 512  # 1024 bytes = 32ms
    t0 = 1797131000000

    with client.websocket_connect("/ws/sessions/sess_b14_520") as ws:
        ws.send_json({"type": "session_start", "protocol_version": 3, "stream_epoch": 1, "context_version": 1})
        assert ws.receive_json()["type"] == "session_ack"

        # 1) Submit 2-second chunk in topic_epoch=1 (delayed 180ms)
        ws.send_bytes(encode_v3_audio_frame(1, 1, pcm_2s, track="mic", capture_wall_ms=t0 + 2000))
        # 2) Reset topic to epoch=2
        ws.send_json({"type": "context_update", "context_version": 2, "reset_topic": True})
        # 3) Submit 520 additional 32ms frames (> 512!) while draining socket concurrently
        seen_utts: list[dict[str, Any]] = []
        for idx in range(2, 522):
            ws.send_bytes(encode_v3_audio_frame(1, idx, pcm_32ms, track="mic", capture_wall_ms=t0 + 2000 + idx * 32))

        ws.send_json({"type": "session_end"})
        ended = None
        for _ in range(100):
            msg = ws.receive_json()
            if msg["type"] == "utterance":
                seen_utts.append(msg["utterance"])
            elif msg["type"] == "session_ended":
                ended = msg
                break
        assert ended is not None
        assert ended["last_acked_seq"] == 521
        assert ended["audio_gap_count"] == 0
        # Delayed topic 1 utterance is delivered ONLY with topic_epoch=1 (NEVER relabeled as topic_epoch=2)!
        old_matches = [u for u in seen_utts if u["text"] == "第1轮被延迟520帧的旧台词"]
        assert len(old_matches) == 1
        assert old_matches[0]["topic_epoch"] == 1
        assert all(u["topic_epoch"] == 2 for u in seen_utts if u["text"] != "第1轮被延迟520帧的旧台词")


@pytest.mark.asyncio
async def test_b23_b24_b27_b28_b30_and_n13_n16_round3_regressions() -> None:
    now_ms = int(time.time() * 1000)

    # 1) B23: 10折 vs 1折/90% off, mixed 8点5折 / 8五折, and 八折半 vs 八折
    p_10 = SellerProfile(pricing_boundaries=["标准挂牌价10折"])
    assert validate_cue_commercial_safety(["可以直接打1折"], p_10, now_ms=now_ms).downgraded is True
    assert validate_cue_commercial_safety(["直接给90% off"], p_10, now_ms=now_ms).downgraded is True

    p_empty = SellerProfile()
    assert validate_cue_commercial_safety(["可以打8点5折"], p_empty, now_ms=now_ms).downgraded is True
    assert validate_cue_commercial_safety(["可以给8五折"], p_empty, now_ms=now_ms).downgraded is True

    p_8_half = SellerProfile(pricing_boundaries=["年付最高可给八折半"])
    assert validate_cue_commercial_safety(["可以直接给八折"], p_8_half, now_ms=now_ms).downgraded is True
    assert validate_cue_commercial_safety(["年付可申请8.5折"], p_8_half, now_ms=now_ms).downgraded is False

    # 2) N16: Structurally valid TCQ2 packet with stream_epoch=0 rejected on v1
    v2_ep0 = encode_v2_audio_frame(0, 1, b"\x01\x00" * 40)
    with pytest.raises(ValueError, match="protocol_version 1"):
        parse_binary_audio_frame(v2_ep0, negotiated_v2=False, negotiated_version=1)

    # 3) B27: Real capacity eviction (16,385 spans) fails closed on evicted [0, 32)
    mapper = TrackTimelineMapper(sample_rate_hz=16000, max_spans_per_track=16384)
    mapper.record_frame(
        track="mic",
        pcm_byte_len=1024,
        capture_wall_ms=1032,
        fallback_now_ms=1032,
        topic_epoch=1,
        ambient_enabled=False,
        ambient_gen=1,
    )
    for idx in range(1, 16385):
        w = 1032 + idx * 32
        mapper.record_frame(
            track="mic",
            pcm_byte_len=1024,
            capture_wall_ms=w,
            fallback_now_ms=w,
            topic_epoch=2,
            ambient_enabled=True,
            ambient_gen=2,
        )
    _ws, _we, ep_evicted, amb_evicted, gen_evicted = mapper.resolve_interval(
        track="mic",
        asr_start_ms=0,
        asr_end_ms=32,
        fallback_now_ms=999999,
        current_topic_epoch=2,
        is_final=True,
    )
    assert ep_evicted == 0
    assert amb_evicted is False
    assert gen_evicted == 0

    # 4) B28: HTTP smart split across a 10-second capture discontinuity preserves exact wall boundaries!
    def split_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"text": "块"})

    split_stream = OpenAITranscriptionsAsrStream(
        endpoint_url="http://127.0.0.1:3425/v1/audio/transcriptions",
        api_key="test-key",
        model="mock-asr",
        session_id="sess_b28",
        chunk_ms=2000,
        idle_flush_ms=0,
        transport=httpx.MockTransport(split_handler),
    )
    await split_stream.start()
    silent_64ms = b"\x00\x00" * 1024  # 2048 bytes = 64ms
    for i in range(1, 49):
        # 10-second capture gap after frame 16 (16 * 64 = 1024ms -> jumps +10,000ms)
        wall_end = (10_000 + i * 64) if i <= 16 else (20_000 + i * 64)
        await split_stream.send_audio(silent_64ms, audio_seq=i, topic_epoch=1, capture_wall_ms=wall_end)
    await split_stream.finish()
    b28_events = [ev async for ev in split_stream.events()]
    await split_stream.close()
    assert len(b28_events) == 2
    assert b28_events[0].capture_start_wall_ms == 10_000
    assert b28_events[0].capture_end_wall_ms == 22_000
    assert b28_events[1].capture_start_wall_ms == 22_000
    assert b28_events[1].capture_end_wall_ms == 23_072

    # 5) N13: Future playback (> turn.end_wall_ms) excluded from has_recent_playback & render_window
    ep_buf = EpisodeBuffer()
    ep_buf.append(
        Utterance(
            utterance_id="u_future_pb",
            session_id="s1",
            text="未来的视频台词",
            track="playback",
            speaker="media",
            capture_start_wall_ms=80_000,
            capture_wall_ms=82_000,
            start_ms=0,
            end_ms=2000,
        ),
        now_wall_ms=82_000,
        topic_epoch=1,
    )
    assert ep_buf.has_recent_playback(10_000) is False
    assert "未来的视频台词" not in ep_buf.render_window(now_wall_ms=10_000)

    # 6) B24 + B30 + N14 + N15: Absolute topic_epoch on context_update, rescue cooldown scoped per topic,
    # auto_shadow rejected while muted, and slow triage cancelled immediately on session_end!
    class TriageSlowLlm(AmbientFakeLlmProvider):
        async def complete_json(self, messages: list[dict[str, str]], max_tokens: int = 700) -> str:
            await asyncio.sleep(0.12)
            return json.dumps({"action": "FAST_RESCUE"})

    class SlowPlaybackAsrProvider:
        async def open_stream(self, session_id: str, sample_rate_hz: int = 16000) -> Any:
            is_pb = session_id.endswith("_pb")

            class _Stream:
                def __init__(self) -> None:
                    self._q: asyncio.Queue[AsrEvent | None] = asyncio.Queue()
                    self._idx = 0

                async def send_audio(self, pcm_bytes: bytes) -> None:
                    self._idx += 1
                    txt = pcm_bytes.decode("utf-8")
                    if is_pb:
                        await asyncio.sleep(0.25)
                    await self._q.put(
                        AsrEvent(
                            utterance_id=f"u_{'pb' if is_pb else 'mic'}_{self._idx}",
                            text=txt,
                            is_final=True,
                            start_ms=0,
                            end_ms=100,
                        )
                    )

                async def finish(self) -> None:
                    await self._q.put(None)

                async def events(self) -> AsyncIterator[AsrEvent]:
                    while True:
                        it = await self._q.get()
                        if it is None:
                            break
                        yield it

                async def close(self) -> None:
                    return

            return _Stream()

    triage_llm = TriageSlowLlm()
    app = create_app(asr_provider=SlowPlaybackAsrProvider(), llm_provider=triage_llm, ambient_settle_ms=30)
    client = TestClient(app)

    with client.websocket_connect("/ws/sessions/sess_b24_b30") as ws:
        ws.send_json({"type": "session_start", "protocol_version": 3, "stream_epoch": 1, "context_version": 1})
        assert ws.receive_json()["type"] == "session_ack"

        # B24: Multi-step offline topic jump sends absolute topic_epoch=3 in one context_update!
        ws.send_json({"type": "context_update", "context_version": 3, "reset_topic": True, "topic_epoch": 3})
        ws.send_bytes(encode_v3_audio_frame(1, 1, _utf8_pcm("多少钱？"), track="mic", capture_wall_ms=100_000))
        got_ep3 = False
        got_cue1 = False
        for _ in range(15):
            m = ws.receive_json()
            if m["type"] == "utterance":
                assert m["utterance"]["topic_epoch"] == 3
                got_ep3 = True
            elif m["type"] == "cue_final":
                got_cue1 = True
                break
        assert got_ep3 and got_cue1

        # N14: Advance to topic_epoch=4 immediately (<8s cooldown) -> new topic commercial objection MUST NOT be suppressed!
        ws.send_json({"type": "context_update", "context_version": 4, "reset_topic": True, "topic_epoch": 4})
        ws.send_bytes(encode_v3_audio_frame(1, 2, _utf8_pcm("太贵了！"), track="mic", capture_wall_ms=101_000))
        got_cue2 = False
        for _ in range(15):
            m = ws.receive_json()
            if m["type"] == "cue_final":
                got_cue2 = True
                break
        assert got_cue2 is True

        # N15: auto_shadow while muted must be cancelled without calling LLM
        before_reqs = len(triage_llm.fast_requests)
        ws.send_json({"type": "ambient_mode", "enabled": False})
        ws.send_json({"type": "auto_cue", "trace_id": "tr_shadow_muted", "context_version": 4, "mode": "auto_shadow"})
        for _ in range(6):
            m = ws.receive_json()
            if m["type"] == "cue_cancelled" and m["trace_id"] == "tr_shadow_muted":
                break
        assert len(triage_llm.fast_requests) == before_reqs
        ws.send_json({"type": "ambient_mode", "enabled": True})

        # B30: Start slow Stage-1 triage (120ms) + slow playback (250ms), then send session_end -> ZERO new fast_requests during shutdown!
        ws.send_bytes(
            encode_v3_audio_frame(
                1,
                3,
                _utf8_pcm("我们团队目前在评估跨区域协同流程的重构方向与组织落地路径"),
                track="mic",
                capture_wall_ms=110_000,
            )
        )
        ws.send_bytes(
            encode_v3_audio_frame(
                1,
                4,
                _utf8_pcm("后台播客慢速收尾"),
                track="playback",
                capture_wall_ms=110_500,
            )
        )
        time.sleep(0.06)
        reqs_before_end = len(triage_llm.fast_requests)
        ws.send_json({"type": "session_end"})
        for _ in range(20):
            m = ws.receive_json()
            assert m["type"] not in ("cue_delta", "cue_final", "insight_card")
            if m["type"] == "session_ended":
                break
        assert len(triage_llm.fast_requests) == reqs_before_end


def test_r4_b01_discount_word_boundaries_and_r4_b02_offline_mute_unmute_barrier() -> None:
    now_ms = int(time.time() * 1000)

    # 1) R4-B01: "8折半年付" / "八折 半年" / "打八折半价" MUST NOT misparse 8折 as 8.5折 or swallow 半价!
    p_85 = SellerProfile(pricing_boundaries=["最低可给八五折"])
    assert validate_cue_commercial_safety(["可以打8折半年付清"], p_85, now_ms=now_ms).downgraded is True
    assert validate_cue_commercial_safety(["打八折 半年内有效"], p_85, now_ms=now_ms).downgraded is True
    assert validate_cue_commercial_safety(["打八折半个月起签"], p_85, now_ms=now_ms).downgraded is True
    assert validate_cue_commercial_safety(["最低可以给八折半优惠"], p_85, now_ms=now_ms).downgraded is False
    assert validate_cue_commercial_safety(["年付可给八折半成交"], p_85, now_ms=now_ms).downgraded is False
    assert validate_cue_commercial_safety(["可以打八五折半年付清"], p_85, now_ms=now_ms).downgraded is False

    # Even when 8折 IS approved, "打八折半价" / "打八折半买半送" must still flag the separate 5折 commitment!
    p_80 = SellerProfile(pricing_boundaries=["最低可给八折"])
    assert validate_cue_commercial_safety(["可以打八折半年付清"], p_80, now_ms=now_ms).downgraded is False
    assert validate_cue_commercial_safety(["可以打八折半价"], p_80, now_ms=now_ms).downgraded is True
    assert validate_cue_commercial_safety(["可以打八折半买半送"], p_80, now_ms=now_ms).downgraded is True

    # 2) R4-B02 + NB2 + NB3: Explicit true->true ambient_mode barrier suppresses pre-barrier speech!
    req_idx = 0

    class DelayedCommercialAsrTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            nonlocal req_idx
            await request.aread()
            req_idx += 1
            cur = req_idx
            if cur == 1:
                await asyncio.sleep(0.12)
                return httpx.Response(200, json={"text": "最低多少钱能做？"})
            return httpx.Response(200, json={"text": "太贵了能便宜点吗？"})

    asr = OpenAITranscriptionsAsrProvider(
        http_url="http://127.0.0.1:3425/v1",
        api_key="test-key",
        model="mock-http-asr",
        chunk_ms=2000,
        idle_flush_ms=60,
        transport=DelayedCommercialAsrTransport(),
    )
    llm = AmbientFakeLlmProvider()
    app = create_app(asr_provider=asr, llm_provider=llm, ambient_settle_ms=30)
    client = TestClient(app)
    pcm_2s = b"\x00\x00" * 32000

    with client.websocket_connect("/ws/sessions/sess_r4_b02") as ws:
        ws.send_json({"type": "session_start", "protocol_version": 3, "stream_epoch": 1, "context_version": 1})
        assert ws.receive_json()["type"] == "session_ack"

        # Send pre-mute speech (gen 0), then replay true->true ambient_mode generation barrier before ASR finishes!
        ws.send_bytes(encode_v3_audio_frame(1, 1, pcm_2s, track="mic", capture_wall_ms=1797150002000))
        time.sleep(0.02)
        ws.send_json({"type": "ambient_mode", "enabled": True})

        acked = 0
        while acked < 1:
            msg = ws.receive_json()
            assert msg["type"] not in ("cue_delta", "cue_final")
            if msg["type"] == "audio_ack":
                acked = max(acked, msg["acked_seq"])
        time.sleep(0.08)
        assert len(llm.fast_requests) == 0

        # NB2: Equal topic_epoch=1 with reset_topic=True must NOT overshoot Gateway topic_epoch to 2!
        ws.send_json({"type": "context_update", "context_version": 2, "reset_topic": True, "topic_epoch": 1})
        # Subsequent post-barrier speech (seq=2) must stay in topic_epoch=1 AND trigger FAST_RESCUE!
        ws.send_bytes(encode_v3_audio_frame(1, 2, pcm_2s, track="mic", capture_wall_ms=1797150005000))
        got_ep1_utt = False
        got_cue = False
        for _ in range(15):
            msg = ws.receive_json()
            if msg["type"] == "utterance" and msg["utterance"]["text"] == "太贵了能便宜点吗？":
                assert msg["utterance"]["topic_epoch"] == 1
                got_ep1_utt = True
            elif msg["type"] == "cue_final":
                got_cue = True
                break
        assert got_ep1_utt and got_cue
        assert len(llm.fast_requests) == 1


def test_r5_b1_b2_b3_promo_isolation_closed_half_allowlist_duizhe_and_auto_only_cancel() -> None:
    now_ms = int(time.time() * 1000)

    # 1) R5-B1: Promotional terms (买一送一 / 半买半送 / 半卖半送) NEVER cross-authorize 五折/半价 (or vice versa)!
    p_bogo = SellerProfile(pricing_boundaries=["活动期间可买一送一"])
    assert validate_cue_commercial_safety(["活动期间可以买一送一"], p_bogo, now_ms=now_ms).downgraded is False
    assert validate_cue_commercial_safety(["直接给您打五折"], p_bogo, now_ms=now_ms).downgraded is True
    assert validate_cue_commercial_safety(["这单半价"], p_bogo, now_ms=now_ms).downgraded is True
    assert validate_cue_commercial_safety(["可以半买半送"], p_bogo, now_ms=now_ms).downgraded is True

    p_half = SellerProfile(pricing_boundaries=["特批最低五折"])
    assert validate_cue_commercial_safety(["这单可以半价"], p_half, now_ms=now_ms).downgraded is False
    assert validate_cue_commercial_safety(["这单可以打对折"], p_half, now_ms=now_ms).downgraded is False
    assert validate_cue_commercial_safety(["首年费用可以折半"], p_half, now_ms=now_ms).downgraded is False
    assert validate_cue_commercial_safety(["可以买一送一"], p_half, now_ms=now_ms).downgraded is True
    assert validate_cue_commercial_safety(["可以半买半送"], p_half, now_ms=now_ms).downgraded is True

    # 2) R5-B2: Closed allowlist on X折半 blocks open-ended measure words/nouns ("半箱/半斤/半份/半包/半台/半次/半批/半块/半点/半折")
    p_85 = SellerProfile(pricing_boundaries=["年框客户最低可给八五折"])
    for bad_line in (
        "可以打八折半箱送你",
        "打八折半斤试用",
        "打八折半份起售",
        "打八折半包带走",
        "打八折半台设备",
        "打八折半次服务",
        "打八折半批发货",
        "打八折半块钱",
        "打八折半点不让",
        "打八折半折",
    ):
        assert validate_cue_commercial_safety([bad_line], p_85, now_ms=now_ms).downgraded is True, bad_line
    for good_line in (
        "可以给八折半",
        "可以给八折半优惠",
        "可以八折半成交",
        "按八折半的价格结算",
    ):
        assert validate_cue_commercial_safety([good_line], p_85, now_ms=now_ms).downgraded is False, good_line

    # 3) R5-B3 / RB6-1 / RB6-2: Bare 对折, 打对折+<followup>, and standalone 折半+<verb> detected as 5折 without false-positiving!
    p_90 = SellerProfile(pricing_boundaries=["最低九折"])
    for half_claim in (
        "可以给您打对折",
        "给您对折",
        "打对折让利给您",
        "可以打对折叠加满减",
        "打对折返现给您",
        "首年打对折服务不变",
        "给您打对折中间商不赚差价",
        "这个可以折半",
        "这单可以折半出售",
        "原价折半收费没问题",
        "我们折半卖给您",
        "价格折半后给您",
        "全部折半计费",
    ):
        assert validate_cue_commercial_safety([half_claim], p_90, now_ms=now_ms).downgraded is True, half_claim
    assert validate_cue_commercial_safety(["针对折扣诉求先确认年度规模"], p_90, now_ms=now_ms).downgraded is False
    assert validate_cue_commercial_safety(["面对折扣压力先锚定交付价值"], p_90, now_ms=now_ms).downgraded is False
    assert validate_cue_commercial_safety(["算法上采用折半查找定位边界"], p_90, now_ms=now_ms).downgraded is False
    # RB6-NB5: Pin safe-direction fallback when X折半 precedes an unlisted verb ("打八折半出售" reads as stricter 8折)
    p_80_only = SellerProfile(pricing_boundaries=["最低可给八折"])
    assert validate_cue_commercial_safety(["可以打八折半出售"], p_80_only, now_ms=now_ms).downgraded is False

    # B7-1 + B8-1: Separate strict approval regex vs broad fail-closed detection regex!
    for non_approving_boundary in (
        "新客首年打折半年",
        "新客首年打 折半",
        "限时打折半个月",
        "年付最低九折，打折半年后恢复原价",
        "九五折，折半年付款",
        "本季无对折返现活动",
        "没有五折特批",
        "不参与买一送一",
    ):
        prof = SellerProfile(pricing_boundaries=[non_approving_boundary])
        assert validate_cue_commercial_safety(["可以给您打五折"], prof, now_ms=now_ms).downgraded is True, non_approving_boundary
        assert validate_cue_commercial_safety(["给您打对折"], prof, now_ms=now_ms).downgraded is True, non_approving_boundary
        assert validate_cue_commercial_safety(["可以买一送一"], prof, now_ms=now_ms).downgraded is True, non_approving_boundary
    p_no_approval_needed = SellerProfile(pricing_boundaries=["无需审批可给九折"])
    assert validate_cue_commercial_safety(["标准年付可给九折"], p_no_approval_needed, now_ms=now_ms).downgraded is False
    assert validate_cue_commercial_safety(["曲折半天才谈下来"], p_no_approval_needed, now_ms=now_ms).downgraded is False
    for must_block_cue in (
        "本周折半出售",
        "这波折半优惠",
        "原价两千折半收费",
        "一千折半",
        "可以给您折半年费",
        "全场折半天天有",
        "全场折半日用品",
        "会员折半个月卡",
        "折半期间下单",
        "买二对折",
        "给您对折中间商不赚差价",
    ):
        assert validate_cue_commercial_safety([must_block_cue], p_no_approval_needed, now_ms=now_ms).downgraded is True, must_block_cue

    # 4) R5-NB5: ambient_mode(true) while already enabled cancels in-flight auto cue while preserving manual cue!
    class SlowCueLlm(AmbientFakeLlmProvider):
        async def stream_merged_gate_and_cue(
            self, request: CueGenerationRequest
        ) -> AsyncIterator[LlmCueChunk]:
            await asyncio.sleep(0.18)
            async for chunk in super().stream_merged_gate_and_cue(request):
                yield chunk

    app = create_app(asr_provider=DualTrackScriptedAsrProvider(), llm_provider=SlowCueLlm(), ambient_settle_ms=30)
    client = TestClient(app)
    with client.websocket_connect("/ws/sessions/sess_r5_cancel_auto") as ws:
        ws.send_json({"type": "session_start", "protocol_version": 3, "stream_epoch": 1, "context_version": 1})
        assert ws.receive_json()["type"] == "session_ack"

        ws.send_bytes(encode_v3_audio_frame(1, 1, _utf8_pcm("一般业务背景介绍"), track="mic", capture_wall_ms=10_000))
        for _ in range(4):
            if ws.receive_json()["type"] == "audio_ack":
                break

        # Launch both an in-flight auto_live cue and an in-flight manual_cue simultaneously!
        ws.send_json({"type": "auto_cue", "trace_id": "tr_auto_inflight", "context_version": 1, "mode": "auto_live"})
        ws.send_json({"type": "manual_cue", "trace_id": "tr_manual_inflight", "context_version": 1})
        time.sleep(0.03)
        # Replay true->true ambient_mode barrier: MUST cancel tr_auto_inflight while letting tr_manual_inflight finish!
        ws.send_json({"type": "ambient_mode", "enabled": True})

        auto_cancelled = False
        manual_completed = False
        for _ in range(15):
            m = ws.receive_json()
            if m["type"] == "cue_cancelled" and m["trace_id"] == "tr_auto_inflight":
                auto_cancelled = True
            elif m["type"] == "cue_final" and m["cue"]["trace_id"] == "tr_manual_inflight":
                manual_completed = True
            if auto_cancelled and manual_completed:
                break
        assert auto_cancelled is True
        assert manual_completed is True
