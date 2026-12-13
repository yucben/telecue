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
    SemanticTurn,
    classify_turn_stage0,
    sanitize_insight_card_fields,
)
from telecue_gateway.app import create_app
from telecue_gateway.domain import CueGenerationRequest, SellerProfile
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

        # Wait for seq=1 deferred audio_ack: must still arrive even though stale utterance is dropped (B04)!
        acked_1 = False
        for _ in range(10):
            msg = ws.receive_json()
            assert msg.get("utterance", {}).get("text") != "旧话题抖音台词不应混入新话题"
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
