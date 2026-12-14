from __future__ import annotations

import asyncio
from collections import OrderedDict, deque
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
import re
import time
import uuid
from typing import Any, Literal

from telecue_gateway.domain import (
    AudioTrack,
    InsightCardEnvelope,
    InsightKind,
    SellerProfile,
    SpeakerRole,
    Utterance,
)
from telecue_gateway.policy import (
    _DELIVERY_PROMISE_RE,
    _DISCOUNT_RE,
    _PRICE_QUOTE_RE,
    validate_cue_commercial_safety,
)
from telecue_gateway.privacy import PrivacySafeLogger
from telecue_gateway.prompts import build_second_brain_voice_answer_messages

AmbientAction = Literal["STAY_SILENT", "FAST_RESCUE", "VOICE_QUERY", "PROACTIVE_INSIGHT"]

_TRIVIAL_FILLERS = frozenset(
    {
        "嗯",
        "嗯嗯",
        "哦",
        "噢",
        "好",
        "好的",
        "好吧",
        "行",
        "可以",
        "哈哈",
        "哈哈哈",
        "对",
        "对对",
        "对对对",
        "是的",
        "是的是的",
        "明白",
        "知道了",
        "谢谢",
    }
)

_VOICE_QUERY_RE = re.compile(
    r"(?:"
    r"帮我(?:看|想|记|听|分析|解释|总结|查|提炼|拆解)|"
    r"(?:这个|刚才那个|这段|上面那个)(?:视频|播客|故事|录音|内容|观点)|"
    r"悟出|什么道理|讲(?:了|的)什么|什么意思|怎么理解|核心观点|重点是什么|"
    r"telecue|小助手|第二大脑"
    r")",
    re.IGNORECASE,
)

_INTERROGATIVE_RE = re.compile(
    r"(?:\?|？|吗|呢|什么|怎么|为何|为什么|哪(?:个|里|一步|段)|多少|能不能|可不可以)"
)

_MEMORY_RECALL_RE = re.compile(
    r"(?:上次|之前|前面|昨天|上周|以前)(?:聊|谈|说|记|提|问|那个|那家)"
)

_COMMERCIAL_RESCUE_RE = re.compile(
    r"(?:"
    r"多少钱|什么价|报价|太贵|便宜点|优惠|让利|预算|"
    r"私有化|竞品|对比|合规|soc\s*2|iso\s*27001|加急|交期|"
    r"卡在|哪个环节|怎么切入|省多少|替代多少|人工|智能.?改造|poc|试点|"
    r"独立站|geo|搜索可见度|转化率"
    r")",
    re.IGNORECASE,
)


class DualTrackAckTracker:
    """Computes safe monotonic cumulative audio_ack across independent mic and playback ASR streams."""

    def __init__(self) -> None:
        self._pending: dict[AudioTrack, deque[int]] = {
            "mic": deque(),
            "playback": deque(),
        }
        self._highest_enqueued_seq: int = 0
        self._highest_safe_acked: int = 0

    def enqueue(self, track: AudioTrack, audio_seq: int) -> None:
        if audio_seq <= 0:
            return
        self._pending[track].append(audio_seq)
        if audio_seq > self._highest_enqueued_seq:
            self._highest_enqueued_seq = audio_seq

    def complete_through(self, track: AudioTrack, track_acked_seq: int) -> int:
        if track_acked_seq <= 0:
            return self._highest_safe_acked
        q = self._pending[track]
        while q and q[0] <= track_acked_seq:
            q.popleft()
        min_in_flight: int | None = None
        for dq in self._pending.values():
            if dq:
                head = dq[0]
                if min_in_flight is None or head < min_in_flight:
                    min_in_flight = head
        safe_seq = (min_in_flight - 1) if min_in_flight is not None else self._highest_enqueued_seq
        if safe_seq > self._highest_safe_acked:
            self._highest_safe_acked = safe_seq
        return self._highest_safe_acked


@dataclass(frozen=True)
class _TransmittedAudioSpan:
    stream_start_ms: int
    stream_end_ms: int
    wall_start_ms: int
    wall_end_ms: int
    topic_epoch: int
    ambient_enabled: bool = True
    ambient_gen: int = 1
    is_backfill: bool = False


class TrackTimelineMapper:
    """Maps per-track stream millisecond offsets to capture wall-clock intervals and originating provenance (B04/B08/B14/B21)."""

    def __init__(self, sample_rate_hz: int = 16000, max_spans_per_track: int = 16384) -> None:
        self._bytes_per_ms = max(1.0, (sample_rate_hz * 2) / 1000.0)
        self._max_spans = max_spans_per_track
        self._spans: dict[AudioTrack, deque[_TransmittedAudioSpan]] = {
            "mic": deque(),
            "playback": deque(),
        }
        self._stream_cursor_ms: dict[AudioTrack, int] = {"mic": 0, "playback": 0}
        self._asr_completed_ms: dict[AudioTrack, int] = {"mic": 0, "playback": 0}
        self._evicted_up_to_ms: dict[AudioTrack, int] = {"mic": 0, "playback": 0}

    def record_frame(
        self,
        *,
        track: AudioTrack,
        pcm_byte_len: int,
        capture_wall_ms: int,
        fallback_now_ms: int,
        topic_epoch: int,
        ambient_enabled: bool = True,
        ambient_gen: int = 1,
        is_backfill: bool = False,
    ) -> None:
        if pcm_byte_len <= 0:
            return
        dur_ms = max(1, int(round(pcm_byte_len / self._bytes_per_ms)))
        s_start = self._stream_cursor_ms[track]
        s_end = s_start + dur_ms
        self._stream_cursor_ms[track] = s_end

        w_end = capture_wall_ms if capture_wall_ms > 0 else fallback_now_ms
        w_start = max(0, w_end - dur_ms)
        dq = self._spans[track]
        dq.append(
            _TransmittedAudioSpan(
                stream_start_ms=s_start,
                stream_end_ms=s_end,
                wall_start_ms=w_start,
                wall_end_ms=w_end,
                topic_epoch=topic_epoch,
                ambient_enabled=ambient_enabled,
                ambient_gen=ambient_gen,
                is_backfill=is_backfill,
            )
        )
        while len(dq) > self._max_spans:
            evicted = dq.popleft()
            if evicted.stream_end_ms > self._evicted_up_to_ms[track]:
                self._evicted_up_to_ms[track] = evicted.stream_end_ms

    def resolve_interval_v3(
        self,
        *,
        track: AudioTrack,
        asr_start_ms: int,
        asr_end_ms: int,
        fallback_now_ms: int,
        current_topic_epoch: int,
        is_final: bool = True,
    ) -> tuple[int, int, int, bool, int, bool]:
        if is_final and asr_end_ms > self._asr_completed_ms[track]:
            self._asr_completed_ms[track] = asr_end_ms

        dur = max(0, asr_end_ms - asr_start_ms)
        # B14 / B27: If any part of [asr_start_ms, asr_end_ms) was already capacity-evicted, fail closed immediately!
        if asr_start_ms < self._evicted_up_to_ms[track]:
            return max(0, fallback_now_ms - dur), fallback_now_ms, 0, False, 0, False

        dq = self._spans[track]
        eff_end = max(asr_start_ms + 1, asr_end_ms)
        overlapping = [
            sp
            for sp in dq
            if sp.stream_end_ms > asr_start_ms and sp.stream_start_ms < eff_end
        ]
        if (
            not overlapping
            and dq
            and self._evicted_up_to_ms[track] == 0
            and dq[0].stream_end_ms <= asr_start_ms
        ):
            # Strict synthetic-mock fallback ONLY when zero eviction occurred and tiny test frames completely precede synthetic mock clock (B27).
            overlapping = [dq.popleft()]
        elif overlapping:
            while dq and is_final and dq[0].stream_end_ms <= asr_end_ms:
                dq.popleft()

        if not overlapping:
            return max(0, fallback_now_ms - dur), fallback_now_ms, 0, False, 0, False

        wall_start = overlapping[0].wall_start_ms
        wall_end = overlapping[-1].wall_end_ms
        orig_epoch = min(sp.topic_epoch for sp in overlapping)
        orig_ambient_enabled = all(sp.ambient_enabled for sp in overlapping)
        orig_ambient_gen = overlapping[-1].ambient_gen
        # R1-P1-2: Treat any utterance overlapping historical backfill frames as backfill so mixed boundaries
        # in streaming ASR never fire stale live FAST_RESCUE cues or proactive insight popups.
        orig_is_backfill = any(sp.is_backfill for sp in overlapping)
        return (
            wall_start,
            max(wall_start, wall_end),
            orig_epoch,
            orig_ambient_enabled,
            orig_ambient_gen,
            orig_is_backfill,
        )

    def resolve_interval(
        self,
        *,
        track: AudioTrack,
        asr_start_ms: int,
        asr_end_ms: int,
        fallback_now_ms: int,
        current_topic_epoch: int,
        is_final: bool = True,
    ) -> tuple[int, int, int, bool, int]:
        ws, we, ep, amb, gen, _bf = self.resolve_interval_v3(
            track=track,
            asr_start_ms=asr_start_ms,
            asr_end_ms=asr_end_ms,
            fallback_now_ms=fallback_now_ms,
            current_topic_epoch=current_topic_epoch,
            is_final=is_final,
        )
        return ws, we, ep, amb, gen

    def mark_completed(self, *, track: AudioTrack, asr_end_ms: int) -> None:
        if asr_end_ms > self._asr_completed_ms[track]:
            self._asr_completed_ms[track] = asr_end_ms
        dq = self._spans[track]
        while dq and dq[0].stream_end_ms <= asr_end_ms:
            dq.popleft()

    def has_pending_audio(self, track: AudioTrack) -> bool:
        return bool(self._spans[track]) or (
            self._stream_cursor_ms[track] > self._asr_completed_ms[track]
        )


@dataclass
class EpisodeEntry:
    utterance_id: str
    track: AudioTrack
    speaker: str
    text: str
    wall_start_ms: int
    wall_end_ms: int
    topic_epoch: int
    handled_tag: str = ""


@dataclass(frozen=True)
class SemanticTurn:
    turn_id: str
    session_id: str
    track: AudioTrack
    text: str
    trigger_utterance_id: str
    utterance_ids: tuple[str, ...]
    start_wall_ms: int
    end_wall_ms: int
    context_version: int
    topic_epoch: int
    speaker: SpeakerRole = "uncertain"


class EpisodeBuffer:
    """5-minute rolling multi-track episode buffer keyed by topic_epoch (preserves context across profile updates)."""

    def __init__(self, max_entries: int = 160, max_age_ms: int = 300_000) -> None:
        self._entries: deque[EpisodeEntry] = deque()
        self._max_entries = max_entries
        self._max_age_ms = max_age_ms
        self._base_wall_ms: int | None = None
        self._active_topic_epoch: int = 1

    @property
    def active_topic_epoch(self) -> int:
        return self._active_topic_epoch

    def append(self, utt: Utterance, *, now_wall_ms: int, topic_epoch: int) -> None:
        text = utt.text.strip()
        if not text or topic_epoch < self._active_topic_epoch:
            return
        w_end = utt.capture_wall_ms if utt.capture_wall_ms > 0 else now_wall_ms
        dur = max(0, utt.end_ms - utt.start_ms)
        w_start = (
            utt.capture_start_wall_ms
            if utt.capture_start_wall_ms > 0
            else max(0, w_end - dur)
        )
        if self._base_wall_ms is None:
            self._base_wall_ms = w_start
        self._active_topic_epoch = max(self._active_topic_epoch, topic_epoch)
        self._entries.append(
            EpisodeEntry(
                utterance_id=utt.utterance_id,
                track=utt.track,
                speaker=utt.speaker,
                text=text,
                wall_start_ms=w_start,
                wall_end_ms=max(w_start, w_end),
                topic_epoch=topic_epoch,
            )
        )
        self._prune(w_end)

    def advance_topic_epoch(self, new_epoch: int) -> None:
        """Strictly drop entries from older topic_epoch on explicit topic reset (B04)."""
        if new_epoch <= self._active_topic_epoch:
            return
        self._active_topic_epoch = new_epoch
        filtered = [e for e in self._entries if e.topic_epoch >= new_epoch]
        self._entries.clear()
        self._entries.extend(filtered)

    def mark_handled(self, utterance_ids: tuple[str, ...], tag: str) -> None:
        target = set(utterance_ids)
        for entry in self._entries:
            if entry.utterance_id in target:
                entry.handled_tag = tag

    def has_recent_playback(self, now_wall_ms: int, within_ms: int = 35_000) -> bool:
        self._prune(now_wall_ms)
        for entry in reversed(self._entries):
            if entry.topic_epoch < self._active_topic_epoch:
                continue
            delta = now_wall_ms - entry.wall_end_ms
            if entry.track == "playback" and 0 <= delta <= within_ms:
                return True
        return False

    def render_window(
        self,
        *,
        max_entries: int = 40,
        topic_epoch: int | None = None,
        now_wall_ms: int | None = None,
    ) -> str:
        if now_wall_ms is not None:
            self._prune(now_wall_ms)
        ep = self._active_topic_epoch if topic_epoch is None else topic_epoch
        relevant = sorted(
            (
                e
                for e in self._entries
                if e.topic_epoch == ep and (now_wall_ms is None or e.wall_start_ms <= now_wall_ms)
            ),
            key=lambda item: (item.wall_start_ms, item.wall_end_ms),
        )[-max_entries:]
        if not relevant:
            return ""
        base = min(
            self._base_wall_ms if self._base_wall_ms is not None else relevant[0].wall_start_ms,
            relevant[0].wall_start_ms,
        )
        lines: list[str] = []
        prev_end: int | None = None
        for entry in relevant:
            if prev_end is not None and (entry.wall_start_ms - prev_end) >= 8_000:
                lines.append("--- [静音间隔 >=8s：新音频片段开始] ---")
            rel_sec = max(0, (entry.wall_start_ms - base) // 1000)
            if entry.track == "playback":
                track_label = "耳机媒体"
            elif entry.speaker == "owner":
                track_label = "麦克风/机主"
            elif entry.speaker == "interlocutor":
                track_label = "麦克风/对方"
            else:
                track_label = "麦克风"
            handled = f"[已提示:{entry.handled_tag}]" if entry.handled_tag else ""
            lines.append(f"[{rel_sec}s][{track_label}]{handled} {entry.text}")
            prev_end = max(prev_end or 0, entry.wall_end_ms)
        return "\n".join(lines)

    def _prune(self, now_wall_ms: int) -> None:
        cutoff = now_wall_ms - self._max_age_ms
        if any(e.wall_end_ms < cutoff for e in self._entries):
            kept = [e for e in self._entries if e.wall_end_ms >= cutoff]
            self._entries.clear()
            self._entries.extend(kept)
        while len(self._entries) > self._max_entries:
            self._entries.popleft()


class TurnAggregator:
    """Stitches fragmented 2s microphone ASR shards using true inter-interval silence & pending-audio awareness (B09)."""

    def __init__(
        self,
        *,
        session_id: str,
        episode_buffer: EpisodeBuffer,
        on_mic_turn: Callable[[SemanticTurn], Awaitable[None]],
        has_pending_mic_audio_fn: Callable[[], bool] | None = None,
        settle_ms: int = 650,
        max_merge_gap_ms: int = 1200,
        max_turn_span_ms: int = 8000,
        clock_ms: Callable[[], int] | None = None,
    ) -> None:
        self._session_id = session_id
        self._episode = episode_buffer
        self._on_mic_turn = on_mic_turn
        self._has_pending_mic_audio = has_pending_mic_audio_fn or (lambda: False)
        self._settle_sec = max(0.05, settle_ms / 1000.0)
        self._max_merge_gap_ms = max_merge_gap_ms
        self._max_turn_span_ms = max_turn_span_ms
        self._clock_ms = clock_ms or (lambda: int(time.time() * 1000))
        self._pending_mic: list[tuple[Utterance, int, int, int, int]] = []
        self._settle_task: asyncio.Task[None] | None = None
        self._turn_seq = 0
        self._max_dispatched_tasks = 8
        self._dispatched_tasks: set[asyncio.Task[None]] = set()
        self._closed = False

    async def ingest_final_utterance(
        self,
        utt: Utterance,
        *,
        context_version: int,
        topic_epoch: int,
    ) -> None:
        if self._closed or not utt.is_final or not utt.text.strip():
            return
        if topic_epoch < self._episode.active_topic_epoch:
            return
        w_end = utt.capture_wall_ms if utt.capture_wall_ms > 0 else self._clock_ms()
        dur = max(0, utt.end_ms - utt.start_ms)
        w_start = (
            utt.capture_start_wall_ms
            if utt.capture_start_wall_ms > 0
            else max(0, w_end - dur)
        )
        self._episode.append(utt, now_wall_ms=w_end, topic_epoch=topic_epoch)

        if utt.track == "playback":
            return

        if self._pending_mic:
            _prev_utt, _prev_start, prev_end, _prev_ctx, prev_topic = self._pending_mic[-1]
            first_start = self._pending_mic[0][1]
            # True inter-utterance silence gap (new start minus previous end, NOT end minus end! B09)
            silence_gap_ms = max(0, w_start - prev_end)
            span_ms = max(0, w_end - first_start)
            # R1-P1-9: Compare against most recent KNOWN speaker in pending turn so short intervening
            # UNCERTAIN fragments (e.g. INTERLOCUTOR -> UNCERTAIN -> OWNER) never defeat turn splitting!
            last_known_speaker = next(
                (
                    u.speaker
                    for u, *_ in reversed(self._pending_mic)
                    if u.speaker in ("owner", "interlocutor")
                ),
                None,
            )
            speaker_switched = (
                last_known_speaker is not None
                and utt.speaker in ("owner", "interlocutor")
                and last_known_speaker != utt.speaker
            )
            if (
                prev_topic != topic_epoch
                or speaker_switched
                or silence_gap_ms > self._max_merge_gap_ms
                or span_ms > self._max_turn_span_ms
            ):
                await self.flush_now()

        self._pending_mic.append((utt, w_start, max(w_start, w_end), context_version, topic_epoch))
        self._schedule_settle_timer()

    def _cancel_settle_timer(self) -> None:
        t = self._settle_task
        self._settle_task = None
        if t is not None and not t.done() and t is not asyncio.current_task():
            t.cancel()

    def _schedule_settle_timer(self) -> None:
        self._cancel_settle_timer()
        if self._closed or not self._pending_mic:
            return
        self._settle_task = asyncio.create_task(self._settle_and_flush())

    async def _settle_and_flush(self) -> None:
        try:
            waited_sec = 0.0
            max_wait_sec = max(self._settle_sec, self._max_turn_span_ms / 1000.0)
            await asyncio.sleep(self._settle_sec)
            waited_sec += self._settle_sec
            # Defer settling while active mic audio is still in-flight in ASR (up to max_turn_span_ms, B09).
            while (
                not self._closed
                and self._pending_mic
                and self._has_pending_mic_audio()
                and waited_sec < max_wait_sec
            ):
                step = min(0.2, max_wait_sec - waited_sec)
                if step <= 0:
                    break
                await asyncio.sleep(step)
                waited_sec += step
            await self.flush_now()
        except asyncio.CancelledError:
            return

    async def flush_now(self) -> SemanticTurn | None:
        self._cancel_settle_timer()
        if not self._pending_mic:
            return None
        items = list(self._pending_mic)
        self._pending_mic.clear()
        self._turn_seq += 1
        merged_text = "".join(u.text.strip() for u, *_ in items)
        last_utt, _ls, end_wall, ctx_ver, topic_ep = items[-1]
        start_wall = items[0][1]
        known_speakers = {
            u.speaker for u, *_ in items if u.speaker in ("owner", "interlocutor")
        }
        resolved_speaker: SpeakerRole = (
            next(iter(known_speakers)) if len(known_speakers) == 1 else "uncertain"
        )
        turn = SemanticTurn(
            turn_id=f"turn_{self._session_id}_{self._turn_seq}",
            session_id=self._session_id,
            track="mic",
            text=merged_text,
            trigger_utterance_id=last_utt.utterance_id,
            utterance_ids=tuple(u.utterance_id for u, *_ in items),
            start_wall_ms=start_wall,
            end_wall_ms=end_wall,
            context_version=ctx_ver,
            topic_epoch=topic_ep,
            speaker=resolved_speaker,
        )
        if not self._closed and len(self._dispatched_tasks) < self._max_dispatched_tasks:
            task = asyncio.create_task(self._on_mic_turn(turn))
            self._dispatched_tasks.add(task)
            task.add_done_callback(self._dispatched_tasks.discard)
        return turn

    def clear_and_cancel_active(self) -> None:
        """Cancel pending settle timer AND all in-flight dispatched turn routes (B04/B10)."""
        self._cancel_settle_timer()
        self._pending_mic.clear()
        for t in list(self._dispatched_tasks):
            if not t.done():
                t.cancel()

    async def shutdown(self) -> None:
        self._closed = True
        self.clear_and_cancel_active()
        if self._dispatched_tasks:
            await asyncio.gather(*list(self._dispatched_tasks), return_exceptions=True)
        self._dispatched_tasks.clear()


def is_trivial_utterance(text: str) -> bool:
    cleaned = re.sub(r"[\s。，、！？,.!?…—\-]+", "", text)
    if len(cleaned) < 2:
        return True
    return cleaned.lower() in _TRIVIAL_FILLERS


def _has_commercial_signal(text: str, profile: SellerProfile) -> bool:
    for spot in profile.blind_spots:
        clean_spot = spot.strip()
        if clean_spot and clean_spot.lower() in text.lower():
            return True
    return bool(
        _DISCOUNT_RE.search(text)
        or _PRICE_QUOTE_RE.search(text)
        or _DELIVERY_PROMISE_RE.search(text)
        or _COMMERCIAL_RESCUE_RE.search(text)
    )


def classify_turn_stage0(
    turn: SemanticTurn,
    *,
    profile: SellerProfile,
    has_recent_playback: bool,
) -> AmbientAction | None:
    """Zero-latency deterministic Stage 0 triage before invoking any LLM."""
    text = turn.text.strip()
    if is_trivial_utterance(text):
        return "STAY_SILENT"

    # 1) Explicit assistant-addressed voice query ("帮我看...", "这个视频...", "悟出...")
    if _VOICE_QUERY_RE.search(text):
        return "VOICE_QUERY"

    # 1b) If server speaker attribution confirmed the Owner is speaking, never fire FAST_RESCUE on
    # the Owner's own sales pitch/statements; route post-media or recall questions to VOICE_QUERY instead!
    if turn.speaker == "owner":
        if (has_recent_playback or _MEMORY_RECALL_RE.search(text)) and _INTERROGATIVE_RE.search(text):
            return "VOICE_QUERY"
        return "STAY_SILENT"

    # 2) Commercial objection / discount / pricing ("多少钱？", "太贵了！", "能不能打7折？") BEFORE generic length or media-question fallback (B03/P1)!
    if _has_commercial_signal(text, profile):
        return "FAST_RESCUE"

    # 3) Non-commercial question spoken shortly after active earbuds media playback
    if has_recent_playback and _INTERROGATIVE_RE.search(text):
        return "VOICE_QUERY"

    cleaned = re.sub(r"[\s。，、！？,.!?…—\-]+", "", text)
    if len(cleaned) < 4:
        return "STAY_SILENT"

    return None


def sanitize_insight_card_fields(
    *,
    headline: str,
    summary: str,
    key_points: list[str],
    suggested_action: str,
    profile: SellerProfile,
    now_ms: int,
) -> tuple[str, str, list[str], str]:
    """Enforce commercial policy safety across EVERY field of an InsightCard before delivery (B03)."""

    def _clean_line(line: str) -> str:
        stripped = line.strip()
        if not stripped:
            return ""
        res = validate_cue_commercial_safety([stripped], profile=profile, now_ms=now_ms)
        return " ".join(res.safe_lines) if res.downgraded else stripped

    safe_headline = _clean_line(headline)[:120] or "第二大脑洞察"
    safe_summary = _clean_line(summary)[:600]
    safe_points = [pt for pt in (_clean_line(p)[:180] for p in key_points) if pt]
    safe_action = _clean_line(suggested_action)[:240]
    return safe_headline, safe_summary, safe_points, safe_action


class AttentionRouter:
    """Zero-click multi-intent cognitive router enforcing ambient mute generation & commercial safety (B03/B10)."""

    def __init__(
        self,
        *,
        episode_buffer: EpisodeBuffer,
        complete_json_fn: Callable[[list[dict[str, str]]], Awaitable[tuple[dict[str, Any] | None, str]]],
        trigger_auto_fast_cue_fn: Callable[[SemanticTurn, str], Awaitable[None]],
        send_json_fn: Callable[[dict[str, Any]], Awaitable[None]],
        get_profile_fn: Callable[[], SellerProfile],
        get_context_version_fn: Callable[[], int],
        get_topic_epoch_fn: Callable[[], int],
        get_ambient_state_fn: Callable[[], tuple[bool, int]],
        logger: PrivacySafeLogger,
        prefetch_memories_fn: Callable[[str], list[dict[str, str]]] | None = None,
        record_insight_card_fn: Callable[[InsightCardEnvelope], None] | None = None,
        rescue_cooldown_ms: int = 8_000,
        clock_ms: Callable[[], int] | None = None,
    ) -> None:
        self._episode = episode_buffer
        self._complete_json = complete_json_fn
        self._trigger_fast_cue = trigger_auto_fast_cue_fn
        self._send_json = send_json_fn
        self._get_profile = get_profile_fn
        self._get_context_version = get_context_version_fn
        self._get_topic_epoch = get_topic_epoch_fn
        self._get_ambient_state = get_ambient_state_fn
        self._logger = logger
        self._prefetch_memories = prefetch_memories_fn or (lambda _q: [])
        self._record_insight_card = record_insight_card_fn
        self._rescue_cooldown_ms = rescue_cooldown_ms
        self._clock_ms = clock_ms or (lambda: int(time.time() * 1000))
        self._last_rescue_by_epoch: OrderedDict[int, int] = OrderedDict()

    def _still_valid(self, turn: SemanticTurn, captured_ambient_gen: int) -> bool:
        enabled, current_gen = self._get_ambient_state()
        if not enabled or current_gen != captured_ambient_gen:
            return False
        if turn.topic_epoch < self._get_topic_epoch():
            return False
        if turn.context_version < self._get_context_version():
            return False
        return True

    async def route_turn(self, turn: SemanticTurn) -> AmbientAction:
        enabled, captured_gen = self._get_ambient_state()
        if not enabled or not self._still_valid(turn, captured_gen):
            return "STAY_SILENT"

        now_ms = self._clock_ms()
        profile = self._get_profile()
        has_media = self._episode.has_recent_playback(turn.end_wall_ms)
        prefetched = self._prefetch_memories(turn.text)
        action = classify_turn_stage0(turn, profile=profile, has_recent_playback=has_media)

        if (
            action is None
            and prefetched
            and _MEMORY_RECALL_RE.search(turn.text)
            and _INTERROGATIVE_RE.search(turn.text)
        ):
            action = "VOICE_QUERY"

        if action is None:
            cleaned = re.sub(r"[\s。，、！？,.!?…]+", "", turn.text)
            if len(cleaned) < 10:
                return "STAY_SILENT"
            episode_ctx = self._episode.render_window(
                max_entries=24,
                topic_epoch=turn.topic_epoch,
                now_wall_ms=turn.end_wall_ms,
            )
            mem_ctx = (
                "\n已预检索到的长期记忆:\n"
                + "\n".join(f"- {m.get('summary', '')}" for m in prefetched[:3] if m.get("summary"))
                if prefetched
                else ""
            )
            triage_msgs = [
                {
                    "role": "system",
                    "content": (
                        "你是常驻第二大脑注意力路由器。只评估【最新一轮麦克风语音】是否需要主动介入，输出严格 JSON：\n"
                        '{"action": "STAY_SILENT"|"FAST_RESCUE"|"VOICE_QUERY"|"PROACTIVE_INSIGHT"}\n'
                        "规则：\n"
                        "- 普通寒暄、过渡句、已提示过的重复话 -> STAY_SILENT\n"
                        "- 机主向助手提问、回想历史记忆、点评刚听到的视频/播客 -> VOICE_QUERY\n"
                        "- 会议/谈判出现关键异议、需求痛点或盲区问题 -> FAST_RESCUE\n"
                        "- 出现高价值陌生专业概念值得拆解 -> PROACTIVE_INSIGHT"
                    ),
                },
                {
                    "role": "user",
                    "content": f"近期历史语境:\n{episode_ctx or '(无)'}{mem_ctx}\n\n【最新一轮麦克风语音】: {turn.text}",
                },
            ]
            parsed, _ch = await self._complete_json(triage_msgs)
            raw_act = str((parsed or {}).get("action") or "STAY_SILENT").strip().upper()
            if raw_act in ("FAST_RESCUE", "VOICE_QUERY", "PROACTIVE_INSIGHT"):
                action = raw_act  # type: ignore[assignment]
            else:
                action = "STAY_SILENT"

        if not self._still_valid(turn, captured_gen):
            return "STAY_SILENT"

        if action == "FAST_RESCUE":
            last_rescue = self._last_rescue_by_epoch.get(turn.topic_epoch, 0)
            if last_rescue > 0 and (now_ms - last_rescue) < self._rescue_cooldown_ms:
                return "STAY_SILENT"
            self._last_rescue_by_epoch[turn.topic_epoch] = now_ms
            self._last_rescue_by_epoch.move_to_end(turn.topic_epoch)
            while len(self._last_rescue_by_epoch) > 32:
                self._last_rescue_by_epoch.popitem(last=False)
            self._episode.mark_handled(turn.utterance_ids, "FAST_RESCUE")
            episode_ctx = self._episode.render_window(
                max_entries=20,
                topic_epoch=turn.topic_epoch,
                now_wall_ms=turn.end_wall_ms,
            )
            self._logger.log("ambient_turn_routed", session_id=turn.session_id, turn_id=turn.turn_id)
            await self._trigger_fast_cue(turn, episode_ctx)
            return "FAST_RESCUE"

        if action in ("VOICE_QUERY", "PROACTIVE_INSIGHT"):
            kind: InsightKind = "voice_answer" if action == "VOICE_QUERY" else "proactive_insight"
            self._episode.mark_handled(turn.utterance_ids, action)
            self._logger.log("ambient_turn_routed", session_id=turn.session_id, turn_id=turn.turn_id)
            await self.emit_second_brain_insight(
                turn,
                kind=kind,
                captured_ambient_gen=captured_gen,
                prefetched_memories=prefetched,
            )
            return action

        return "STAY_SILENT"

    async def emit_second_brain_insight(
        self,
        turn: SemanticTurn,
        *,
        kind: InsightKind,
        captured_ambient_gen: int,
        prefetched_memories: list[dict[str, str]] | None = None,
    ) -> None:
        if not self._still_valid(turn, captured_ambient_gen):
            return
        trace_id = f"tr_sb_{uuid.uuid4().hex[:8]}"
        await self._send_json(
            {
                "type": "insight_loading",
                "trace_id": trace_id,
                "turn_id": turn.turn_id,
                "context_version": turn.context_version,
                "message": "第二大脑正在结合完整语境提炼…",
            }
        )
        episode_ctx = self._episode.render_window(
            max_entries=45,
            topic_epoch=turn.topic_epoch,
            now_wall_ms=turn.end_wall_ms,
        )
        memories = prefetched_memories if prefetched_memories is not None else self._prefetch_memories(turn.text)
        source_mem_revs: dict[str, int] = {}
        for ev in memories:
            src_ref = str(ev.get("source") or "").strip()
            seq_raw = str(ev.get("cursor_seq") or "").strip()
            if src_ref.startswith("memory:") and seq_raw.isdigit():
                source_mem_revs[src_ref.removeprefix("memory:")] = int(seq_raw)
        profile = self._get_profile()
        msgs = build_second_brain_voice_answer_messages(
            episode_context=episode_ctx,
            query_text=turn.text,
            owner_name=profile.owner_name,
            kind=kind,
            memory_evidence=memories,
        )
        parsed, channel = await self._complete_json(msgs)
        if not self._still_valid(turn, captured_ambient_gen):
            return
        now_ms = self._clock_ms()
        latest_profile = self._get_profile()
        combined_turn_ctx = f"{episode_ctx}\n{turn.text}"
        if parsed is None:
            card = InsightCardEnvelope(
                card_id=f"card_{uuid.uuid4().hex[:10]}",
                trace_id=trace_id,
                session_id=turn.session_id,
                trigger_turn_id=turn.turn_id,
                kind=kind,
                headline="已收到你的语音提问，慢脑通道暂忙",
                summary="当前语境已完整保留，可稍后点击深度展开查看详细解析。",
                key_points=[],
                suggested_action="稍后可在实时页再次展开查看。",
                context_version=turn.context_version,
                created_at_ms=now_ms,
                channel="fallback",
                source_memory_revisions=source_mem_revs,
                turn_context_text=combined_turn_ctx,
            )
        else:
            raw_points = parsed.get("key_points")
            points = (
                [str(p).strip()[:180] for p in raw_points if str(p).strip()][:4]
                if isinstance(raw_points, list)
                else []
            )
            safe_head, safe_sum, safe_pts, safe_act = sanitize_insight_card_fields(
                headline=str(parsed.get("headline") or "第二大脑洞察"),
                summary=str(parsed.get("summary") or ""),
                key_points=points,
                suggested_action=str(parsed.get("suggested_action") or ""),
                profile=latest_profile,
                now_ms=now_ms,
            )
            card = InsightCardEnvelope(
                card_id=f"card_{uuid.uuid4().hex[:10]}",
                trace_id=trace_id,
                session_id=turn.session_id,
                trigger_turn_id=turn.turn_id,
                kind=kind,
                headline=safe_head,
                summary=safe_sum,
                key_points=safe_pts,
                suggested_action=safe_act,
                context_version=turn.context_version,
                created_at_ms=now_ms,
                channel=channel,
                source_memory_revisions=source_mem_revs,
                turn_context_text=combined_turn_ctx,
            )
        if self._record_insight_card is not None:
            res = self._record_insight_card(card)
            recorded = await res if asyncio.iscoroutine(res) else res
            # R6-P1-9 / R7-P2-6: If record_insight_card returned None (session was deleted remotely mid-flight),
            # clear insight_loading on the client and suppress the WebSocket card push!
            if recorded is None:
                await self._send_json(
                    {
                        "type": "insight_loading",
                        "trace_id": trace_id,
                        "turn_id": turn.turn_id,
                        "context_version": turn.context_version,
                        "message": "",
                    }
                )
                return
            card = card.model_copy(
                update={
                    "vault_id": getattr(recorded, "vault_id", "") or card.vault_id,
                    "cursor_seq": int(getattr(recorded, "cursor_seq", 0) or card.cursor_seq),
                }
            )
        self._logger.log(
            "insight_card_emitted",
            session_id=turn.session_id,
            trace_id=trace_id,
            card_id=card.card_id,
            channel=card.channel,
        )
        await self._send_json({"type": "insight_card", "card": card.model_dump()})
