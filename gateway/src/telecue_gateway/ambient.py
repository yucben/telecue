from __future__ import annotations

import asyncio
from collections import deque
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
import json
import re
import time
import uuid
from typing import Any, Literal

from telecue_gateway.domain import (
    AudioTrack,
    InsightCardEnvelope,
    InsightKind,
    SellerProfile,
    Utterance,
)
from telecue_gateway.policy import _DELIVERY_PROMISE_RE, _DISCOUNT_RE, _PRICE_QUOTE_RE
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

_COMMERCIAL_RESCUE_RE = re.compile(
    r"(?:"
    r"多少钱|什么价|报价|太贵|便宜点|优惠|让利|预算|"
    r"私有化|竞品|对比|合规|soc\s*2|iso\s*27001|加急|"
    r"卡在|哪个环节|怎么切入|省多少|替代多少|人工|智能.?改造|poc|试点"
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


@dataclass
class EpisodeEntry:
    utterance_id: str
    track: AudioTrack
    speaker: str
    text: str
    wall_ms: int
    stream_end_ms: int
    context_version: int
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


class EpisodeBuffer:
    """5-minute rolling multi-track episode buffer supporting silence boundaries and topic resets."""

    def __init__(self, max_entries: int = 160, max_age_ms: int = 300_000) -> None:
        self._entries: deque[EpisodeEntry] = deque()
        self._max_entries = max_entries
        self._max_age_ms = max_age_ms
        self._base_wall_ms: int | None = None
        self._active_context_version: int = 0

    def append(self, utt: Utterance, *, now_wall_ms: int, context_version: int) -> None:
        text = utt.text.strip()
        if not text:
            return
        wall = utt.capture_wall_ms if utt.capture_wall_ms > 0 else now_wall_ms
        if self._base_wall_ms is None:
            self._base_wall_ms = wall
        self._active_context_version = max(self._active_context_version, context_version)
        self._entries.append(
            EpisodeEntry(
                utterance_id=utt.utterance_id,
                track=utt.track,
                speaker=utt.speaker,
                text=text,
                wall_ms=wall,
                stream_end_ms=utt.end_ms,
                context_version=context_version,
            )
        )
        self._prune(wall)

    def advance_context_version(self, new_version: int) -> None:
        """Partition episode context on explicit topic change so old topic text stops bleeding (P0-4)."""
        if new_version <= self._active_context_version:
            return
        self._active_context_version = new_version
        filtered = [e for e in self._entries if e.context_version >= new_version]
        self._entries.clear()
        self._entries.extend(filtered)

    def mark_handled(self, utterance_ids: tuple[str, ...], tag: str) -> None:
        target = set(utterance_ids)
        for entry in reversed(self._entries):
            if entry.utterance_id in target:
                entry.handled_tag = tag
                break

    def has_recent_playback(self, now_wall_ms: int, within_ms: int = 35_000) -> bool:
        for entry in reversed(self._entries):
            if entry.context_version < self._active_context_version:
                continue
            if entry.track == "playback" and (now_wall_ms - entry.wall_ms) <= within_ms:
                return True
        return False

    def render_window(self, *, max_entries: int = 40, context_version: int | None = None) -> str:
        ver = self._active_context_version if context_version is None else context_version
        relevant = [e for e in self._entries if e.context_version == ver][-max_entries:]
        if not relevant:
            return ""
        base = self._base_wall_ms if self._base_wall_ms is not None else relevant[0].wall_ms
        lines: list[str] = []
        prev_wall: int | None = None
        for entry in relevant:
            if prev_wall is not None and (entry.wall_ms - prev_wall) >= 8_000:
                lines.append("--- [静音间隔 >=8s：新音频片段开始] ---")
            rel_sec = max(0, (entry.wall_ms - base) // 1000)
            track_label = "耳机媒体" if entry.track == "playback" else "麦克风"
            handled = f"[已提示:{entry.handled_tag}]" if entry.handled_tag else ""
            lines.append(f"[{rel_sec}s][{track_label}]{handled} {entry.text}")
            prev_wall = entry.wall_ms
        return "\n".join(lines)

    def _prune(self, now_wall_ms: int) -> None:
        while len(self._entries) > self._max_entries:
            self._entries.popleft()
        cutoff = now_wall_ms - self._max_age_ms
        while self._entries and self._entries[0].wall_ms < cutoff and len(self._entries) > 8:
            self._entries.popleft()


class TurnAggregator:
    """Stitches fragmented 2s microphone ASR shards into coherent SemanticTurns while keeping playback zero-LLM."""

    def __init__(
        self,
        *,
        session_id: str,
        episode_buffer: EpisodeBuffer,
        on_mic_turn: Callable[[SemanticTurn], Awaitable[None]],
        settle_ms: int = 650,
        max_merge_gap_ms: int = 1200,
        max_turn_span_ms: int = 8000,
        clock_ms: Callable[[], int] | None = None,
    ) -> None:
        self._session_id = session_id
        self._episode = episode_buffer
        self._on_mic_turn = on_mic_turn
        self._settle_sec = max(0.05, settle_ms / 1000.0)
        self._max_merge_gap_ms = max_merge_gap_ms
        self._max_turn_span_ms = max_turn_span_ms
        self._clock_ms = clock_ms or (lambda: int(time.time() * 1000))
        self._pending_mic: list[tuple[Utterance, int, int]] = []
        self._settle_task: asyncio.Task[None] | None = None
        self._turn_seq = 0
        self._dispatched_tasks: set[asyncio.Task[None]] = set()
        self._closed = False

    async def ingest_final_utterance(self, utt: Utterance, *, context_version: int) -> None:
        if self._closed or not utt.is_final or not utt.text.strip():
            return
        now_wall = utt.capture_wall_ms if utt.capture_wall_ms > 0 else self._clock_ms()
        self._episode.append(utt, now_wall_ms=now_wall, context_version=context_version)

        # Passive media playback track never triggers per-chunk LLM calls: buffered in EpisodeBuffer only!
        if utt.track == "playback":
            return

        if self._pending_mic:
            prev_utt, prev_wall, prev_ver = self._pending_mic[-1]
            first_wall = self._pending_mic[0][1]
            gap_ms = max(0, now_wall - prev_wall)
            span_ms = max(0, now_wall - first_wall)
            if prev_ver != context_version or gap_ms > self._max_merge_gap_ms or span_ms > self._max_turn_span_ms:
                await self.flush_now()

        self._pending_mic.append((utt, now_wall, context_version))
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
            await asyncio.sleep(self._settle_sec)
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
        merged_text = "".join(u.text.strip() for u, _, _ in items)
        last_utt, end_wall, ctx_ver = items[-1]
        start_wall = items[0][1]
        turn = SemanticTurn(
            turn_id=f"turn_{self._session_id}_{self._turn_seq}",
            session_id=self._session_id,
            track="mic",
            text=merged_text,
            trigger_utterance_id=last_utt.utterance_id,
            utterance_ids=tuple(u.utterance_id for u, _, _ in items),
            start_wall_ms=start_wall,
            end_wall_ms=end_wall,
            context_version=ctx_ver,
        )
        if not self._closed:
            task = asyncio.create_task(self._on_mic_turn(turn))
            self._dispatched_tasks.add(task)
            task.add_done_callback(self._dispatched_tasks.discard)
        return turn

    def clear_for_topic_advance(self) -> None:
        self._cancel_settle_timer()
        self._pending_mic.clear()

    async def shutdown(self) -> None:
        self._closed = True
        self._cancel_settle_timer()
        self._pending_mic.clear()
        for t in list(self._dispatched_tasks):
            if not t.done():
                t.cancel()
        if self._dispatched_tasks:
            await asyncio.gather(*list(self._dispatched_tasks), return_exceptions=True)
        self._dispatched_tasks.clear()


def is_trivial_utterance(text: str) -> bool:
    cleaned = re.sub(r"[\s。，、！？,.!?…—\-]+", "", text)
    if len(cleaned) < 4:
        return True
    return cleaned.lower() in _TRIVIAL_FILLERS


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

    # 1) Explicit voice query to Second Brain, OR Owner speaking a question while/just after watching media
    if _VOICE_QUERY_RE.search(text):
        return "VOICE_QUERY"
    if has_recent_playback and _INTERROGATIVE_RE.search(text):
        return "VOICE_QUERY"

    # 2) Explicit profile blind spots
    for spot in profile.blind_spots:
        clean_spot = spot.strip()
        if clean_spot and clean_spot.lower() in text.lower():
            return "FAST_RESCUE"

    # 3) High-value commercial objection / pricing / discount ("打7折", "七折") / SLA / AI transformation signals
    if (
        _DISCOUNT_RE.search(text)
        or _PRICE_QUOTE_RE.search(text)
        or _DELIVERY_PROMISE_RE.search(text)
        or _COMMERCIAL_RESCUE_RE.search(text)
    ):
        return "FAST_RESCUE"

    return None


class AttentionRouter:
    """Zero-click multi-intent cognitive router dispatching FAST_RESCUE, VOICE_QUERY, or STAY_SILENT."""

    def __init__(
        self,
        *,
        episode_buffer: EpisodeBuffer,
        complete_json_fn: Callable[[list[dict[str, str]]], Awaitable[tuple[dict[str, Any] | None, str]]],
        trigger_auto_fast_cue_fn: Callable[[SemanticTurn, str], Awaitable[None]],
        send_json_fn: Callable[[dict[str, Any]], Awaitable[None]],
        get_profile_fn: Callable[[], SellerProfile],
        get_context_version_fn: Callable[[], int],
        logger: PrivacySafeLogger,
        rescue_cooldown_ms: int = 8_000,
        clock_ms: Callable[[], int] | None = None,
    ) -> None:
        self._episode = episode_buffer
        self._complete_json = complete_json_fn
        self._trigger_fast_cue = trigger_auto_fast_cue_fn
        self._send_json = send_json_fn
        self._get_profile = get_profile_fn
        self._get_context_version = get_context_version_fn
        self._logger = logger
        self._rescue_cooldown_ms = rescue_cooldown_ms
        self._clock_ms = clock_ms or (lambda: int(time.time() * 1000))
        self._last_rescue_ms: int = 0

    async def route_turn(self, turn: SemanticTurn) -> AmbientAction:
        if turn.context_version < self._get_context_version():
            return "STAY_SILENT"

        now_ms = self._clock_ms()
        profile = self._get_profile()
        has_media = self._episode.has_recent_playback(turn.end_wall_ms)
        action = classify_turn_stage0(turn, profile=profile, has_recent_playback=has_media)

        # Stage 1: For substantive unclassified mic turns (>=10 chars), run lightweight JSON triage
        if action is None:
            cleaned = re.sub(r"[\s。，、！？,.!?…]+", "", turn.text)
            if len(cleaned) < 10:
                return "STAY_SILENT"
            episode_ctx = self._episode.render_window(max_entries=24, context_version=turn.context_version)
            triage_msgs = [
                {
                    "role": "system",
                    "content": (
                        "你是常驻第二大脑注意力路由器。只评估【最新一轮麦克风语音】是否需要主动介入，输出严格 JSON：\n"
                        '{"action": "STAY_SILENT"|"FAST_RESCUE"|"VOICE_QUERY"|"PROACTIVE_INSIGHT"}\n'
                        "规则：\n"
                        "- 普通寒暄、过渡句、已提示过的重复话 -> STAY_SILENT\n"
                        "- 机主向助手提问、点评刚听到的视频/播客 -> VOICE_QUERY\n"
                        "- 会议/谈判出现关键异议、需求痛点或盲区问题 -> FAST_RESCUE\n"
                        "- 出现高价值陌生专业概念值得拆解 -> PROACTIVE_INSIGHT"
                    ),
                },
                {
                    "role": "user",
                    "content": f"近期历史语境:\n{episode_ctx or '(无)'}\n\n【最新一轮麦克风语音】: {turn.text}",
                },
            ]
            parsed, _ch = await self._complete_json(triage_msgs)
            raw_act = str((parsed or {}).get("action") or "STAY_SILENT").strip().upper()
            if raw_act in ("FAST_RESCUE", "VOICE_QUERY", "PROACTIVE_INSIGHT"):
                action = raw_act  # type: ignore[assignment]
            else:
                action = "STAY_SILENT"

        if turn.context_version < self._get_context_version():
            return "STAY_SILENT"

        if action == "FAST_RESCUE":
            if self._last_rescue_ms > 0 and (now_ms - self._last_rescue_ms) < self._rescue_cooldown_ms:
                return "STAY_SILENT"
            self._last_rescue_ms = now_ms
            self._episode.mark_handled(turn.utterance_ids, "FAST_RESCUE")
            episode_ctx = self._episode.render_window(max_entries=20, context_version=turn.context_version)
            self._logger.log("ambient_turn_routed", session_id=turn.session_id, turn_id=turn.turn_id)
            await self._trigger_fast_cue(turn, episode_ctx)
            return "FAST_RESCUE"

        if action in ("VOICE_QUERY", "PROACTIVE_INSIGHT"):
            kind: InsightKind = "voice_answer" if action == "VOICE_QUERY" else "proactive_insight"
            self._episode.mark_handled(turn.utterance_ids, action)
            self._logger.log("ambient_turn_routed", session_id=turn.session_id, turn_id=turn.turn_id)
            await self.emit_second_brain_insight(turn, kind=kind)
            return action

        return "STAY_SILENT"

    async def emit_second_brain_insight(self, turn: SemanticTurn, *, kind: InsightKind) -> None:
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
        episode_ctx = self._episode.render_window(max_entries=45, context_version=turn.context_version)
        profile = self._get_profile()
        msgs = build_second_brain_voice_answer_messages(
            episode_context=episode_ctx,
            query_text=turn.text,
            owner_name=profile.owner_name,
            kind=kind,
        )
        parsed, channel = await self._complete_json(msgs)
        if turn.context_version < self._get_context_version():
            return
        now_ms = self._clock_ms()
        if parsed is None:
            card = InsightCardEnvelope(
                card_id=f"card_{uuid.uuid4().hex[:10]}",
                trace_id=trace_id,
                session_id=turn.session_id,
                trigger_turn_id=turn.turn_id,
                kind=kind,
                headline="已捕获你的问题，慢脑通道暂忙",
                summary=f"针对「{turn.text[:60]}」，已保留刚才的完整语境片段。",
                key_points=[],
                suggested_action="稍后可在洞察流中再次展开查看。",
                context_version=turn.context_version,
                created_at_ms=now_ms,
                channel="fallback",
            )
        else:
            raw_points = parsed.get("key_points")
            points = (
                [str(p).strip()[:180] for p in raw_points if str(p).strip()][:4]
                if isinstance(raw_points, list)
                else []
            )
            card = InsightCardEnvelope(
                card_id=f"card_{uuid.uuid4().hex[:10]}",
                trace_id=trace_id,
                session_id=turn.session_id,
                trigger_turn_id=turn.turn_id,
                kind=kind,
                headline=str(parsed.get("headline") or "第二大脑洞察").strip()[:120],
                summary=str(parsed.get("summary") or "").strip()[:600],
                key_points=points,
                suggested_action=str(parsed.get("suggested_action") or "").strip()[:240],
                context_version=turn.context_version,
                created_at_ms=now_ms,
                channel=channel,
            )
        self._logger.log(
            "insight_card_emitted",
            session_id=turn.session_id,
            trace_id=trace_id,
            card_id=card.card_id,
            channel=card.channel,
        )
        await self._send_json({"type": "insight_card", "card": card.model_dump()})
