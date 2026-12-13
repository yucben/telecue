from __future__ import annotations

import asyncio
from collections import OrderedDict
from collections.abc import Awaitable, Callable
import json
import time
import uuid
from typing import Any, Protocol

from telecue_gateway.ambient import is_trivial_utterance
from telecue_gateway.config import SlowChannelCircuitBreaker
from telecue_gateway.domain import SellerProfile, Utterance
from telecue_gateway.memory_vault import (
    VALID_MEMORY_CATEGORIES,
    MemoryCategory,
    MemoryItem,
    MemoryVault,
)
from telecue_gateway.privacy import PrivacySafeLogger

MEMORY_AGENT_TOOLS: list[dict[str, Any]] = [
    {
        "type": "function",
        "function": {
            "name": "search_memory",
            "description": (
                "Search the Owner's Second Brain SQLite FTS5 store for existing client/project records, "
                "prior technical/business insights, or preferences before creating or updating memories."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "query": {
                        "type": "string",
                        "description": "Keywords, client/industry name, or domain concept to search.",
                    },
                    "category": {
                        "type": "string",
                        "enum": sorted(VALID_MEMORY_CATEGORIES),
                    },
                },
                "required": ["query"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "upsert_memory",
            "description": (
                "Persist a high-value, durable Second Brain memory with mandatory verbatim evidence. "
                "NEVER archive passive entertainment/drama plots, song lyrics, greetings, or filler."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "category": {
                        "type": "string",
                        "enum": [
                            "client_project",
                            "knowledge_insight",
                            "media_insight",
                            "preference_fact",
                            "action_todo",
                        ],
                        "description": (
                            "client_project: client/company pain points, AI workflow transformation opportunities, "
                            "independent site architecture/conversion needs, GEO visibility goals, budget/timeline constraints; "
                            "knowledge_insight: reusable domain knowledge or strategic frameworks from conversation; "
                            "media_insight: takeaways from [耳机媒体] ONLY when Owner spoke on [麦克风] to ask/comment; "
                            "preference_fact: Owner's personal principles, workflow habits, or preferences; "
                            "action_todo: concrete follow-up action items or promised deliverables."
                        ),
                    },
                    "title": {
                        "type": "string",
                        "description": "Concise 8-28 char Chinese title naming the client/project or core concept.",
                    },
                    "summary": {
                        "type": "string",
                        "description": "1-3 dense Chinese sentences capturing durable facts, pain points, or insights.",
                    },
                    "tags": {
                        "type": "array",
                        "items": {"type": "string"},
                        "description": "2-5 short tags (e.g. AI改造, 独立站, GEO, 跨境电商).",
                    },
                    "source_utterance_id": {
                        "type": "string",
                        "description": "Exact utterance_id from the episode transcript (e.g. utt_1).",
                    },
                    "source_quote": {
                        "type": "string",
                        "description": "Exact verbatim substring quoted directly from source_utterance_id.",
                    },
                },
                "required": [
                    "category",
                    "title",
                    "summary",
                    "source_utterance_id",
                    "source_quote",
                ],
            },
        },
    },
]


class ToolCallingCapableProvider(Protocol):
    async def complete_tool_calls(
        self,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]],
        max_tokens: int = 550,
    ) -> dict[str, Any]: ...


class MemoryAgentModel(Protocol):
    async def complete_tool_calls(
        self,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]],
        max_tokens: int = 550,
    ) -> dict[str, Any]: ...


class OpenAIMemoryAgentModel:
    """Routes async Memory Agent tool-calling to slow LLM first with circuit-breaker fallback to fast LLM."""

    def __init__(
        self,
        *,
        slow_provider: ToolCallingCapableProvider | None = None,
        fast_provider: ToolCallingCapableProvider | None = None,
        circuit_breaker: SlowChannelCircuitBreaker | None = None,
        slow_timeout_sec: float = 18.0,
        fast_timeout_sec: float = 10.0,
    ) -> None:
        self._slow = slow_provider
        self._fast = fast_provider
        self._breaker = circuit_breaker or SlowChannelCircuitBreaker()
        self._slow_timeout_sec = slow_timeout_sec
        self._fast_timeout_sec = fast_timeout_sec

    async def complete_tool_calls(
        self,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]],
        max_tokens: int = 550,
    ) -> dict[str, Any]:
        if self._slow is not None and not self._breaker.is_open:
            try:
                res = await asyncio.wait_for(
                    self._slow.complete_tool_calls(messages, tools, max_tokens=max_tokens),
                    timeout=self._slow_timeout_sec,
                )
                self._breaker.record_success()
                return res
            except Exception:
                self._breaker.record_failure()
                if self._fast is None:
                    raise
        if self._fast is not None:
            return await asyncio.wait_for(
                self._fast.complete_tool_calls(messages, tools, max_tokens=max_tokens),
                timeout=self._fast_timeout_sec,
            )
        raise RuntimeError("No tool-calling LLM provider configured for MemoryAgentModel")


def build_memory_archival_messages(
    *,
    session_id: str,
    topic_epoch: int,
    reason: str,
    utterances: list[Utterance],
    profile: SellerProfile,
    prefetched_existing: list[MemoryItem],
) -> list[dict[str, Any]]:
    # R7-P1-7 / R7-P1-8: Never expose untrusted playback memories or other sessions' raw summary bodies
    # in the archival prompt; expose only topic title & category for cross-session topic alignment!
    trusted_existing = [
        m
        for m in prefetched_existing
        if m.source_track == "mic" and m.trust_level != "external_unverified"
    ]
    existing_lines: list[str] = []
    for m in trusted_existing[:5]:
        if m.contributing_session_ids == [session_id]:
            existing_lines.append(f"- [{m.memory_id}] ({m.category}) {m.title}：{m.summary}")
        else:
            existing_lines.append(f"- [{m.memory_id}] ({m.category}) 已存在跨会话同主题记录（切勿搬运旧标题中的价格/预算/旧事实）")
    existing_block = "\n".join(existing_lines) if existing_lines else "(暂无命中历史记忆)"
    transcript_lines: list[str] = []
    for u in utterances:
        track_label = "耳机媒体" if (u.track == "playback" or u.speaker == "media") else f"麦克风/{u.speaker}"
        transcript_lines.append(f"- [{u.utterance_id}] [{track_label}]: {u.text.strip()}")
    transcript_block = "\n".join(transcript_lines)

    system_prompt = (
        f"你是 {profile.owner_name} 的常驻第二大脑后台记忆归档 Agent（业务背景：{profile.product_summary or '企业 AI 改造、独立站搭建、GEO 服务与商业咨询'}）。\n"
        "你的职责是在语义片段结束时，从真实对话中提炼高价值、可跨会话复用的长期记忆，通过工具调用写入记忆库。\n"
        "严格执行以下铁律：\n"
        "1. 值得归档的内容：真实客户/项目的行业背景、业务流痛点、AI 改造切入点、独立站转化/建站诉求、GEO 搜索可见度需求、预算/排期约束（client_project）；"
        "对话中的专业新知与方法论（knowledge_insight）；机主本人主动对 [耳机媒体] 提问或点评得出的认知启发（media_insight）；"
        "机主长期个人偏好与原则（preference_fact）；明确提到的待办跟进线索（action_todo）。\n"
        "2. 严禁归档垃圾信息：纯刷短视频剧情、影视小说台词、歌词、客套寒暄、无实质内容的过渡语，一律不要调用 upsert_memory！\n"
        "3. 强制原文证据校验：每次调用 upsert_memory，source_utterance_id 必须是下方转写列表中真实存在的 ID（如 utt_xxx），"
        "source_quote 必须是该句原文中一字不差的连续原话子串（严禁改写单位大小写或编造引用）！\n"
        "4. 如需先核对历史相似客户或主题，可先调用 search_memory，再调用 upsert_memory。\n"
        "5. title、summary 与 tags 必须完全来源于本片段转写中真实出现的客户/项目名与新增事实，严禁复制或复述历史记忆及耳机媒体中的任何旧事实。\n"
        "6. 严格区分说话人：[麦克风/owner] 为机主本人表述的判断、偏好或承诺，[麦克风/interlocutor] 为客户/对方提出的需求、痛点或异议，切勿把对方单方面诉求误记为机主已答应的承诺。"
    )
    user_prompt = (
        f"Session: {session_id} (topic_epoch={topic_epoch}, trigger={reason})\n"
        f"已预检索的相关历史记忆:\n{existing_block}\n\n"
        f"本片段完整分轨转写:\n{transcript_block}"
    )
    return [
        {"role": "system", "content": system_prompt},
        {"role": "user", "content": user_prompt},
    ]


class MemoryArchivalService:
    """App-scoped async Tool-Calling Memory Archival runtime isolated from the <1.5s fast Cue loop."""

    def __init__(
        self,
        *,
        vault: MemoryVault,
        model: MemoryAgentModel | None = None,
        logger: PrivacySafeLogger | None = None,
        max_concurrency: int = 2,
        max_agent_steps: int = 2,
        job_timeout_sec: float = 35.0,
        clock_ms: Callable[[], int] | None = None,
    ) -> None:
        self._vault = vault
        self._model = model
        self._logger = logger or PrivacySafeLogger()
        self._sem = asyncio.Semaphore(max(1, max_concurrency))
        self._max_steps = max(1, min(4, max_agent_steps))
        self._job_timeout_sec = job_timeout_sec
        self._clock_ms = clock_ms or (lambda: int(time.time() * 1000))
        self._max_pending_jobs = 32
        self._tasks: set[asyncio.Task[list[MemoryItem]]] = set()
        self._closed = False

    @property
    def has_model(self) -> bool:
        return self._model is not None

    def reopen(self) -> None:
        self._closed = False

    def submit_episode(
        self,
        *,
        session_id: str,
        topic_epoch: int,
        reason: str,
        utterances: list[Utterance],
        profile: SellerProfile,
        on_memory_saved: Callable[[MemoryItem], Awaitable[None]] | None = None,
    ) -> asyncio.Task[list[MemoryItem]] | None:
        if self._closed or not utterances:
            return None
        has_substantive_mic = any(
            u.track == "mic" and u.speaker != "media" and not is_trivial_utterance(u.text)
            for u in utterances
        )
        if not has_substantive_mic:
            return None
        if len(self._tasks) >= self._max_pending_jobs:
            # R2-P1-07: Never discard substantive episodes when optional LLM extraction queue is full;
            # durably record the episode into SQLite vault immediately while keeping async LLM tasks bounded.
            if not self._vault.is_session_deleted(session_id):
                active_utts = self._vault.filter_non_revoked_utterances(session_id, utterances)
                if active_utts:
                    episode_id = f"ep_{session_id}_{topic_epoch}_{uuid.uuid4().hex[:8]}"
                    self._vault.record_episode(
                        episode_id=episode_id,
                        session_id=session_id,
                        topic_epoch=topic_epoch,
                        utterances=active_utts,
                        now_ms=self._clock_ms(),
                    )
            self._logger.log(
                "memory_archival_queue_full",
                session_id=session_id,
            )
            return None

        snapshot_utts = list(utterances)
        snapshot_profile = profile.model_copy(deep=True)
        task = asyncio.create_task(
            self._run_episode_job(
                session_id=session_id,
                topic_epoch=topic_epoch,
                reason=reason,
                utterances=snapshot_utts,
                profile=snapshot_profile,
                on_memory_saved=on_memory_saved,
            )
        )
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    async def drain(self) -> None:
        """Await all currently scheduled archival tasks (used in tests and graceful drains)."""
        while self._tasks:
            pending = list(self._tasks)
            await asyncio.gather(*pending, return_exceptions=True)

    async def shutdown(self) -> None:
        self._closed = True
        for task in list(self._tasks):
            if not task.done():
                task.cancel()
        if self._tasks:
            await asyncio.gather(*list(self._tasks), return_exceptions=True)
        self._tasks.clear()

    async def _run_episode_job(
        self,
        *,
        session_id: str,
        topic_epoch: int,
        reason: str,
        utterances: list[Utterance],
        profile: SellerProfile,
        on_memory_saved: Callable[[MemoryItem], Awaitable[None]] | None,
    ) -> list[MemoryItem]:
        async with self._sem:
            now_ms = self._clock_ms()
            if self._vault.is_session_deleted(session_id):
                return []
            active_utterances = await asyncio.to_thread(
                self._vault.filter_non_revoked_utterances,
                session_id,
                utterances,
            )
            if not active_utterances:
                return []
            episode_id = f"ep_{session_id}_{topic_epoch}_{uuid.uuid4().hex[:8]}"
            await asyncio.to_thread(
                self._vault.record_episode,
                episode_id=episode_id,
                session_id=session_id,
                topic_epoch=topic_epoch,
                utterances=active_utterances,
                now_ms=now_ms,
            )
            if self._model is None:
                return []

            saved_items: list[MemoryItem] = []

            try:
                async with asyncio.timeout(self._job_timeout_sec):
                    for _rev_retry in range(2):
                        mic_query = " ".join(
                            u.text.strip() for u in active_utterances if u.track == "mic" and u.speaker != "media"
                        )[-320:]
                        raw_prefetched, _dt = self._vault.search(mic_query, limit=6)
                        prefetched = [
                            m
                            for m in raw_prefetched
                            if m.source_track == "mic" and m.trust_level != "external_unverified"
                        ][:4]
                        seen_hist_revs: dict[str, tuple[str, int]] = {
                            m.memory_id: (m.status, m.cursor_seq) for m in prefetched
                        }
                        messages = build_memory_archival_messages(
                            session_id=session_id,
                            topic_epoch=topic_epoch,
                            reason=reason,
                            utterances=active_utterances,
                            profile=profile,
                            prefetched_existing=prefetched,
                        )
                        utterances_by_id = {u.utterance_id: u for u in active_utterances}
                        revoked_midflight = False

                        for _step in range(self._max_steps):
                            if self._vault.is_session_deleted(session_id):
                                return []
                            assistant_msg = await self._model.complete_tool_calls(
                                messages=messages,
                                tools=MEMORY_AGENT_TOOLS,
                                max_tokens=550,
                            )
                            # R5-P1-3 / R7-P1-8: Re-check revoked_utterances AND historical memory revisions AFTER
                            # model returns so neither revoked utterances nor mid-flight revoked historical items leak!
                            latest_active = await asyncio.to_thread(
                                self._vault.filter_non_revoked_utterances,
                                session_id,
                                active_utterances,
                            )
                            if len(latest_active) != len(active_utterances):
                                active_utterances = latest_active
                                if not active_utterances:
                                    return []
                                revoked_midflight = True
                                break
                            if seen_hist_revs and _rev_retry == 0 and not saved_items:
                                current_revs = await asyncio.to_thread(
                                    self._vault.get_memory_revisions,
                                    list(seen_hist_revs.keys()),
                                )
                                if any(current_revs.get(mid) != rev for mid, rev in seen_hist_revs.items()):
                                    revoked_midflight = True
                                    break
                            raw_tcs = assistant_msg.get("tool_calls")
                            if not isinstance(raw_tcs, list) or not raw_tcs:
                                break
                            messages.append(
                                {
                                    "role": "assistant",
                                    "content": assistant_msg.get("content") or "",
                                    "tool_calls": raw_tcs,
                                }
                            )
                            need_another_turn = False
                            for tc in raw_tcs[:6]:
                                if not isinstance(tc, dict):
                                    continue
                                tc_id = str(tc.get("id") or f"call_{uuid.uuid4().hex[:6]}")
                                fn_obj = tc.get("function") or {}
                                fn_name = str(fn_obj.get("name") or "")
                                raw_args = fn_obj.get("arguments") or "{}"
                                try:
                                    args = (
                                        json.loads(raw_args)
                                        if isinstance(raw_args, str)
                                        else (raw_args if isinstance(raw_args, dict) else {})
                                    )
                                except json.JSONDecodeError:
                                    args = {}
                                if not isinstance(args, dict):
                                    args = {}

                                if fn_name == "search_memory":
                                    q = str(args.get("query") or mic_query)[:200]
                                    raw_cat = str(args.get("category") or "").strip().lower()
                                    cat: MemoryCategory | None = (
                                        raw_cat if raw_cat in VALID_MEMORY_CATEGORIES else None  # type: ignore[assignment]
                                    )
                                    raw_hits, _search_ms = self._vault.search(q, limit=6, category=cat)
                                    # R8-P1-5: NEVER return untrusted playback memories to archival search_memory!
                                    hits = [
                                        h
                                        for h in raw_hits
                                        if h.source_track == "mic" and h.trust_level != "external_unverified"
                                    ][:4]
                                    for h in hits:
                                        seen_hist_revs[h.memory_id] = (h.status, h.cursor_seq)
                                    tool_payload = [
                                        {
                                            "memory_id": h.memory_id,
                                            "category": h.category,
                                            "title": (
                                                h.title
                                                if h.contributing_session_ids == [session_id]
                                                else ""
                                            ),
                                            "summary": (
                                                h.summary
                                                if h.contributing_session_ids == [session_id]
                                                else ""
                                            ),
                                            "tags": h.tags if h.contributing_session_ids == [session_id] else [],
                                        }
                                        for h in hits
                                    ]
                                    messages.append(
                                        {
                                            "role": "tool",
                                            "tool_call_id": tc_id,
                                            "content": json.dumps(tool_payload, ensure_ascii=False),
                                        }
                                    )
                                    need_another_turn = True
                                elif fn_name == "upsert_memory":
                                    raw_tags = args.get("tags")
                                    tag_list = (
                                        [str(t) for t in raw_tags if str(t).strip()]
                                        if isinstance(raw_tags, list)
                                        else []
                                    )
                                    src_uid = str(args.get("source_utterance_id") or "")
                                    src_utt = utterances_by_id.get(src_uid)
                                    effective_now_ms = (
                                        src_utt.capture_wall_ms
                                        if (
                                            src_utt is not None
                                            and src_utt.is_backfill
                                            and src_utt.capture_wall_ms > 0
                                        )
                                        else self._clock_ms()
                                    )
                                    outcome = await asyncio.to_thread(
                                        self._vault.upsert_from_agent,
                                        session_id=session_id,
                                        category=str(args.get("category") or "knowledge_insight"),
                                        title=str(args.get("title") or ""),
                                        summary=str(args.get("summary") or ""),
                                        tags=tag_list,
                                        source_utterance_id=src_uid,
                                        source_quote=str(args.get("source_quote") or ""),
                                        episode_utterances=utterances_by_id,
                                        now_ms=effective_now_ms,
                                    )
                                    if outcome.action in ("inserted", "merged") and outcome.item is not None:
                                        saved_items.append(outcome.item)
                                        self._logger.log(
                                            "memory_agent_upserted",
                                            session_id=session_id,
                                            memory_id=outcome.item.memory_id,
                                            action=outcome.action,
                                            category=outcome.item.category,
                                        )
                                        if on_memory_saved is not None:
                                            try:
                                                await on_memory_saved(outcome.item)
                                            except Exception:
                                                pass
                                    else:
                                        self._logger.log(
                                            "memory_agent_upsert_filtered",
                                            session_id=session_id,
                                            action=outcome.action,
                                        )
                                    messages.append(
                                        {
                                            "role": "tool",
                                            "tool_call_id": tc_id,
                                            "content": json.dumps(
                                                {
                                                    "status": outcome.action,
                                                    "memory_id": outcome.item.memory_id if outcome.item else None,
                                                },
                                                ensure_ascii=False,
                                            ),
                                        }
                                    )
                                else:
                                    messages.append(
                                        {
                                            "role": "tool",
                                            "tool_call_id": tc_id,
                                            "content": '{"error": "unknown_tool"}',
                                        }
                                    )
                            if not need_another_turn:
                                break
                        if not revoked_midflight:
                            break
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._logger.log(
                    "memory_agent_failed",
                    session_id=session_id,
                    error_code=type(exc).__name__,
                )
            return saved_items


class SessionEpisodeCollector:
    """Detects semantic episode boundaries (MIC->PLAYBACK switch, >=10s silence, topic reset, batch, session_end)."""

    def __init__(
        self,
        *,
        session_id: str,
        archival_service: MemoryArchivalService,
        get_profile_fn: Callable[[], SellerProfile],
        on_memory_saved: Callable[[MemoryItem], Awaitable[None]] | None = None,
        silence_archive_ms: int = 10_000,
        max_mic_batch: int = 5,
        max_window_utterances: int = 28,
        clock_ms: Callable[[], int] | None = None,
    ) -> None:
        self._session_id = session_id
        self._service = archival_service
        self._get_profile = get_profile_fn
        self._on_memory_saved = on_memory_saved
        self._silence_archive_ms = max(500, silence_archive_ms)
        self._idle_sec = max(0.2, self._silence_archive_ms / 1000.0)
        self._max_mic_batch = max(2, max_mic_batch)
        self._max_window = max(8, max_window_utterances)
        self._clock_ms = clock_ms or (lambda: int(time.time() * 1000))

        self._window: list[Utterance] = []
        self._active_topic_epoch: int = 1
        self._pending_mic_count: int = 0
        self._last_mic_end_ms: int | None = None
        self._last_track: str | None = None
        self._idle_task: asyncio.Task[None] | None = None
        self._historical_backfill_windows: OrderedDict[int, list[Utterance]] = OrderedDict()
        self._backfill_idle_task: asyncio.Task[None] | None = None
        self._closed = False

    def set_initial_topic_epoch(self, topic_epoch: int) -> None:
        self._active_topic_epoch = max(1, topic_epoch)

    def ingest_final_utterance(
        self,
        utt: Utterance,
        *,
        topic_epoch: int,
        ambient_enabled: bool,
    ) -> None:
        """Record final unmuted utterance and fire async episode archival on semantic boundaries."""
        if self._closed or not ambient_enabled or not utt.is_final or not utt.text.strip():
            return
        if topic_epoch > self._active_topic_epoch:
            self.flush_now(reason="topic_advance")
            self._active_topic_epoch = topic_epoch
        elif topic_epoch < self._active_topic_epoch:
            return

        now_ms = self._clock_ms()
        w_end = utt.capture_wall_ms if utt.capture_wall_ms > 0 else now_ms
        dur = max(0, utt.end_ms - utt.start_ms)
        w_start = utt.capture_start_wall_ms if utt.capture_start_wall_ms > 0 else max(0, w_end - dur)

        # Boundary 1: >=10s silence gap after substantive microphone conversation.
        if (
            self._pending_mic_count > 0
            and self._last_mic_end_ms is not None
            and (w_start - self._last_mic_end_ms) >= self._silence_archive_ms
        ):
            self.flush_now(reason="silence_gap")

        # Boundary 2 (Prototype Law #2): MIC -> PLAYBACK switch immediately seals prior conversation episode!
        if utt.track == "playback" and self._pending_mic_count > 0 and self._last_track == "mic":
            self.flush_now(reason="mic_to_playback_switch")

        replaced = False
        for idx, existing in enumerate(self._window):
            if existing.utterance_id == utt.utterance_id:
                self._window[idx] = utt
                replaced = True
                break
        if not replaced:
            self._window.append(utt)
            if len(self._window) > self._max_window:
                del self._window[: -self._max_window]

        self._last_track = utt.track
        if utt.track == "mic" and utt.speaker != "media":
            self._last_mic_end_ms = max(self._last_mic_end_ms or 0, w_end)
            if not is_trivial_utterance(utt.text):
                if not replaced:
                    self._pending_mic_count += 1
                if self._pending_mic_count >= self._max_mic_batch:
                    self.flush_now(reason="high_value_batch")
                else:
                    self._schedule_idle_timer()

    def on_ambient_muted(self) -> None:
        """Cancel idle archival timer and drop unarchived in-window buffer on explicit mute barrier."""
        self._cancel_idle_timer()
        self._window.clear()
        self._pending_mic_count = 0
        self._last_mic_end_ms = None
        self._last_track = None

    def on_topic_reset(self, new_topic_epoch: int) -> None:
        """Archive outgoing topic's unmuted utterances before resetting window to new_topic_epoch."""
        self.flush_now(reason="topic_reset")
        self._active_topic_epoch = max(self._active_topic_epoch, new_topic_epoch)
        self._window.clear()
        self._pending_mic_count = 0
        self._last_mic_end_ms = None
        self._last_track = None

    def flush_now(self, *, reason: str) -> asyncio.Task[list[MemoryItem]] | None:
        self._cancel_idle_timer()
        if self._pending_mic_count <= 0 or not self._window:
            if reason in ("topic_reset", "session_end", "ws_close"):
                self._window.clear()
                self._last_mic_end_ms = None
                self._last_track = None
            return None
        batch = list(self._window)
        epoch = self._active_topic_epoch
        self._window.clear()
        self._pending_mic_count = 0
        self._last_mic_end_ms = None
        self._last_track = None
        return self._service.submit_episode(
            session_id=self._session_id,
            topic_epoch=epoch,
            reason=reason,
            utterances=batch,
            profile=self._get_profile(),
            on_memory_saved=self._on_memory_saved,
        )

    def ingest_backfill_utterance(
        self,
        utt: Utterance,
        *,
        topic_epoch: int,
        orig_ambient_enabled: bool,
    ) -> None:
        """Archive delayed historical-topic or barrier-crossing backfill utterances under their originating topic_epoch."""
        if self._closed or not orig_ambient_enabled or not utt.is_final or not utt.text.strip():
            return
        ep = max(1, topic_epoch)
        win = self._historical_backfill_windows.get(ep)
        if win is None:
            while len(self._historical_backfill_windows) >= 8:
                oldest_ep, oldest_win = self._historical_backfill_windows.popitem(last=False)
                if oldest_win:
                    self._service.submit_episode(
                        session_id=self._session_id,
                        topic_epoch=oldest_ep,
                        reason="historical_backfill_evict",
                        utterances=list(oldest_win),
                        profile=self._get_profile(),
                        on_memory_saved=self._on_memory_saved,
                    )
            win = []
            self._historical_backfill_windows[ep] = win
        else:
            self._historical_backfill_windows.move_to_end(ep)

        replaced = False
        for idx, existing in enumerate(win):
            if existing.utterance_id == utt.utterance_id:
                win[idx] = utt
                replaced = True
                break
        if not replaced:
            win.append(utt)
            if len(win) > self._max_window:
                del win[: -self._max_window]

        mic_count = sum(
            1 for u in win if u.track == "mic" and u.speaker != "media" and not is_trivial_utterance(u.text)
        )
        if mic_count >= self._max_mic_batch:
            self.flush_historical_backfill(topic_epoch=ep, reason="historical_backfill_batch")
        elif mic_count > 0:
            self._schedule_backfill_idle_timer()

    def flush_historical_backfill(
        self,
        *,
        topic_epoch: int | None = None,
        reason: str = "historical_backfill_flush",
    ) -> asyncio.Task[list[MemoryItem]] | None:
        last_task: asyncio.Task[list[MemoryItem]] | None = None
        if topic_epoch is not None:
            win = self._historical_backfill_windows.pop(topic_epoch, None)
            if win:
                last_task = self._service.submit_episode(
                    session_id=self._session_id,
                    topic_epoch=topic_epoch,
                    reason=reason,
                    utterances=list(win),
                    profile=self._get_profile(),
                    on_memory_saved=self._on_memory_saved,
                )
        else:
            items = list(self._historical_backfill_windows.items())
            self._historical_backfill_windows.clear()
            for ep, win in items:
                if win:
                    last_task = self._service.submit_episode(
                        session_id=self._session_id,
                        topic_epoch=ep,
                        reason=reason,
                        utterances=list(win),
                        profile=self._get_profile(),
                        on_memory_saved=self._on_memory_saved,
                    )
        if not self._historical_backfill_windows:
            self._cancel_backfill_idle_timer()
        return last_task

    def close_and_flush(self, *, reason: str = "session_end") -> asyncio.Task[list[MemoryItem]] | None:
        if self._closed:
            return None
        hist_task = self.flush_historical_backfill(reason=reason)
        task = self.flush_now(reason=reason)
        self._closed = True
        self._cancel_idle_timer()
        self._cancel_backfill_idle_timer()
        self._window.clear()
        self._historical_backfill_windows.clear()
        return task or hist_task

    def _cancel_backfill_idle_timer(self) -> None:
        t = self._backfill_idle_task
        self._backfill_idle_task = None
        if t is not None and not t.done() and t is not asyncio.current_task():
            t.cancel()

    def _schedule_backfill_idle_timer(self) -> None:
        self._cancel_backfill_idle_timer()
        if self._closed or not self._historical_backfill_windows:
            return
        self._backfill_idle_task = asyncio.create_task(self._backfill_idle_wait_and_flush())

    async def _backfill_idle_wait_and_flush(self) -> None:
        try:
            await asyncio.sleep(min(0.4, self._idle_sec))
            if not self._closed and self._historical_backfill_windows:
                self.flush_historical_backfill(reason="historical_backfill_idle")
        except asyncio.CancelledError:
            return

    def _cancel_idle_timer(self) -> None:
        t = self._idle_task
        self._idle_task = None
        if t is not None and not t.done() and t is not asyncio.current_task():
            t.cancel()

    def _schedule_idle_timer(self) -> None:
        self._cancel_idle_timer()
        if self._closed or self._pending_mic_count <= 0:
            return
        self._idle_task = asyncio.create_task(self._idle_wait_and_flush())

    async def _idle_wait_and_flush(self) -> None:
        try:
            await asyncio.sleep(self._idle_sec)
            if not self._closed and self._pending_mic_count > 0:
                self.flush_now(reason="idle_silence_timeout")
        except asyncio.CancelledError:
            return
