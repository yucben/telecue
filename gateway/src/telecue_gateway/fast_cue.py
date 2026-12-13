from __future__ import annotations

import asyncio
import time
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

from telecue_gateway.domain import (
    CueCategory,
    CueEnvelope,
    CueGenerationRequest,
    CueSource,
    LatencyTelemetry,
)
from telecue_gateway.ports import LlmProvider
from telecue_gateway.privacy import PrivacySafeLogger
from telecue_gateway.policy import (
    contains_unverified_commercial_claim,
    validate_cue_commercial_safety,
)
from telecue_gateway.prompts import clamp_cue_lines

SendJsonFn = Callable[[dict[str, Any]], Awaitable[None]]


@dataclass(frozen=True)
class FastCueConfig:
    deadline_ms: int = 3500
    cue_ttl_ms: int = 15000


_SOURCE_PRIORITY: dict[CueSource, int] = {
    "auto_shadow": 1,
    "auto_live": 2,
    "manual": 3,
}


class FastCueCoordinator:
    """Single-flight fast-cue coordinator with hard deadlines, priority guard, and context cancellation."""

    def __init__(
        self,
        llm_provider: LlmProvider,
        logger: PrivacySafeLogger,
        config: FastCueConfig | None = None,
        clock_ms: Callable[[], int] | None = None,
    ) -> None:
        self._llm = llm_provider
        self._logger = logger
        self._config = config or FastCueConfig()
        self._clock_ms = clock_ms or (lambda: int(time.time() * 1000))
        self._current_context_version: int = 0
        self._current_profile_revision: int = 1
        self._active_task: asyncio.Task[None] | None = None
        self._active_trace_id: str | None = None
        self._active_source: CueSource | None = None

    @property
    def current_context_version(self) -> int:
        return self._current_context_version

    @property
    def current_profile_revision(self) -> int:
        return self._current_profile_revision

    def initialize_profile_revision(self, revision: int) -> None:
        """Initialize profile revision on session_start before any cue or research runs (P0-02/P1-08)."""
        if revision > self._current_profile_revision:
            self._current_profile_revision = revision

    async def update_profile_revision(
        self,
        new_revision: int,
        session_id: str,
        send_json: SendJsonFn,
    ) -> None:
        if new_revision <= self._current_profile_revision:
            return
        self._current_profile_revision = new_revision
        await self._cancel_active(
            session_id=session_id,
            reason="profile_revision_superseded",
            send_json=send_json,
        )

    async def update_context_version(
        self,
        new_version: int,
        session_id: str,
        send_json: SendJsonFn,
    ) -> None:
        if new_version <= self._current_context_version:
            return
        self._current_context_version = new_version
        await self._cancel_active(
            session_id=session_id,
            reason="context_version_superseded",
            send_json=send_json,
        )

    async def trigger_cue(
        self,
        request: CueGenerationRequest,
        send_json: SendJsonFn,
    ) -> asyncio.Task[None]:
        incoming_source = request.resolved_source()
        # Strict source priority BEFORE mutating context/profile versions (P1-07):
        # An automatic request MUST NEVER cancel or mutate state for an in-flight manual rescue.
        if (
            self._active_task is not None
            and not self._active_task.done()
            and self._active_source is not None
            and _SOURCE_PRIORITY[incoming_source] < _SOURCE_PRIORITY[self._active_source]
        ):
            await send_json(
                {
                    "type": "cue_cancelled",
                    "trace_id": request.trace_id,
                    "reason": "preempted_by_higher_priority_request",
                    "context_version": self._current_context_version,
                }
            )
            return asyncio.create_task(asyncio.sleep(0))

        if request.seller_profile.profile_revision > self._current_profile_revision:
            self._current_profile_revision = request.seller_profile.profile_revision
        elif request.seller_profile.profile_revision < self._current_profile_revision:
            await send_json(
                {
                    "type": "cue_cancelled",
                    "trace_id": request.trace_id,
                    "reason": "profile_revision_superseded",
                    "context_version": self._current_context_version,
                }
            )
            return asyncio.create_task(asyncio.sleep(0))

        if request.context_version > self._current_context_version:
            self._current_context_version = request.context_version
        elif request.context_version < self._current_context_version:
            await send_json(
                {
                    "type": "cue_cancelled",
                    "trace_id": request.trace_id,
                    "reason": "context_version_superseded",
                    "context_version": self._current_context_version,
                }
            )
            return asyncio.create_task(asyncio.sleep(0))

        await self._cancel_active(
            session_id=request.session_id,
            reason="superseded_by_new_request",
            send_json=send_json,
        )
        self._active_trace_id = request.trace_id
        self._active_source = incoming_source
        task = asyncio.create_task(self._run_fast_cue(request, send_json))
        self._active_task = task
        return task

    async def cancel_for_session_end(
        self,
        session_id: str,
        send_json: SendJsonFn,
    ) -> None:
        await self._cancel_active(
            session_id=session_id,
            reason="session_ended",
            send_json=send_json,
        )

    async def cancel_auto_only(
        self,
        session_id: str,
        send_json: SendJsonFn,
    ) -> None:
        """Cancel in-flight automatic cues when Owner mutes ambient mode, preserving manual rescues (B10)."""
        if (
            self._active_task is not None
            and not self._active_task.done()
            and self._active_source in ("auto_live", "auto_shadow")
        ):
            await self._cancel_active(
                session_id=session_id,
                reason="gated_out",
                send_json=send_json,
            )

    async def shutdown(self) -> None:
        if self._active_task and not self._active_task.done():
            self._active_task.cancel()
            try:
                await self._active_task
            except asyncio.CancelledError:
                pass
        self._active_task = None
        self._active_trace_id = None
        self._active_source = None

    async def _cancel_active(
        self,
        session_id: str,
        reason: str,
        send_json: SendJsonFn,
    ) -> None:
        if self._active_task and not self._active_task.done():
            stale_trace = self._active_trace_id or "unknown"
            self._active_task.cancel()
            try:
                await self._active_task
            except asyncio.CancelledError:
                pass
            self._active_task = None
            self._active_trace_id = None
            self._active_source = None
            now_ms = self._clock_ms()
            telemetry = LatencyTelemetry(
                trace_id=stale_trace,
                session_id=session_id,
                stage="cue_aborted",
                ts_ms=now_ms,
                elapsed_ms=None,
            )
            self._logger.log(
                "cue_cancelled",
                trace_id=stale_trace,
                session_id=session_id,
                reason=reason,
                context_version=self._current_context_version,
            )
            await send_json({"type": "telemetry", **telemetry.model_dump()})
            await send_json(
                {
                    "type": "cue_cancelled",
                    "trace_id": stale_trace,
                    "reason": reason,
                    "context_version": self._current_context_version,
                }
            )

    async def _run_fast_cue(
        self,
        request: CueGenerationRequest,
        send_json: SendJsonFn,
    ) -> None:
        started_perf = time.perf_counter()
        cue_id = f"cue_{uuid.uuid4().hex[:12]}"
        first_token_emitted = False
        accumulated: list[str] = []
        final_override_text: str | None = None
        should_cue: bool | None = None
        topic_key = "general"
        category: CueCategory = "blind_spot_rescue"
        priority = 80 if request.manual_trigger else 50
        source: CueSource = request.resolved_source()

        try:
            async with asyncio.timeout(self._config.deadline_ms / 1000.0):
                async for chunk in self._llm.stream_merged_gate_and_cue(request):
                    if (
                        request.context_version < self._current_context_version
                        or request.seller_profile.profile_revision < self._current_profile_revision
                    ):
                        raise asyncio.CancelledError()

                    if chunk.should_cue is not None:
                        should_cue = chunk.should_cue
                    if chunk.topic_key:
                        topic_key = chunk.topic_key
                    if chunk.category:
                        category = chunk.category
                    if chunk.priority is not None:
                        priority = max(1, min(100, chunk.priority))

                    if should_cue is False and not request.manual_trigger:
                        self._logger.log(
                            "cue_gated_out",
                            trace_id=request.trace_id,
                            session_id=request.session_id,
                            context_version=request.context_version,
                        )
                        await send_json(
                            {
                                "type": "cue_cancelled",
                                "trace_id": request.trace_id,
                                "reason": "gated_out",
                                "context_version": request.context_version,
                            }
                        )
                        return

                    if chunk.done and chunk.topic_key is not None:
                        # Final parsed metadata chunk is authoritative (even if empty!).
                        final_override_text = chunk.delta

                    if chunk.delta:
                        if not first_token_emitted:
                            first_token_emitted = True
                            elapsed_ms = round((time.perf_counter() - started_perf) * 1000.0, 2)
                            telemetry = LatencyTelemetry(
                                trace_id=request.trace_id,
                                session_id=request.session_id,
                                stage="llm_first_token",
                                ts_ms=self._clock_ms(),
                                elapsed_ms=elapsed_ms,
                            )
                            self._logger.log(
                                "llm_first_token",
                                trace_id=request.trace_id,
                                session_id=request.session_id,
                                cue_id=cue_id,
                                elapsed_ms=elapsed_ms,
                                context_version=request.context_version,
                            )
                            await send_json({"type": "telemetry", **telemetry.model_dump()})

                        if not (chunk.done and accumulated and chunk.topic_key is not None):
                            accumulated.append(chunk.delta)
                            # Gate streaming preview: never stream unverified commercial claims before final policy validation (U4).
                            preview_so_far = "".join(accumulated)
                            if not contains_unverified_commercial_claim(
                                preview_so_far,
                                request.seller_profile,
                                now_ms=self._clock_ms(),
                            ):
                                await send_json(
                                    {
                                        "type": "cue_delta",
                                        "trace_id": request.trace_id,
                                        "cue_id": cue_id,
                                        "context_version": request.context_version,
                                        "delta": chunk.delta,
                                    }
                                )

                    if chunk.done:
                        break

                # Finalize & send INSIDE the hard deadline so late or stale-profile cues are never transmitted.
                if (
                    request.context_version < self._current_context_version
                    or request.seller_profile.profile_revision < self._current_profile_revision
                ):
                    return

                elapsed_ms = round((time.perf_counter() - started_perf) * 1000.0, 2)
                if elapsed_ms > self._config.deadline_ms:
                    raise TimeoutError()

                final_text = (
                    final_override_text if final_override_text is not None else "".join(accumulated)
                ).strip()
                if not final_text:
                    self._logger.log(
                        "cue_empty_rejected",
                        trace_id=request.trace_id,
                        session_id=request.session_id,
                        reason="empty_cue",
                        context_version=request.context_version,
                    )
                    await send_json(
                        {
                            "type": "cue_cancelled",
                            "trace_id": request.trace_id,
                            "reason": "empty_cue",
                            "context_version": request.context_version,
                        }
                    )
                    return

                now_ms = self._clock_ms()
                raw_lines = clamp_cue_lines(final_text)
                policy_res = validate_cue_commercial_safety(
                    raw_lines,
                    profile=request.seller_profile,
                    now_ms=now_ms,
                )
                if policy_res.downgraded:
                    self._logger.log(
                        "cue_policy_downgraded",
                        trace_id=request.trace_id,
                        session_id=request.session_id,
                        cue_id=cue_id,
                        reason=policy_res.reason,
                    )
                envelope = CueEnvelope(
                    trace_id=request.trace_id,
                    cue_id=cue_id,
                    trigger_utterance_id=request.trigger_utterance_id,
                    topic_key=topic_key,
                    category=category,
                    priority=priority,
                    context_version=request.context_version,
                    expires_at_ms=now_ms + self._config.cue_ttl_ms,
                    lines=policy_res.safe_lines,
                    source=source,
                    profile_revision=request.seller_profile.profile_revision,
                    policy_downgraded=policy_res.downgraded,
                )
                telemetry = LatencyTelemetry(
                    trace_id=request.trace_id,
                    session_id=request.session_id,
                    stage="llm_complete",
                    ts_ms=now_ms,
                    elapsed_ms=elapsed_ms,
                )
                self._logger.log(
                    "cue_complete",
                    trace_id=request.trace_id,
                    session_id=request.session_id,
                    cue_id=cue_id,
                    elapsed_ms=elapsed_ms,
                    context_version=request.context_version,
                )
                await send_json({"type": "telemetry", **telemetry.model_dump()})
                await send_json({"type": "cue_final", "cue": envelope.model_dump()})
        except TimeoutError:
            elapsed_ms = round((time.perf_counter() - started_perf) * 1000.0, 2)
            telemetry = LatencyTelemetry(
                trace_id=request.trace_id,
                session_id=request.session_id,
                stage="cue_aborted",
                ts_ms=self._clock_ms(),
                elapsed_ms=elapsed_ms,
            )
            self._logger.log(
                "cue_deadline_exceeded",
                trace_id=request.trace_id,
                session_id=request.session_id,
                elapsed_ms=elapsed_ms,
                reason="deadline_exceeded",
                context_version=request.context_version,
            )
            await send_json({"type": "telemetry", **telemetry.model_dump()})
            await send_json(
                {
                    "type": "cue_cancelled",
                    "trace_id": request.trace_id,
                    "reason": "deadline_exceeded",
                    "context_version": request.context_version,
                }
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            elapsed_ms = round((time.perf_counter() - started_perf) * 1000.0, 2)
            telemetry = LatencyTelemetry(
                trace_id=request.trace_id,
                session_id=request.session_id,
                stage="cue_aborted",
                ts_ms=self._clock_ms(),
                elapsed_ms=elapsed_ms,
            )
            self._logger.log(
                "cue_provider_error",
                trace_id=request.trace_id,
                session_id=request.session_id,
                elapsed_ms=elapsed_ms,
                error_code=type(exc).__name__,
                context_version=request.context_version,
            )
            await send_json({"type": "telemetry", **telemetry.model_dump()})
            await send_json(
                {
                    "type": "cue_cancelled",
                    "trace_id": request.trace_id,
                    "reason": "provider_error",
                    "context_version": request.context_version,
                }
            )
