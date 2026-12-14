from __future__ import annotations

import asyncio
import base64
import binascii
from collections import OrderedDict
import hmac
import json
import math
import time
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

from fastapi import Body, FastAPI, Header, HTTPException, WebSocket, WebSocketDisconnect
from pydantic import ValidationError

from telecue_gateway.ambient import (
    AttentionRouter,
    DualTrackAckTracker,
    EpisodeBuffer,
    SemanticTurn,
    TrackTimelineMapper,
    TurnAggregator,
    sanitize_insight_card_fields,
)
from telecue_gateway.config import SlowChannelCircuitBreaker
from telecue_gateway.deep_pipeline import (
    AsyncDeepPipeline,
    DeepReasoner,
    EvidenceRetriever,
    SearchTool,
)
from telecue_gateway.domain import (
    AudioTrack,
    CueGenerationRequest,
    DeepAssistRequest,
    DeepAssistResponse,
    KnowledgeNoteRequest,
    KnowledgeNoteResponse,
    LatencyTelemetry,
    SellerProfile,
    Utterance,
)
from telecue_gateway.fast_cue import FastCueConfig, FastCueCoordinator
from telecue_gateway.memory_agent import (
    MemoryAgentModel,
    MemoryArchivalService,
    SessionEpisodeCollector,
)
from telecue_gateway.memory_vault import (
    VALID_MEMORY_CATEGORIES,
    MemoryCategory,
    MemoryItem,
    MemorySyncBatch,
    MemoryVault,
)
from telecue_gateway.policy import validate_cue_commercial_safety
from telecue_gateway.ports import LlmProvider, StreamingAsrProvider
from telecue_gateway.privacy import PrivacySafeLogger
from telecue_gateway.prompts import build_deep_assist_messages, build_knowledge_note_messages
from telecue_gateway.protocol import DecodedAudioFrame, parse_binary_audio_frame
from telecue_gateway.speaker import (
    AcousticLogMelSpeakerExtractor,
    LEGACY_SPECTRAL16_MODEL_ID,
    LOGMEL_PROSODY_MODEL_ID,
    SessionSpeakerDiscriminator,
    SpeakerEmbeddingBackend,
    validate_speaker_profile,
)
from telecue_gateway.review import (
    MarkdownExportRequest,
    SellerReviewRequest,
    SellerReviewResponse,
    SlowSummaryProvider,
    generate_seller_review,
    render_review_markdown,
)


class _BoundedSeqGapTracker:
    """O(1) bounded interval set tracking reported audio gap sequences without per-seq allocations or eviction double-counting."""

    def __init__(self, max_ranges: int = 256) -> None:
        self._max_ranges = max(16, max_ranges)
        self._evicted_watermark: int = 0
        self._ranges: list[list[int]] = []

    def add_range(self, from_seq: int, to_seq: int) -> list[tuple[int, int]]:
        lo = max(from_seq, self._evicted_watermark + 1)
        if to_seq < lo:
            return []

        unreported: list[tuple[int, int]] = []
        cursor = lo
        for r_start, r_end in self._ranges:
            if r_end < cursor:
                continue
            if r_start > to_seq:
                break
            if r_start > cursor:
                unreported.append((cursor, min(to_seq, r_start - 1)))
            cursor = max(cursor, r_end + 1)
            if cursor > to_seq:
                break
        if cursor <= to_seq:
            unreported.append((cursor, to_seq))
        if not unreported:
            return []

        # Insert [lo, to_seq] and coalesce overlapping/adjacent ranges in-place.
        merged: list[list[int]] = []
        inserted = False
        new_lo, new_hi = lo, to_seq
        for r_start, r_end in self._ranges:
            if r_end < new_lo - 1:
                merged.append([r_start, r_end])
            elif r_start > new_hi + 1:
                if not inserted:
                    merged.append([new_lo, new_hi])
                    inserted = True
                merged.append([r_start, r_end])
            else:
                new_lo = min(new_lo, r_start)
                new_hi = max(new_hi, r_end)
        if not inserted:
            merged.append([new_lo, new_hi])

        while len(merged) > self._max_ranges:
            evicted = merged.pop(0)
            self._evicted_watermark = max(self._evicted_watermark, evicted[1])
        self._ranges = merged
        return unreported


def _token_matches(expected: str, provided: str | None) -> bool:
    if not expected:
        return True
    if not provided:
        return False
    return hmac.compare_digest(expected, provided)


def _extract_bearer(authorization: str | None) -> str | None:
    if not authorization:
        return None
    parts = authorization.strip().split(" ", 1)
    if len(parts) == 2 and parts[0].lower() == "bearer":
        return parts[1].strip()
    return None


def _parse_bounded_int(value: Any, *, minimum: int = 0, maximum: int = 2_000_000_000) -> int:
    """Strictly parse a bounded integer, rejecting bool, None, float/inf/nan, and overflow (P1-10)."""
    if isinstance(value, bool) or value is None or isinstance(value, float):
        raise ValueError("Expected finite bounded integer")
    if isinstance(value, str):
        stripped = value.strip()
        if not stripped or not (stripped.isdigit() or (stripped[0] == "-" and stripped[1:].isdigit())):
            raise ValueError("Expected integer string")
        parsed = int(stripped)
    elif isinstance(value, int):
        parsed = value
    else:
        raise ValueError("Expected integer")
    if parsed < minimum or parsed > maximum:
        raise ValueError("Integer out of allowed bounds")
    return parsed


def create_app(
    asr_provider: StreamingAsrProvider,
    llm_provider: LlmProvider,
    fast_cue_config: FastCueConfig | None = None,
    slow_summary_provider: SlowSummaryProvider | None = None,
    slow_circuit_breaker: SlowChannelCircuitBreaker | None = None,
    slow_health_url: str | None = None,
    slow_health_path: str = "/models",
    slow_api_key: str = "",
    gateway_auth_token: str = "",
    logger: PrivacySafeLogger | None = None,
    evidence_retriever: EvidenceRetriever | None = None,
    search_tool: SearchTool | None = None,
    deep_reasoner: DeepReasoner | None = None,
    ambient_settle_ms: int = 650,
    memory_vault: MemoryVault | None = None,
    memory_agent_model: MemoryAgentModel | None = None,
    memory_archival_service: MemoryArchivalService | None = None,
    episode_silence_archive_ms: int = 10_000,
    speaker_backend: SpeakerEmbeddingBackend | None = None,
) -> FastAPI:
    safe_logger = logger or PrivacySafeLogger()
    active_speaker_backend: SpeakerEmbeddingBackend = speaker_backend or AcousticLogMelSpeakerExtractor()
    vault = memory_vault if memory_vault is not None else MemoryVault(":memory:", vault_dir=None)
    archival_service = (
        memory_archival_service
        if memory_archival_service is not None
        else MemoryArchivalService(vault=vault, model=memory_agent_model, logger=safe_logger)
    )

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        archival_service.reopen()
        try:
            yield
        finally:
            await archival_service.shutdown()
            aclose_fn = getattr(llm_provider, "aclose", None)
            if callable(aclose_fn):
                await aclose_fn()
            slow_aclose = getattr(slow_summary_provider, "aclose", None)
            if callable(slow_aclose):
                await slow_aclose()

    app = FastAPI(title="Telecue Gateway", version="0.2.0", lifespan=lifespan)
    app.state.memory_vault = vault
    app.state.memory_archival_service = archival_service
    cue_cfg = fast_cue_config or FastCueConfig()
    breaker = slow_circuit_breaker or SlowChannelCircuitBreaker()
    auth_token = gateway_auth_token.strip()

    @app.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok", "service": "telecue-gateway"}

    @app.post("/api/v1/sessions/{session_id}/review", response_model=SellerReviewResponse)
    async def create_session_review(
        session_id: str,
        payload: SellerReviewRequest,
        authorization: str | None = Header(default=None),
        x_telecue_vault_id: str | None = Header(default=None),
    ) -> SellerReviewResponse:
        if not _token_matches(auth_token, _extract_bearer(authorization)):
            raise HTTPException(status_code=401, detail="Unauthorized")
        expected_vid = (x_telecue_vault_id or "").strip()
        if expected_vid and expected_vid != vault.vault_id:
            raise HTTPException(status_code=409, detail="vault_id_mismatch")
        normalized = payload.model_copy(update={"session_id": session_id})
        return await generate_seller_review(
            normalized,
            slow_provider=slow_summary_provider,
            circuit_breaker=breaker,
            logger=safe_logger,
            slow_health_url=slow_health_url,
            slow_health_path=slow_health_path,
            slow_api_key=slow_api_key,
        )

    @app.post("/api/v1/sessions/{session_id}/export-markdown")
    async def export_session_markdown(
        session_id: str,
        payload: MarkdownExportRequest,
        authorization: str | None = Header(default=None),
    ) -> dict[str, str]:
        if not _token_matches(auth_token, _extract_bearer(authorization)):
            raise HTTPException(status_code=401, detail="Unauthorized")
        review = payload.review.model_copy(update={"session_id": session_id})
        markdown = render_review_markdown(review, session_title=payload.session_title)
        safe_logger.log("seller_review_exported", session_id=session_id)
        return {"session_id": session_id, "markdown": markdown}

    async def _complete_structured_json(messages: list[dict[str, str]]) -> tuple[dict[str, Any] | None, str]:
        raw_text: str | None = None
        channel = "fallback"
        if slow_summary_provider is not None and not breaker.is_open:
            try:
                raw_text = await asyncio.wait_for(
                    slow_summary_provider.synthesize_review_json(messages),
                    timeout=18.0,
                )
                breaker.record_success()
                channel = "slow"
            except Exception:
                breaker.record_failure()
                raw_text = None
        if raw_text is None and hasattr(llm_provider, "complete_json"):
            try:
                raw_text = await asyncio.wait_for(
                    llm_provider.complete_json(messages, max_tokens=700),  # type: ignore[attr-defined]
                    timeout=10.0,
                )
                channel = "fast"
            except Exception:
                raw_text = None
        if not raw_text:
            return None, "fallback"
        cleaned = raw_text.strip()
        if cleaned.startswith("```"):
            lines = [ln for ln in cleaned.splitlines() if not ln.strip().startswith("```")]
            cleaned = "\n".join(lines).strip()
        try:
            parsed = json.loads(cleaned)
            return (parsed if isinstance(parsed, dict) else None), channel
        except json.JSONDecodeError:
            return None, "fallback"

    @app.post("/api/v1/sessions/{session_id}/deep-assist", response_model=DeepAssistResponse)
    async def deep_assist(
        session_id: str,
        payload: DeepAssistRequest,
        authorization: str | None = Header(default=None),
        x_telecue_vault_id: str | None = Header(default=None),
    ) -> DeepAssistResponse:
        if not _token_matches(auth_token, _extract_bearer(authorization)):
            raise HTTPException(status_code=401, detail="Unauthorized")
        expected_vid = (x_telecue_vault_id or "").strip()
        if expected_vid and expected_vid != vault.vault_id:
            raise HTTPException(status_code=409, detail="vault_id_mismatch")
        utterances_text = "\n".join(
            f"[{u.speaker}] {u.text.strip()}"
            for u in payload.recent_utterances[-16:]
            if u.text.strip()
        )
        if not utterances_text:
            return DeepAssistResponse(
                session_id=session_id,
                headline="暂无足够的语音上下文",
                concept_breakdown="请先让麦克风或耳机内录采集几句对话或播报内容，再点击深挖解答。",
                key_points=[],
                suggested_reply="",
                channel="fallback",
            )
        mem_evidence = vault.prefetch_for_fast_loop(utterances_text[-280:], limit=3)
        messages = build_deep_assist_messages(
            utterances_text=utterances_text,
            profile=payload.seller_profile,
            current_cue_lines=payload.current_cue_lines,
            focus_question=payload.focus_question,
            memory_evidence=mem_evidence,
        )
        parsed, channel = await _complete_structured_json(messages)
        if parsed is None:
            # B20: Never echo raw unvalidated utterance excerpts in fallback commercial fields!
            fb_head, fb_break, fb_pts, fb_reply = sanitize_insight_card_fields(
                headline="深度通道暂不可用，已保留当前语境要点",
                summary="当前慢脑通道暂忙，已保留实时会话上下文，可稍后再次点击深度拆解。",
                key_points=[
                    "先直接复述你已确认的核心事实与背景判断",
                    "涉及未确认的价格、折扣或交期，约定会后书面确认",
                ],
                suggested_action="这块的核心逻辑我先同步结论，具体参数和排期我会后核对完发你。",
                profile=payload.seller_profile,
                now_ms=int(time.time() * 1000),
            )
            return DeepAssistResponse(
                session_id=session_id,
                headline=fb_head,
                concept_breakdown=fb_break,
                key_points=fb_pts,
                suggested_reply=fb_reply,
                channel="fallback",
            )
        headline = str(parsed.get("headline") or "核心判断").strip()[:120]
        breakdown = str(parsed.get("concept_breakdown") or "").strip()[:500]
        raw_points = parsed.get("key_points")
        key_points = (
            [str(p).strip()[:160] for p in raw_points if str(p).strip()][:4]
            if isinstance(raw_points, list)
            else []
        )
        raw_reply = str(parsed.get("suggested_reply") or "").strip()[:240]
        safe_head, safe_break, safe_points, safe_reply = sanitize_insight_card_fields(
            headline=headline,
            summary=breakdown,
            key_points=key_points,
            suggested_action=raw_reply,
            profile=payload.seller_profile,
            now_ms=int(time.time() * 1000),
        )
        safe_logger.log("deep_assist_completed", session_id=session_id, channel=channel)
        return DeepAssistResponse(
            session_id=session_id,
            headline=safe_head,
            concept_breakdown=safe_break,
            key_points=safe_points,
            suggested_reply=safe_reply,
            channel=channel,
        )

    @app.post("/api/v1/sessions/{session_id}/knowledge-note", response_model=KnowledgeNoteResponse)
    async def capture_knowledge_note(
        session_id: str,
        payload: KnowledgeNoteRequest,
        authorization: str | None = Header(default=None),
        x_telecue_vault_id: str | None = Header(default=None),
    ) -> KnowledgeNoteResponse:
        if not _token_matches(auth_token, _extract_bearer(authorization)):
            raise HTTPException(status_code=401, detail="Unauthorized")
        expected_vid = (x_telecue_vault_id or "").strip()
        if expected_vid and expected_vid != vault.vault_id:
            raise HTTPException(status_code=409, detail="vault_id_mismatch")
        raw_recent = payload.recent_utterances[-16:]
        snapshot_by_id = {u.utterance_id: u for u in raw_recent if u.utterance_id}
        active_recent = await asyncio.to_thread(
            vault.filter_non_revoked_utterances,
            session_id,
            raw_recent,
        )
        recent_texts = [u.text.strip() for u in active_recent if u.text.strip()]
        utterances_text = "\n".join(recent_texts)
        joined_excerpt = " ".join(recent_texts[-4:])[:140]
        if not utterances_text:
            return KnowledgeNoteResponse(
                session_id=session_id,
                vault_id=vault.vault_id,
                title="空白摘录",
                summary="当前还没有可记录的转写内容，请先收听几句话再点「记为知识」。",
                key_points=[],
                tags=["待补充"],
                source_excerpt="",
                channel="fallback",
            )
        messages = build_knowledge_note_messages(
            utterances_text=utterances_text,
            profile=payload.seller_profile,
            user_hint=payload.user_hint,
        )
        parsed, channel = await _complete_structured_json(messages)
        # R6-P1-4: Re-filter after model await AND pass full snapshot_by_id into atomic persistence;
        # if rejected (session deleted or mid-request utterance revocation), return '空白摘录' so Android never saves local copy!
        post_model_active = await asyncio.to_thread(
            vault.filter_non_revoked_utterances,
            session_id,
            active_recent,
        )
        if not post_model_active:
            return KnowledgeNoteResponse(
                session_id=session_id,
                vault_id=vault.vault_id,
                memory_id="",
                title="空白摘录",
                summary="所选语句已撤销或当前会话已删除。",
                key_points=[],
                tags=["待补充"],
                source_excerpt="",
                channel="rejected",
            )
        if parsed is None or len(post_model_active) != len(active_recent):
            post_texts = [u.text.strip() for u in post_model_active if u.text.strip()]
            post_excerpt = " ".join(post_texts[-4:])[:140]
            if not post_excerpt:
                return KnowledgeNoteResponse(
                    session_id=session_id,
                    vault_id=vault.vault_id,
                    memory_id="",
                    title="空白摘录",
                    summary="所选语句已撤销或当前会话已删除。",
                    key_points=[],
                    tags=["待补充"],
                    source_excerpt="",
                    channel="rejected",
                )
            fb_title = f"知识摘录：{post_excerpt[:16]}"
            fb_pts = [pt[:160] for pt in post_texts[-3:]]
            fb_tags = ["实时摘录"]
            saved_fb = await asyncio.to_thread(
                vault.save_manual_knowledge_note,
                session_id=session_id,
                title=fb_title,
                summary=post_excerpt,
                key_points=fb_pts,
                tags=fb_tags,
                source_excerpt=post_excerpt,
                recent_utterances=post_model_active,
                snapshot_utterances=snapshot_by_id,
            )
            if saved_fb is None:
                return KnowledgeNoteResponse(
                    session_id=session_id,
                    vault_id=vault.vault_id,
                    memory_id="",
                    title="空白摘录",
                    summary="所选语句已撤销或当前会话已删除。",
                    key_points=[],
                    tags=["待补充"],
                    source_excerpt="",
                    channel="rejected",
                )
            return KnowledgeNoteResponse(
                session_id=session_id,
                vault_id=vault.vault_id,
                memory_id=saved_fb.memory_id,
                cursor_seq=saved_fb.cursor_seq,
                category=saved_fb.category,
                trust_level=saved_fb.trust_level,
                source_track=saved_fb.source_track,
                title=saved_fb.title,
                summary=post_excerpt,
                key_points=fb_pts,
                tags=saved_fb.tags or fb_tags,
                source_excerpt=saved_fb.source_quote,
                channel="fallback",
            )
        title = str(parsed.get("title") or f"知识摘录：{joined_excerpt[:16]}").strip()[:80]
        summary = str(parsed.get("summary") or joined_excerpt).strip()[:300]
        raw_points = parsed.get("key_points")
        key_points = (
            [" ".join(str(p).split())[:160] for p in raw_points if " ".join(str(p).split())][:5]
            if isinstance(raw_points, list)
            else []
        )
        raw_tags = parsed.get("tags")
        tags = (
            [str(t).strip()[:24] for t in raw_tags if str(t).strip()][:4]
            if isinstance(raw_tags, list)
            else ["知识卡片"]
        )
        source_excerpt = str(parsed.get("source_excerpt") or joined_excerpt).strip()[:180]
        saved_note = await asyncio.to_thread(
            vault.save_manual_knowledge_note,
            session_id=session_id,
            title=title,
            summary=summary,
            key_points=key_points,
            tags=tags,
            source_excerpt=source_excerpt,
            recent_utterances=post_model_active,
            snapshot_utterances=snapshot_by_id,
        )
        if saved_note is None:
            return KnowledgeNoteResponse(
                session_id=session_id,
                vault_id=vault.vault_id,
                memory_id="",
                title="空白摘录",
                summary="所选语句已撤销或当前会话已删除。",
                key_points=[],
                tags=["待补充"],
                source_excerpt="",
                channel="rejected",
            )
        safe_logger.log("knowledge_note_captured", session_id=session_id, channel=channel)
        return KnowledgeNoteResponse(
            session_id=session_id,
            vault_id=vault.vault_id,
            memory_id=saved_note.memory_id,
            cursor_seq=saved_note.cursor_seq,
            category=saved_note.category,
            trust_level=saved_note.trust_level,
            source_track=saved_note.source_track,
            title=saved_note.title,
            summary=summary,
            key_points=key_points,
            tags=saved_note.tags or tags,
            source_excerpt=saved_note.source_quote,
            channel=channel,
        )

    @app.get("/api/v1/memories/sync", response_model=MemorySyncBatch)
    async def sync_memories(
        after_cursor: int = 0,
        limit: int = 100,
        authorization: str | None = Header(default=None),
    ) -> MemorySyncBatch:
        if not _token_matches(auth_token, _extract_bearer(authorization)):
            raise HTTPException(status_code=401, detail="Unauthorized")
        return await asyncio.to_thread(
            vault.sync_changes,
            after_cursor=max(0, after_cursor),
            limit=max(1, min(250, limit)),
        )

    @app.get("/api/v1/memories/search")
    async def search_memories(
        q: str = "",
        limit: int = 10,
        category: str | None = None,
        authorization: str | None = Header(default=None),
    ) -> dict[str, Any]:
        if not _token_matches(auth_token, _extract_bearer(authorization)):
            raise HTTPException(status_code=401, detail="Unauthorized")
        clean_cat: MemoryCategory | None = None
        if category is not None and category.strip().lower() in VALID_MEMORY_CATEGORIES:
            clean_cat = category.strip().lower()  # type: ignore[assignment]
        safe_limit = max(1, min(50, limit))
        if not q.strip():
            t0 = time.perf_counter()
            items = await asyncio.to_thread(
                vault.list_active_memories,
                limit=safe_limit,
                category=clean_cat,
            )
            elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 3)
        else:
            items, elapsed_ms = await asyncio.to_thread(
                vault.search,
                q.strip(),
                limit=safe_limit,
                category=clean_cat,
            )
        return {
            "items": [m.model_dump() for m in items],
            "elapsed_ms": elapsed_ms,
        }

    @app.post("/api/v1/memories/{memory_id}/revoke")
    async def revoke_memory(
        memory_id: str,
        session_id: str | None = None,
        payload: dict[str, Any] | None = Body(default=None),
        authorization: str | None = Header(default=None),
        x_telecue_vault_id: str | None = Header(default=None),
    ) -> dict[str, Any]:
        if not _token_matches(auth_token, _extract_bearer(authorization)):
            raise HTTPException(status_code=401, detail="Unauthorized")
        expected_vid = (x_telecue_vault_id or "").strip()
        if expected_vid and expected_vid != vault.vault_id:
            raise HTTPException(status_code=409, detail="vault_id_mismatch")
        body_sid_present = isinstance(payload, dict) and "session_id" in payload and payload["session_id"] is not None
        raw_sid = payload["session_id"] if body_sid_present else session_id  # type: ignore[index]
        effective_sid: str | None = None
        if raw_sid is not None:
            if not isinstance(raw_sid, str) or not raw_sid.strip():
                raise HTTPException(status_code=400, detail="session_id must be a non-empty string when provided")
            effective_sid = raw_sid.strip()
        item = await asyncio.to_thread(vault.revoke_memory, memory_id, session_id=effective_sid)
        if item is not None:
            safe_logger.log("memory_revoked", memory_id=memory_id, session_id=item.session_id)
        status_label = (
            "not_found"
            if item is None
            else ("revoked" if item.status == "revoked" else "contribution_revoked")
        )
        return {
            "vault_id": vault.vault_id,
            "status": status_label,
            "memory": item.model_dump() if item is not None else None,
        }

    @app.delete("/api/v1/sessions/{session_id}")
    async def delete_session_memories(
        session_id: str,
        authorization: str | None = Header(default=None),
        x_telecue_vault_id: str | None = Header(default=None),
    ) -> dict[str, Any]:
        if not _token_matches(auth_token, _extract_bearer(authorization)):
            raise HTTPException(status_code=401, detail="Unauthorized")
        expected_vid = (x_telecue_vault_id or "").strip()
        if expected_vid and expected_vid != vault.vault_id:
            raise HTTPException(status_code=409, detail="vault_id_mismatch")
        stats = await asyncio.to_thread(vault.delete_session, session_id)
        safe_logger.log("session_memory_deleted", session_id=session_id, **stats)
        return {"vault_id": vault.vault_id, "session_id": session_id, **stats}

    @app.post("/api/v1/speaker/enroll")
    async def enroll_speaker_profile(
        payload: dict[str, Any] = Body(...),
        authorization: str | None = Header(default=None),
        x_telecue_vault_id: str | None = Header(default=None),
    ) -> dict[str, Any]:
        if not _token_matches(auth_token, _extract_bearer(authorization)):
            raise HTTPException(status_code=401, detail="Unauthorized")
        expected_vid = (x_telecue_vault_id or "").strip()
        if expected_vid and expected_vid != vault.vault_id:
            raise HTTPException(status_code=409, detail="vault_id_mismatch")

        emb: list[float] | None = None
        resolved_model = str(payload.get("model_id") or "").strip()
        raw_b64 = payload.get("pcm16_base64")
        if isinstance(raw_b64, str) and raw_b64.strip():
            if len(raw_b64) > 3_000_000:
                raise HTTPException(status_code=413, detail="Enrollment audio exceeds maximum size")
            try:
                pcm_bytes = base64.b64decode(raw_b64.strip(), validate=True)
            except (binascii.Error, ValueError) as exc:
                raise HTTPException(status_code=400, detail="Invalid base64 PCM16 payload") from exc
            sample_rate = 16000
            if "sample_rate_hz" in payload and payload["sample_rate_hz"] is not None:
                try:
                    sample_rate = _parse_bounded_int(payload["sample_rate_hz"], minimum=8000, maximum=48000)
                except ValueError as exc:
                    raise HTTPException(status_code=400, detail="Invalid sample_rate_hz") from exc
            emb = await asyncio.to_thread(
                active_speaker_backend.extract_embedding,
                pcm_bytes,
                sample_rate,
            )
            if emb is None:
                raise HTTPException(status_code=422, detail="low_signal_or_too_short")
            resolved_model = active_speaker_backend.model_id
        elif isinstance(payload.get("embedding"), list):
            raw_emb = payload["embedding"]
            if not (8 <= len(raw_emb) <= 512):
                raise HTTPException(status_code=400, detail="embedding length must be between 8 and 512")
            try:
                parsed_floats = [float(x) for x in raw_emb if not isinstance(x, bool)]
            except (TypeError, ValueError) as exc:
                raise HTTPException(status_code=400, detail="embedding must contain finite numbers") from exc
            if len(parsed_floats) != len(raw_emb) or not all(math.isfinite(v) for v in parsed_floats):
                raise HTTPException(status_code=400, detail="embedding must contain finite numbers")
            try:
                emb, resolved_model = validate_speaker_profile(
                    parsed_floats,
                    model_id=resolved_model,
                    backend=active_speaker_backend,
                )
            except ValueError as exc:
                raise HTTPException(status_code=422, detail=str(exc)) from exc
        else:
            raise HTTPException(status_code=400, detail="Provide pcm16_base64 or embedding")

        await asyncio.to_thread(
            vault.save_speaker_profile,
            embedding=emb,
            model_id=resolved_model,
        )
        safe_logger.log("speaker_profile_enrolled")
        return {
            "vault_id": vault.vault_id,
            "status": "enrolled",
            "model_id": resolved_model,
            "embedding_dim": len(emb),
        }

    @app.delete("/api/v1/speaker/enroll")
    async def clear_speaker_profile(
        authorization: str | None = Header(default=None),
        x_telecue_vault_id: str | None = Header(default=None),
    ) -> dict[str, Any]:
        if not _token_matches(auth_token, _extract_bearer(authorization)):
            raise HTTPException(status_code=401, detail="Unauthorized")
        expected_vid = (x_telecue_vault_id or "").strip()
        if expected_vid and expected_vid != vault.vault_id:
            raise HTTPException(status_code=409, detail="vault_id_mismatch")
        cleared = await asyncio.to_thread(vault.clear_speaker_profile)
        if cleared:
            safe_logger.log("speaker_profile_cleared")
        return {"vault_id": vault.vault_id, "cleared": cleared}

    @app.websocket("/ws/sessions/{session_id}")
    async def session_ws(websocket: WebSocket, session_id: str) -> None:
        # Require Authorization Bearer header only (never query-string tokens that leak in access logs).
        provided_token = _extract_bearer(websocket.headers.get("authorization"))
        if not _token_matches(auth_token, provided_token):
            await websocket.close(code=4401, reason="Unauthorized")
            return
        expected_ws_vid = (websocket.headers.get("x-telecue-vault-id") or "").strip()
        if expected_ws_vid and expected_ws_vid != vault.vault_id:
            await websocket.close(code=4409, reason="vault_id_mismatch")
            return

        await websocket.accept()
        send_lock = asyncio.Lock()

        async def send_json(payload: dict[str, Any]) -> None:
            async with send_lock:
                await websocket.send_json(payload)

        try:
            asr_stream = await asr_provider.open_stream(session_id=session_id, sample_rate_hz=16000)
        except Exception as exc:
            safe_logger.log(
                "asr_open_failed",
                session_id=session_id,
                error_code=type(exc).__name__,
            )
            await send_json(
                {
                    "type": "error",
                    "code": "asr_open_failed",
                    "message": "ASR stream startup failed",
                }
            )
            await websocket.close(code=1011)
            return

        coordinator = FastCueCoordinator(
            llm_provider=llm_provider,
            logger=safe_logger,
            config=cue_cfg,
        )
        deep_pipeline = AsyncDeepPipeline(
            retriever=evidence_retriever,
            search_tool=search_tool,
            reasoner=deep_reasoner,
            circuit_breaker=breaker,
            logger=safe_logger,
        )
        seller_profile = SellerProfile()
        recent_utterances: list[Utterance] = []
        active_partial: Utterance | None = None
        first_unfinalized_audio_ts_ms: int | None = None
        pending_tasks: set[asyncio.Task[None]] = set()
        session_end_requested = False
        ws_closed = False
        closing_ambient_enabled = False
        closing_ambient_gen = 0
        handshake_completed = False
        protocol_version = 1
        ambient_auto_enabled = False
        explicit_ambient_muted = False
        ambient_generation = 1
        topic_epoch = 1
        stream_epoch = 0
        last_forwarded_seq = 0
        last_acked_seq = 0
        audio_gap_count = 0
        gap_tracker = _BoundedSeqGapTracker(max_ranges=256)
        audio_write_queue: asyncio.Queue[tuple[DecodedAudioFrame, int, bool, int] | None] = asyncio.Queue(maxsize=128)
        ack_tracker = DualTrackAckTracker()
        timeline_mapper = TrackTimelineMapper(sample_rate_hz=16000)
        speaker_discriminator = SessionSpeakerDiscriminator(backend=active_speaker_backend)
        persisted_speaker = vault.load_speaker_profile()
        persisted_speaker_valid = False
        if persisted_speaker is not None:
            persisted_speaker_valid = speaker_discriminator.set_owner_voiceprint(
                persisted_speaker[0],
                model_id=persisted_speaker[1],
                explicit=True,
            )
        playback_asr_stream: Any = None
        playback_asr_task: asyncio.Task[None] | None = None
        episode_buffer = EpisodeBuffer()

        def _combine_evidence_with_memory_prefetch(
            cached_ev: list[Any],
            query_text: str,
        ) -> list[dict[str, str]]:
            merged: list[dict[str, str]] = [
                {
                    "trust_level": ev.trust_level,
                    "summary": ev.summary,
                    "source": ",".join(ev.source_refs),
                }
                for ev in cached_ev
            ]
            if query_text.strip():
                merged.extend(vault.prefetch_for_fast_loop(query_text, limit=3))
            return merged[:4]

        async def _notify_memory_saved(item: MemoryItem) -> None:
            if ws_closed or session_end_requested or asr_failed or protocol_version < 3:
                return
            await send_json(
                {
                    "type": "memory_saved",
                    "memory": item.model_dump(),
                }
            )

        episode_collector = SessionEpisodeCollector(
            session_id=session_id,
            archival_service=archival_service,
            get_profile_fn=lambda: seller_profile,
            on_memory_saved=_notify_memory_saved,
            silence_archive_ms=episode_silence_archive_ms,
        )

        async def _trigger_ambient_fast_cue(turn: SemanticTurn, episode_ctx: str) -> None:
            if not ambient_auto_enabled or turn.topic_epoch < topic_epoch:
                return
            trace_id = f"tr_auto_{uuid.uuid4().hex[:8]}"
            cached_ev = deep_pipeline.active_context_evidence(
                context_version=turn.context_version,
                profile_revision=seller_profile.profile_revision,
            )
            req = CueGenerationRequest(
                trace_id=trace_id,
                session_id=session_id,
                trigger_utterance_id=turn.trigger_utterance_id,
                recent_utterances=list(recent_utterances),
                seller_profile=seller_profile,
                context_version=turn.context_version,
                manual_trigger=False,
                cue_source="auto_live",
                episode_context=episode_ctx,
                verified_evidence=_combine_evidence_with_memory_prefetch(cached_ev, turn.text),
            )
            task = await coordinator.trigger_cue(req, send_json=send_json)
            pending_tasks.add(task)
            task.add_done_callback(pending_tasks.discard)

        attention_router = AttentionRouter(
            episode_buffer=episode_buffer,
            complete_json_fn=_complete_structured_json,
            trigger_auto_fast_cue_fn=_trigger_ambient_fast_cue,
            send_json_fn=send_json,
            get_profile_fn=lambda: seller_profile,
            get_context_version_fn=lambda: coordinator.current_context_version,
            get_topic_epoch_fn=lambda: topic_epoch,
            get_ambient_state_fn=lambda: (
                ambient_auto_enabled and not session_end_requested and not asr_failed,
                ambient_generation,
            ),
            logger=safe_logger,
            prefetch_memories_fn=lambda q: vault.prefetch_for_fast_loop(q, limit=3),
            record_insight_card_fn=lambda c: asyncio.to_thread(vault.record_insight_card, c),
        )

        async def _on_mic_turn(turn: SemanticTurn) -> None:
            if not ambient_auto_enabled or asr_failed or session_end_requested:
                return
            await attention_router.route_turn(turn)

        def _has_pending_mic_audio() -> bool:
            if not audio_write_queue.empty():
                return True
            stream_pending_fn = getattr(asr_stream, "has_pending_audio", None)
            if callable(stream_pending_fn):
                return bool(stream_pending_fn())
            return timeline_mapper.has_pending_audio("mic")

        turn_aggregator = TurnAggregator(
            session_id=session_id,
            episode_buffer=episode_buffer,
            on_mic_turn=_on_mic_turn,
            has_pending_mic_audio_fn=_has_pending_mic_audio,
            settle_ms=ambient_settle_ms,
        )

        safe_logger.log("ws_session_connected", session_id=session_id)

        asr_failed = False
        failure_signalled = asyncio.Event()

        async def emit_audio_ack(acked_seq: int) -> None:
            nonlocal last_acked_seq
            if protocol_version < 2 or acked_seq <= last_acked_seq or asr_failed:
                return
            last_acked_seq = acked_seq
            await send_json(
                {
                    "type": "audio_ack",
                    "stream_epoch": stream_epoch,
                    "acked_seq": last_acked_seq,
                }
            )

        uses_deferred_ack = bool(getattr(asr_stream, "uses_deferred_ack", False))

        async def fail_asr_session(event_name: str, error_code: str, message: str) -> None:
            nonlocal asr_failed
            if asr_failed:
                return
            asr_failed = True
            safe_logger.log(
                event_name,
                session_id=session_id,
                error_code=error_code,
            )
            try:
                await send_json({"type": "error", "code": event_name, "message": message})
                await websocket.close(code=1011, reason=event_name)
            except Exception:
                pass
            finally:
                # Signal completion only AFTER error frame and 1011 close finish (P1-R2-02).
                failure_signalled.set()

        async def ensure_playback_stream() -> Any:
            nonlocal playback_asr_stream, playback_asr_task
            if playback_asr_stream is not None:
                return playback_asr_stream
            playback_asr_stream = await asr_provider.open_stream(
                session_id=f"{session_id}_pb",
                sample_rate_hz=16000,
            )
            playback_asr_task = asyncio.create_task(
                pump_asr_stream(playback_asr_stream, track="playback")
            )
            return playback_asr_stream

        async def pump_audio_writes() -> None:
            nonlocal last_forwarded_seq, audio_gap_count
            try:
                while True:
                    queued_item = await audio_write_queue.get()
                    if queued_item is None:
                        break
                    frame, frame_topic_epoch, frame_ambient_enabled, frame_ambient_gen = queued_item
                    target_track: AudioTrack = frame.track
                    if frame.is_v2:
                        # Enforce negotiated epoch & monotonic sequence integrity (P1-01).
                        if frame.stream_epoch != stream_epoch:
                            audio_gap_count += 1
                            await send_json(
                                {
                                    "type": "audio_gap",
                                    "stream_epoch": stream_epoch,
                                    "from_seq": frame.audio_seq,
                                    "to_seq": frame.audio_seq,
                                    "reason": "epoch_mismatch",
                                }
                            )
                            continue
                        if frame.audio_seq <= last_forwarded_seq:
                            if not uses_deferred_ack and last_acked_seq > 0:
                                await send_json(
                                    {
                                        "type": "audio_ack",
                                        "stream_epoch": stream_epoch,
                                        "acked_seq": last_acked_seq,
                                    }
                                )
                            continue
                        if last_forwarded_seq > 0 and frame.audio_seq > last_forwarded_seq + 1:
                            # Never double-count sequences already reported under gateway_backpressure (P1-05A / R1-P1-7).
                            unreported_ranges = gap_tracker.add_range(last_forwarded_seq + 1, frame.audio_seq - 1)
                            for gap_lo, gap_hi in unreported_ranges:
                                audio_gap_count += gap_hi - gap_lo + 1
                                await send_json(
                                    {
                                        "type": "audio_gap",
                                        "stream_epoch": stream_epoch,
                                        "from_seq": gap_lo,
                                        "to_seq": gap_hi,
                                        "reason": "sequence_gap",
                                    }
                                )
                        last_forwarded_seq = frame.audio_seq

                    target_stream = (
                        await ensure_playback_stream() if target_track == "playback" else asr_stream
                    )
                    target_deferred = bool(getattr(target_stream, "uses_deferred_ack", False))

                    if frame.pcm_bytes:
                        now_frame_ms = int(time.time() * 1000)
                        effective_wall_ms = frame.capture_wall_ms if frame.capture_wall_ms > 0 else now_frame_ms
                        timeline_mapper.record_frame(
                            track=target_track,
                            pcm_byte_len=len(frame.pcm_bytes),
                            capture_wall_ms=effective_wall_ms,
                            fallback_now_ms=now_frame_ms,
                            topic_epoch=frame_topic_epoch,
                            ambient_enabled=frame_ambient_enabled,
                            ambient_gen=frame_ambient_gen,
                            is_backfill=frame.is_backfill,
                        )
                        if target_track == "mic":
                            speaker_discriminator.record_mic_frame(frame.pcm_bytes)
                        if frame.is_v2:
                            ack_tracker.enqueue(target_track, frame.audio_seq)
                        if target_deferred:
                            await target_stream.send_audio(
                                frame.pcm_bytes,
                                audio_seq=frame.audio_seq,
                                topic_epoch=frame_topic_epoch,
                                capture_wall_ms=effective_wall_ms,
                                ambient_enabled=frame_ambient_enabled,
                                ambient_gen=frame_ambient_gen,
                                is_backfill=frame.is_backfill,
                            )
                        else:
                            await target_stream.send_audio(frame.pcm_bytes)
                            if frame.is_v2:
                                safe_seq = ack_tracker.complete_through(target_track, frame.audio_seq)
                                await emit_audio_ack(safe_seq)
                    elif frame.is_v2:
                        ack_tracker.enqueue(target_track, frame.audio_seq)
                        safe_seq = ack_tracker.complete_through(target_track, frame.audio_seq)
                        await emit_audio_ack(safe_seq)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                await fail_asr_session(
                    "asr_send_failed",
                    type(exc).__name__,
                    "Failed to forward PCM frame to ASR",
                )

        async def enqueue_audio_or_sentinel(
            item: tuple[DecodedAudioFrame, int, bool, int] | None,
        ) -> bool:
            """Wait for queue capacity without deadlocking if audio_writer_task exits (P0-08/P0-09)."""
            while True:
                if asr_failed or audio_writer_task.done():
                    return False
                try:
                    audio_write_queue.put_nowait(item)
                    return True
                except asyncio.QueueFull:
                    await asyncio.sleep(0.01)

        async def pump_asr_stream(stream_obj: Any, *, track: AudioTrack = "mic") -> None:
            nonlocal first_unfinalized_audio_ts_ms, active_partial
            try:
                async for event in stream_obj.events():
                    # ACK-only silence marker from deferred HTTP ASR (P0-06).
                    if not event.utterance_id and not event.text:
                        timeline_mapper.mark_completed(track=track, asr_end_ms=event.end_ms)
                        if event.ack_seq > 0:
                            safe_seq = ack_tracker.complete_through(track, event.ack_seq)
                            await emit_audio_ack(safe_seq)
                        continue
                    now_ms = int(time.time() * 1000)
                    if event.topic_epoch > 0:
                        if event.is_final:
                            timeline_mapper.mark_completed(track=track, asr_end_ms=event.end_ms)
                        wall_start_ms = (
                            event.capture_start_wall_ms
                            if event.capture_start_wall_ms > 0
                            else max(0, now_ms - max(0, event.end_ms - event.start_ms))
                        )
                        wall_end_ms = (
                            event.capture_end_wall_ms
                            if event.capture_end_wall_ms > 0
                            else max(wall_start_ms, now_ms)
                        )
                        orig_topic_epoch = event.topic_epoch
                        orig_ambient_enabled = bool(event.ambient_enabled)
                        orig_ambient_gen = event.ambient_gen
                        orig_is_backfill = bool(getattr(event, "is_backfill", False))
                    else:
                        (
                            wall_start_ms,
                            wall_end_ms,
                            orig_topic_epoch,
                            orig_ambient_enabled,
                            orig_ambient_gen,
                            orig_is_backfill,
                        ) = timeline_mapper.resolve_interval_v3(
                            track=track,
                            asr_start_ms=event.start_ms,
                            asr_end_ms=event.end_ms,
                            fallback_now_ms=now_ms,
                            current_topic_epoch=topic_epoch,
                            is_final=event.is_final,
                        )
                    # B14/B27: Genuinely unmapped/evicted ASR intervals fail closed while honoring deferred ACK!
                    if orig_topic_epoch <= 0:
                        if event.ack_seq > 0:
                            safe_seq = ack_tracker.complete_through(track, event.ack_seq)
                            await emit_audio_ack(safe_seq)
                        continue
                    is_historical_topic = orig_topic_epoch < topic_epoch
                    # B29: Drop stale non-final partials from prior topics, while delivering mapped historical FINALS
                    # with their original topic_epoch so whole-session history & review stay 100% lossless!
                    if is_historical_topic and not event.is_final:
                        if event.ack_seq > 0:
                            safe_seq = ack_tracker.complete_through(track, event.ack_seq)
                            await emit_audio_ack(safe_seq)
                        continue
                    if track == "playback":
                        pred_speaker = "media"
                        pred_conf = 1.0
                    elif event.is_final:
                        pred_speaker, pred_conf, sp_reason = await speaker_discriminator.classify_utterance_async(
                            event.start_ms,
                            event.end_ms,
                            text=event.text,
                        )
                        if sp_reason == "speaker_backend_error":
                            safe_logger.log(
                                "speaker_classify_failed",
                                session_id=session_id,
                                trace_id=event.utterance_id,
                            )
                        # R2-P1-05: Re-evaluate topic validity after async classification suspension
                        # so a mid-classification topic reset routes the utterance to historical archival
                        # and never contaminates active recent_utterances!
                        is_historical_topic = orig_topic_epoch < topic_epoch
                    else:
                        pred_speaker = "uncertain"
                        pred_conf = 0.0
                    utt = Utterance(
                        utterance_id=event.utterance_id,
                        session_id=session_id,
                        text=event.text,
                        speaker=pred_speaker,
                        speaker_confidence=pred_conf,
                        track=track,
                        capture_start_wall_ms=wall_start_ms,
                        capture_wall_ms=wall_end_ms,
                        topic_epoch=orig_topic_epoch,
                        start_ms=event.start_ms,
                        end_ms=event.end_ms,
                        is_final=event.is_final,
                        is_backfill=orig_is_backfill,
                        revision=event.revision,
                        stability=event.stability,
                    )
                    if event.is_final:
                        if not is_historical_topic:
                            if track == "mic" and active_partial is not None and active_partial.utterance_id == utt.utterance_id:
                                active_partial = None
                            # Deduplicate by utterance_id if final revision supersedes an earlier record.
                            replaced = False
                            for idx, existing in enumerate(recent_utterances):
                                if existing.utterance_id == utt.utterance_id:
                                    recent_utterances[idx] = utt
                                    replaced = True
                                    break
                            if not replaced:
                                recent_utterances.append(utt)
                            if len(recent_utterances) > 48:
                                del recent_utterances[:-48]
                        if is_historical_topic:
                            elapsed = None
                        else:
                            elapsed = (
                                float(now_ms - first_unfinalized_audio_ts_ms)
                                if first_unfinalized_audio_ts_ms is not None
                                else None
                            )
                            first_unfinalized_audio_ts_ms = None
                        telemetry = LatencyTelemetry(
                            trace_id=event.utterance_id,
                            session_id=session_id,
                            stage="asr_final",
                            ts_ms=now_ms,
                            elapsed_ms=elapsed,
                        )
                        safe_logger.log(
                            "asr_final",
                            trace_id=event.utterance_id,
                            session_id=session_id,
                            elapsed_ms=elapsed,
                        )
                        await send_json({"type": "telemetry", **telemetry.model_dump()})
                    elif track == "mic":
                        active_partial = utt
                    await send_json({"type": "utterance", "utterance": utt.model_dump()})
                    # Deferred ACK strictly AFTER telemetry and utterance delivery succeed (P0-06).
                    if event.ack_seq > 0:
                        safe_seq = ack_tracker.complete_through(track, event.ack_seq)
                        await emit_audio_ack(safe_seq)
                    if event.is_final and orig_is_backfill:
                        safe_logger.log(
                            "backfill_utterance_transcribed",
                            session_id=session_id,
                            trace_id=event.utterance_id,
                        )
                        if not is_historical_topic:
                            episode_buffer.append(
                                utt,
                                now_wall_ms=wall_end_ms,
                                topic_epoch=orig_topic_epoch,
                            )
                        if orig_ambient_enabled:
                            can_use_active_window = (
                                not is_historical_topic
                                and (
                                    (
                                        not session_end_requested
                                        and ambient_auto_enabled
                                        and orig_ambient_gen == ambient_generation
                                    )
                                    or (
                                        session_end_requested
                                        and closing_ambient_enabled
                                        and orig_ambient_gen == closing_ambient_gen
                                    )
                                )
                            )
                            if can_use_active_window:
                                episode_collector.ingest_final_utterance(
                                    utt,
                                    topic_epoch=orig_topic_epoch,
                                    ambient_enabled=True,
                                )
                            else:
                                # R1-P1-3: Preserve silent archival for delayed historical backfill even after
                                # topic_epoch resets or subsequent ambient-generation barriers!
                                episode_collector.ingest_backfill_utterance(
                                    utt,
                                    topic_epoch=orig_topic_epoch,
                                    orig_ambient_enabled=True,
                                )
                    elif event.is_final and not is_historical_topic and not session_end_requested:
                        # B21 / B29 / B30: Historical topics, muted audio, and closing sessions NEVER trigger automatic routing!
                        if (
                            ambient_auto_enabled
                            and orig_ambient_enabled
                            and orig_ambient_gen == ambient_generation
                        ):
                            episode_collector.ingest_final_utterance(
                                utt,
                                topic_epoch=orig_topic_epoch,
                                ambient_enabled=True,
                            )
                            await turn_aggregator.ingest_final_utterance(
                                utt,
                                context_version=coordinator.current_context_version,
                                topic_epoch=orig_topic_epoch,
                            )
                        else:
                            episode_buffer.append(
                                utt,
                                now_wall_ms=wall_end_ms,
                                topic_epoch=orig_topic_epoch,
                            )
                    elif (
                        event.is_final
                        and not is_historical_topic
                        and closing_ambient_enabled
                        and orig_ambient_enabled
                        and orig_ambient_gen == closing_ambient_gen
                    ):
                        episode_collector.ingest_final_utterance(
                            utt,
                            topic_epoch=orig_topic_epoch,
                            ambient_enabled=True,
                        )
                # Premature ASR iterator termination before session_end is a terminal ASR failure (P1-2).
                if not session_end_requested:
                    await fail_asr_session(
                        "asr_stream_ended_unexpectedly",
                        "RuntimeError",
                        "ASR stream ended before session_end",
                    )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                await fail_asr_session(
                    "asr_stream_failed",
                    type(exc).__name__,
                    "ASR stream terminated unexpectedly",
                )

        asr_task = asyncio.create_task(pump_asr_stream(asr_stream, track="mic"))
        audio_writer_task = asyncio.create_task(pump_audio_writes())

        try:
            while not asr_failed:
                raw_message = await websocket.receive()
                if asr_failed or raw_message.get("type") == "websocket.disconnect":
                    break

                if raw_message.get("bytes") is not None:
                    try:
                        decoded_frame = parse_binary_audio_frame(
                            raw_message["bytes"],
                            negotiated_v2=(protocol_version >= 2),
                            negotiated_version=protocol_version,
                        )
                    except ValueError as exc:
                        await send_json(
                            {
                                "type": "error",
                                "code": "invalid_audio_frame",
                                "message": str(exc),
                            }
                        )
                        continue
                    if first_unfinalized_audio_ts_ms is None:
                        first_unfinalized_audio_ts_ms = int(time.time() * 1000)
                    safe_logger.log(
                        "audio_chunk_received",
                        session_id=session_id,
                        byte_len=len(decoded_frame.pcm_bytes),
                    )
                    if audio_writer_task.done() or asr_failed:
                        break
                    if protocol_version >= 2 and not decoded_frame.is_backfill:
                        if audio_write_queue.full():
                            added_ranges = gap_tracker.add_range(decoded_frame.audio_seq, decoded_frame.audio_seq)
                            if added_ranges:
                                audio_gap_count += 1
                                await send_json(
                                    {
                                        "type": "audio_gap",
                                        "stream_epoch": decoded_frame.stream_epoch if decoded_frame.is_v2 else stream_epoch,
                                        "from_seq": decoded_frame.audio_seq,
                                        "to_seq": decoded_frame.audio_seq,
                                        "reason": "gateway_backpressure",
                                    }
                                )
                            continue
                        audio_write_queue.put_nowait(
                            (decoded_frame, topic_epoch, ambient_auto_enabled, ambient_generation)
                        )
                    else:
                        # Legacy v1 clients AND historical offline backfill frames apply backpressure instead of
                        # discarding spooled audio under transient ASR burst load (P0-08 / R1-P1-1).
                        ok = await enqueue_audio_or_sentinel(
                            (decoded_frame, topic_epoch, ambient_auto_enabled, ambient_generation)
                        )
                        if not ok:
                            break
                    continue

                text_payload = raw_message.get("text")
                if not text_payload:
                    continue

                try:
                    msg = json.loads(text_payload)
                except json.JSONDecodeError:
                    await send_json(
                        {"type": "error", "code": "invalid_json", "message": "Malformed JSON frame"}
                    )
                    continue

                if not isinstance(msg, dict):
                    await send_json(
                        {"type": "error", "code": "invalid_json", "message": "JSON payload must be an object"}
                    )
                    continue

                msg_type = msg.get("type")
                if msg_type == "session_start":
                    # Enforce a single validated handshake per WebSocket connection (P0-02C).
                    if handshake_completed:
                        await send_json(
                            {
                                "type": "error",
                                "code": "duplicate_session_start",
                                "message": "session_start already completed on this connection",
                            }
                        )
                        continue
                    try:
                        parsed_proto = (
                            max(1, min(3, _parse_bounded_int(msg["protocol_version"], minimum=1, maximum=3)))
                            if "protocol_version" in msg
                            else 1
                        )
                        parsed_epoch = (
                            _parse_bounded_int(msg["stream_epoch"], minimum=0)
                            if "stream_epoch" in msg
                            else 0
                        )
                        parsed_profile = (
                            SellerProfile.model_validate(msg["seller_profile"])
                            if "seller_profile" in msg and msg["seller_profile"] is not None
                            else seller_profile
                        )
                        parsed_restored: list[Utterance] = []
                        if "recent_utterances" in msg and msg["recent_utterances"] is not None:
                            parsed_restored = [
                                Utterance.model_validate(item)
                                for item in list(msg["recent_utterances"])[-12:]
                            ]
                        parsed_ctx = (
                            _parse_bounded_int(msg["context_version"], minimum=0)
                            if "context_version" in msg
                            else None
                        )
                        parsed_topic_epoch = (
                            _parse_bounded_int(msg["topic_epoch"], minimum=1)
                            if "topic_epoch" in msg
                            else 1
                        )
                        parsed_owner_vp: list[float] | None = None
                        parsed_owner_vp_model = ""
                        if "owner_voiceprint" in msg and msg["owner_voiceprint"] is not None:
                            raw_vp = msg["owner_voiceprint"]
                            if not isinstance(raw_vp, list) or not (8 <= len(raw_vp) <= 512):
                                raise ValueError("owner_voiceprint must be a list of 8..512 floats")
                            vp_vals = [float(x) for x in raw_vp if not isinstance(x, bool)]
                            if len(vp_vals) != len(raw_vp) or not all(math.isfinite(v) for v in vp_vals):
                                raise ValueError("owner_voiceprint must contain finite numbers")
                            parsed_owner_vp = vp_vals
                            if isinstance(msg.get("owner_voiceprint_model"), str):
                                parsed_owner_vp_model = msg["owner_voiceprint_model"].strip()
                    except (ValidationError, ValueError, TypeError):
                        await send_json(
                            {
                                "type": "error",
                                "code": "invalid_session_start",
                                "message": "Invalid session_start payload",
                            }
                        )
                        continue

                    protocol_version = parsed_proto
                    topic_epoch = parsed_topic_epoch
                    episode_buffer.advance_topic_epoch(topic_epoch)
                    episode_collector.set_initial_topic_epoch(topic_epoch)
                    speaker_profile_rejected = False
                    if parsed_owner_vp is not None and not (
                        persisted_speaker_valid
                        and persisted_speaker is not None
                        and persisted_speaker[1] == active_speaker_backend.model_id
                        and persisted_speaker[1].startswith("onnx-")
                    ):
                        accepted_vp = speaker_discriminator.set_owner_voiceprint(
                            parsed_owner_vp,
                            model_id=parsed_owner_vp_model,
                            explicit=True,
                        )
                        if not accepted_vp:
                            speaker_profile_rejected = True
                    if "ambient_auto" in msg and isinstance(msg["ambient_auto"], bool):
                        ambient_auto_enabled = msg["ambient_auto"]
                        explicit_ambient_muted = not ambient_auto_enabled
                    else:
                        ambient_auto_enabled = protocol_version >= 3
                        explicit_ambient_muted = False
                    stream_epoch = parsed_epoch
                    seller_profile = parsed_profile
                    coordinator.initialize_profile_revision(seller_profile.profile_revision)
                    if parsed_restored and not recent_utterances:
                        restore_wall = int(time.time() * 1000)
                        for raw_item in parsed_restored:
                            # B05: Never restore old-topic entries across explicit topic resets, and preserve playback/media provenance!
                            if "topic_epoch" in msg and raw_item.topic_epoch != topic_epoch:
                                continue
                            norm_track: AudioTrack = (
                                "playback"
                                if (raw_item.track == "playback" or raw_item.speaker == "media")
                                else "mic"
                            )
                            norm_speaker = "media" if norm_track == "playback" else raw_item.speaker
                            norm_item = raw_item.model_copy(
                                update={
                                    "track": norm_track,
                                    "speaker": norm_speaker,
                                    "topic_epoch": topic_epoch,
                                }
                            )
                            recent_utterances.append(norm_item)
                            episode_buffer.append(
                                norm_item,
                                now_wall_ms=norm_item.capture_wall_ms or restore_wall,
                                topic_epoch=topic_epoch,
                            )
                    if parsed_ctx is not None:
                        await coordinator.update_context_version(
                            parsed_ctx,
                            session_id=session_id,
                            send_json=send_json,
                        )
                    handshake_completed = True
                    ack_payload: dict[str, Any] = {
                        "type": "session_ack",
                        "session_id": session_id,
                        "context_version": coordinator.current_context_version,
                    }
                    if protocol_version >= 2:
                        ack_payload["protocol_version"] = protocol_version
                        ack_payload["stream_epoch"] = stream_epoch
                        if protocol_version >= 3:
                            ack_payload["vault_id"] = vault.vault_id
                        caps = [
                            "audio_sequence",
                            "cumulative_ack",
                            "asr_revision",
                            "reconnect_context",
                        ]
                        if protocol_version >= 3:
                            caps.extend(
                                [
                                    "dual_track_audio",
                                    "ambient_triage",
                                    "insight_cards",
                                    "memory_vault_sync",
                                    "backfill_audio",
                                ]
                            )
                            if not speaker_profile_rejected:
                                caps.append("speaker_diarization")
                        ack_payload["capabilities"] = caps
                    await send_json(ack_payload)
                    if speaker_profile_rejected:
                        await send_json(
                            {
                                "type": "error",
                                "code": "invalid_voiceprint_profile",
                                "message": "Invalid owner_voiceprint model or dimension; speaker diarization disabled",
                            }
                        )

                elif msg_type == "ambient_mode":
                    if isinstance(msg.get("enabled"), bool):
                        was_enabled = ambient_auto_enabled
                        ambient_auto_enabled = msg["enabled"]
                        explicit_ambient_muted = not ambient_auto_enabled
                        ambient_generation += 1
                        # R4-B02: Both muting AND explicit true->true generation barriers (offline mute+unmute replay)
                        # must fence in-flight turns and cancel prior-generation automatic LLM cues.
                        if (not ambient_auto_enabled) or was_enabled:
                            episode_collector.on_ambient_muted()
                            turn_aggregator.clear_and_cancel_active()
                            await coordinator.cancel_auto_only(
                                session_id=session_id,
                                send_json=send_json,
                            )

                elif msg_type == "context_update":
                    try:
                        new_ver = _parse_bounded_int(msg["context_version"], minimum=0)
                        requested_topic_epoch = (
                            _parse_bounded_int(msg["topic_epoch"], minimum=1)
                            if "topic_epoch" in msg and msg["topic_epoch"] is not None
                            else None
                        )
                    except (KeyError, ValueError, TypeError):
                        await send_json(
                            {
                                "type": "error",
                                "code": "invalid_context_update",
                                "message": "context_version integer required",
                            }
                        )
                        continue
                    reset_topic = msg.get("reset_topic") is not False
                    if requested_topic_epoch is not None and requested_topic_epoch < topic_epoch:
                        await coordinator.update_context_version(
                            new_ver,
                            session_id=session_id,
                            send_json=send_json,
                        )
                        await send_json(
                            {
                                "type": "error",
                                "code": "stale_topic_epoch",
                                "message": "topic_epoch cannot roll back below active topic_epoch",
                            }
                        )
                        continue
                    should_advance_topic = reset_topic and (
                        (requested_topic_epoch > topic_epoch)
                        if requested_topic_epoch is not None
                        else (new_ver > coordinator.current_context_version)
                    )
                    if should_advance_topic:
                        # B24 / R4-NB2: Honor exact client-supplied topic_epoch without overshooting on equal epoch.
                        topic_epoch = (
                            requested_topic_epoch
                            if requested_topic_epoch is not None
                            else (topic_epoch + 1)
                        )
                        episode_collector.on_topic_reset(topic_epoch)
                        turn_aggregator.clear_and_cancel_active()
                        episode_buffer.advance_topic_epoch(topic_epoch)
                        recent_utterances.clear()
                        active_partial = None
                        first_unfinalized_audio_ts_ms = None
                        reset_mic = getattr(asr_stream, "reset_prompt_context", None)
                        if callable(reset_mic):
                            reset_mic(topic_epoch)
                        if playback_asr_stream is not None:
                            reset_pb = getattr(playback_asr_stream, "reset_prompt_context", None)
                            if callable(reset_pb):
                                reset_pb(topic_epoch)
                    await coordinator.update_context_version(
                        new_ver,
                        session_id=session_id,
                        send_json=send_json,
                    )

                elif msg_type == "profile_update":
                    try:
                        updated_profile = SellerProfile.model_validate(msg["seller_profile"])
                    except (KeyError, ValidationError, ValueError, TypeError):
                        await send_json(
                            {
                                "type": "error",
                                "code": "invalid_profile_update",
                                "message": "Valid seller_profile object required",
                            }
                        )
                        continue
                    current_rev = max(seller_profile.profile_revision, coordinator.current_profile_revision)
                    # Reject rollback AND reject conflicting same-revision content (P0-02A/B).
                    if updated_profile.profile_revision < current_rev:
                        await send_json(
                            {
                                "type": "error",
                                "code": "stale_profile_revision",
                                "message": "Profile revision cannot roll back below current revision",
                            }
                        )
                        continue
                    if updated_profile.profile_revision == current_rev:
                        if updated_profile != seller_profile:
                            await send_json(
                                {
                                    "type": "error",
                                    "code": "conflicting_profile_revision",
                                    "message": "Same profile_revision with different content requires a higher revision",
                                }
                            )
                            continue
                        await send_json(
                            {
                                "type": "profile_ack",
                                "session_id": session_id,
                                "profile_revision": seller_profile.profile_revision,
                            }
                        )
                        continue
                    seller_profile = updated_profile
                    await coordinator.update_profile_revision(
                        updated_profile.profile_revision,
                        session_id=session_id,
                        send_json=send_json,
                    )
                    await send_json(
                        {
                            "type": "profile_ack",
                            "session_id": session_id,
                            "profile_revision": seller_profile.profile_revision,
                        }
                    )

                elif msg_type in ("manual_cue", "auto_cue"):
                    try:
                        raw_ctx = msg.get("context_version", coordinator.current_context_version)
                        ctx_ver = _parse_bounded_int(raw_ctx, minimum=0)
                    except (ValueError, TypeError):
                        await send_json(
                            {
                                "type": "error",
                                "code": "invalid_cue_request",
                                "message": "context_version must be an integer",
                            }
                        )
                        continue
                    is_manual = msg_type == "manual_cue"
                    raw_mode = str(msg.get("mode") or "").strip().lower()
                    cue_source = (
                        "manual"
                        if is_manual
                        else ("auto_live" if raw_mode == "auto_live" else "auto_shadow")
                    )
                    context_utterances = list(recent_utterances)
                    # Allow manual rescue to inspect the latest stable in-flight partial without polluting finals (U1).
                    if (
                        is_manual
                        and active_partial is not None
                        and active_partial.stability >= 0.5
                        and all(u.utterance_id != active_partial.utterance_id for u in context_utterances)
                    ):
                        context_utterances.append(active_partial)
                    trace_id = str(msg.get("trace_id") or f"tr_{uuid.uuid4().hex[:10]}")
                    # B21 / N15: Reject ALL explicit automatic cue triggers (auto_live and auto_shadow) while muted, preserving manual rescue!
                    if not is_manual and (
                        explicit_ambient_muted or (protocol_version >= 3 and not ambient_auto_enabled)
                    ):
                        await send_json(
                            {
                                "type": "cue_cancelled",
                                "trace_id": trace_id,
                                "reason": "ambient_muted",
                                "context_version": ctx_ver,
                            }
                        )
                        continue
                    trigger_utt_id = str(
                        msg.get("trigger_utterance_id")
                        or (context_utterances[-1].utterance_id if context_utterances else "utt_none")
                    )
                    cached_ev = deep_pipeline.active_context_evidence(
                        context_version=ctx_ver,
                        profile_revision=seller_profile.profile_revision,
                    )
                    prefetch_query = " ".join(
                        u.text.strip()
                        for u in context_utterances[-4:]
                        if u.track == "mic" and u.text.strip()
                    ) or " ".join(u.text.strip() for u in context_utterances[-3:] if u.text.strip())
                    req = CueGenerationRequest(
                        trace_id=trace_id,
                        session_id=session_id,
                        trigger_utterance_id=trigger_utt_id,
                        recent_utterances=context_utterances,
                        seller_profile=seller_profile,
                        context_version=ctx_ver,
                        manual_trigger=is_manual,
                        cue_source=cue_source,
                        episode_context=episode_buffer.render_window(
                            max_entries=24,
                            topic_epoch=topic_epoch,
                        ),
                        verified_evidence=_combine_evidence_with_memory_prefetch(
                            cached_ev,
                            prefetch_query,
                        ),
                    )
                    task = await coordinator.trigger_cue(req, send_json=send_json)
                    pending_tasks.add(task)
                    task.add_done_callback(pending_tasks.discard)

                elif msg_type == "deep_research":
                    query_text = str(msg.get("query") or "").strip()
                    if not query_text:
                        continue
                    topic_key = str(msg.get("topic_key") or "research")[:64]
                    try:
                        raw_ctx = msg.get("context_version", coordinator.current_context_version)
                        req_ctx = _parse_bounded_int(raw_ctx, minimum=0)
                    except (ValueError, TypeError, OverflowError):
                        await send_json(
                            {
                                "type": "error",
                                "code": "invalid_deep_research",
                                "message": "context_version must be a finite bounded integer",
                            }
                        )
                        continue
                    # Strict boolean opt-in: never coerce string "false" to True (P0-05).
                    allow_ext = msg.get("allow_external_search") is True
                    trigger_utt_id = str(
                        msg.get("trigger_utterance_id")
                        or (recent_utterances[-1].utterance_id if recent_utterances else "utt_none")
                    )
                    deep_pipeline.submit_research(
                        session_id=session_id,
                        trigger_utterance_id=trigger_utt_id,
                        topic_key=topic_key,
                        query=query_text,
                        profile=seller_profile,
                        context_version=req_ctx,
                        current_context_version_fn=lambda: coordinator.current_context_version,
                        current_profile_revision_fn=lambda: coordinator.current_profile_revision,
                        allow_external_search=allow_ext,
                    )
                    await send_json(
                        {
                            "type": "deep_research_accepted",
                            "session_id": session_id,
                            "topic_key": topic_key,
                            "context_version": req_ctx,
                        }
                    )

                elif msg_type == "session_end":
                    closing_ambient_enabled = ambient_auto_enabled
                    closing_ambient_gen = ambient_generation
                    session_end_requested = True
                    ambient_generation += 1
                    # B30: Immediately fence and cancel any pending or dispatched ambient routes BEFORE draining ASR!
                    turn_aggregator.clear_and_cancel_active()
                    # Explicitly emit cue_cancelled for any in-flight cue on session_end (P1-12).
                    await coordinator.cancel_for_session_end(session_id=session_id, send_json=send_json)
                    if not audio_writer_task.done() and not asr_failed:
                        if await enqueue_audio_or_sentinel(None):
                            await audio_writer_task
                    if not asr_failed:
                        # B22: Initiate both MIC and PLAYBACK stream flushes concurrently so dual-track shutdown never serializes!
                        finish_coros = [asr_stream.finish()]
                        pump_tasks = [asr_task]
                        if playback_asr_stream is not None and playback_asr_task is not None:
                            finish_coros.append(playback_asr_stream.finish())
                            pump_tasks.append(playback_asr_task)
                        await asyncio.gather(*finish_coros)
                        await asyncio.gather(*pump_tasks)
                    episode_collector.close_and_flush(reason="session_end")
                    await turn_aggregator.shutdown()
                    if pending_tasks:
                        await asyncio.gather(*list(pending_tasks), return_exceptions=True)
                    if not asr_failed:
                        ended_payload: dict[str, Any] = {
                            "type": "session_ended",
                            "session_id": session_id,
                        }
                        if protocol_version >= 2:
                            ended_payload["last_acked_seq"] = last_acked_seq
                            ended_payload["audio_gap_count"] = audio_gap_count
                        await send_json(ended_payload)
                    break
                else:
                    await send_json(
                        {
                            "type": "error",
                            "code": "unknown_message_type",
                            "message": f"Unsupported message type: {msg_type}",
                        }
                    )
        except WebSocketDisconnect:
            pass
        finally:
            ws_closed = True
            episode_collector.close_and_flush(
                reason="session_end" if session_end_requested else "ws_disconnect"
            )
            # Wait for in-flight terminal ASR error + 1011 close signalling before cancelling tasks (P1-R2-02).
            if asr_failed and not failure_signalled.is_set():
                try:
                    await asyncio.wait_for(failure_signalled.wait(), timeout=2.0)
                except TimeoutError:
                    pass
            await turn_aggregator.shutdown()
            await coordinator.shutdown()
            await deep_pipeline.shutdown()
            if not audio_writer_task.done():
                audio_writer_task.cancel()
                try:
                    await audio_writer_task
                except asyncio.CancelledError:
                    pass
            if not asr_task.done():
                asr_task.cancel()
                try:
                    await asr_task
                except asyncio.CancelledError:
                    pass
            if playback_asr_task is not None and not playback_asr_task.done():
                playback_asr_task.cancel()
                try:
                    await playback_asr_task
                except asyncio.CancelledError:
                    pass
            await asr_stream.close()
            if playback_asr_stream is not None:
                await playback_asr_stream.close()
            safe_logger.log("ws_session_closed", session_id=session_id)

    return app
