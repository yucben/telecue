from __future__ import annotations

import hashlib
import json
import logging
import re
import time
from typing import Any

# Fields strictly forbidden from ever appearing in default gateway logs.
FORBIDDEN_LOG_KEYS = frozenset(
    {
        "text",
        "transcript",
        "utterance",
        "utterances",
        "audio",
        "pcm",
        "pcm_bytes",
        "quote",
        "source_quote",
        "content",
        "lines",
        "delta",
        "prompt",
        "messages",
        "raw_response",
    }
)

ALLOWED_EVENTS = frozenset(
    {
        "ws_session_connected",
        "ws_session_closed",
        "audio_chunk_received",
        "asr_open_failed",
        "asr_send_failed",
        "asr_stream_failed",
        "asr_stream_ended_unexpectedly",
        "asr_final",
        "llm_first_token",
        "cue_complete",
        "cue_cancelled",
        "cue_gated_out",
        "cue_empty_rejected",
        "cue_deadline_exceeded",
        "cue_provider_error",
        "seller_review_generated",
        "seller_review_exported",
        "deep_assist_completed",
        "knowledge_note_captured",
        "ambient_turn_routed",
        "insight_card_emitted",
        "cue_policy_downgraded",
        "deep_retrieve_error",
        "deep_search_error",
        "deep_reason_error",
        "memory_agent_upserted",
        "memory_agent_upsert_filtered",
        "memory_agent_failed",
        "memory_revoked",
        "session_memory_deleted",
        "speaker_profile_enrolled",
        "speaker_profile_cleared",
        "speaker_classify_failed",
        "memory_archival_queue_full",
        "backfill_utterance_transcribed",
    }
)

ALLOWED_STAGES = frozenset(
    {"audio_received", "asr_final", "llm_first_token", "llm_complete", "cue_aborted"}
)

ALLOWED_REASONS = frozenset(
    {
        "context_version_superseded",
        "superseded_by_new_request",
        "deadline_exceeded",
        "gated_out",
        "empty_cue",
        "provider_error",
        "slow_health_probe_failed",
    }
)

ALLOWED_CHANNELS = frozenset({"slow_llm", "deterministic_fallback", "fast_cue", "slow", "fast", "fallback"})
ALLOWED_ERROR_CODES = frozenset(
    {
        "ProviderConfigError",
        "ProviderRequestError",
        "TimeoutError",
        "ValueError",
        "RuntimeError",
        "ConnectionError",
        "OSError",
        "WebSocketException",
        "unknown_error",
    }
)

OPAQUE_ID_KEYS = frozenset({"trace_id", "session_id", "cue_id", "card_id", "turn_id", "memory_id"})
NUMERIC_KEYS = frozenset(
    {
        "ts_ms",
        "byte_len",
        "elapsed_ms",
        "context_version",
        "utterance_count",
        "cue_count",
        "revoked_memories",
        "updated_memories",
        "revoked_cards",
    }
)
ALLOWED_MEMORY_ACTIONS = frozenset(
    {
        "inserted",
        "merged",
        "noop_duplicate",
        "rejected_deleted_session",
        "rejected_revoked_utterance",
        "rejected_empty",
        "rejected_missing_utterance",
        "rejected_invalid_quote",
        "rejected_playback_track_isolation",
    }
)
ALLOWED_MEMORY_CATEGORIES = frozenset(
    {
        "client_project",
        "knowledge_insight",
        "media_insight",
        "preference_fact",
        "action_todo",
    }
)

SESSION_PATH_RE = re.compile(r"(/(?:ws|api/v1)/sessions/)[^/\s\"'?]+")
MEMORY_PATH_RE = re.compile(r"(/api/v1/memories/(?!sync\b|search\b))[^/\s\"'?]+")
SENSITIVE_QUERY_RE = re.compile(r"([?&](?:q|query|session_id|token|authorization)=)[^&\s\"']+", re.IGNORECASE)


def opaque_identifier(raw: str) -> str:
    """Always hash identifiers opaquely so crafted external values never expose private content."""
    digest = hashlib.sha256(raw.strip().encode("utf-8")).hexdigest()[:12]
    return f"opaque_{digest}"


def redact_transport_message(message: str) -> str:
    """Redact raw session/memory identifiers and sensitive query parameters from Uvicorn transport logs."""
    redacted = SESSION_PATH_RE.sub(r"\1<redacted>", message)
    redacted = MEMORY_PATH_RE.sub(r"\1<redacted>", redacted)
    return SENSITIVE_QUERY_RE.sub(r"\1<redacted>", redacted)


class TransportLogRedactionFilter(logging.Filter):
    """Logging filter preventing Uvicorn error/access logs from emitting raw session IDs."""

    def filter(self, record: logging.LogRecord) -> bool:
        if isinstance(record.msg, str):
            record.msg = redact_transport_message(record.msg)
        if isinstance(record.args, tuple):
            record.args = tuple(
                redact_transport_message(a) if isinstance(a, str) else a
                for a in record.args
            )
        elif isinstance(record.args, dict):
            record.args = {
                k: redact_transport_message(v) if isinstance(v, str) else v
                for k, v in record.args.items()
            }
        return True


def install_transport_log_redaction() -> None:
    """Attach path redaction filter to Uvicorn's transport loggers."""
    for logger_name in ("uvicorn", "uvicorn.error", "uvicorn.access"):
        target = logging.getLogger(logger_name)
        if not any(isinstance(f, TransportLogRedactionFilter) for f in target.filters):
            target.addFilter(TransportLogRedactionFilter())


def sanitize_log_fields(fields: dict[str, Any]) -> dict[str, Any]:
    """Enforce strict allowlists on enumerated fields and hash non-hex external IDs opaquely."""
    clean: dict[str, Any] = {}
    for key, value in fields.items():
        lowered = key.lower()
        if lowered in FORBIDDEN_LOG_KEYS:
            continue
        if lowered in NUMERIC_KEYS:
            if value is None or isinstance(value, (int, float)) and not isinstance(value, bool):
                clean[lowered] = value
            continue
        if not isinstance(value, str):
            continue
        if lowered == "event":
            clean["event"] = value if value in ALLOWED_EVENTS else "unknown_event"
        elif lowered == "stage":
            clean["stage"] = value if value in ALLOWED_STAGES else "unknown_stage"
        elif lowered == "reason":
            clean["reason"] = value if value in ALLOWED_REASONS else "other_reason"
        elif lowered == "channel":
            clean["channel"] = value if value in ALLOWED_CHANNELS else "other_channel"
        elif lowered == "error_code":
            clean["error_code"] = value if value in ALLOWED_ERROR_CODES else "unknown_error"
        elif lowered == "action":
            clean["action"] = value if value in ALLOWED_MEMORY_ACTIONS else "other_action"
        elif lowered == "category":
            clean["category"] = value if value in ALLOWED_MEMORY_CATEGORIES else "other_category"
        elif lowered in OPAQUE_ID_KEYS:
            clean[lowered] = opaque_identifier(value)
    return clean


class PrivacySafeLogger:
    """Structured logger that guarantees raw audio, transcripts, and arbitrary ASCII IDs never hit logs."""

    def __init__(self, logger: logging.Logger | None = None) -> None:
        self._logger = logger or logging.getLogger("telecue.gateway")

    def log(self, event: str, level: int = logging.INFO, **fields: Any) -> dict[str, Any]:
        payload = sanitize_log_fields(
            {
                "event": event,
                "ts_ms": int(time.time() * 1000),
                **fields,
            }
        )
        self._logger.log(level, json.dumps(payload, ensure_ascii=True, separators=(",", ":")))
        return payload
