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

ALLOWED_CHANNELS = frozenset({"slow_llm", "deterministic_fallback", "fast_cue"})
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

OPAQUE_ID_KEYS = frozenset({"trace_id", "session_id", "cue_id"})
NUMERIC_KEYS = frozenset({"ts_ms", "byte_len", "elapsed_ms", "context_version", "utterance_count", "cue_count"})

# Only strictly generated hex-suffix IDs pass verbatim; all other external IDs are hashed opaquely.
GENERATED_HEX_ID_RE = re.compile(r"^(tr|sess|cue|utt)_[0-9a-f]{8,16}$")


def opaque_identifier(raw: str) -> str:
    stripped = raw.strip()
    if GENERATED_HEX_ID_RE.match(stripped):
        return stripped
    digest = hashlib.sha256(stripped.encode("utf-8")).hexdigest()[:12]
    return f"opaque_{digest}"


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
