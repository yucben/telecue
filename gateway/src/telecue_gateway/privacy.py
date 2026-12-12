from __future__ import annotations

import json
import logging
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

ALLOWED_LOG_KEYS = frozenset(
    {
        "event",
        "ts_ms",
        "trace_id",
        "session_id",
        "cue_id",
        "stage",
        "byte_len",
        "elapsed_ms",
        "context_version",
        "status",
        "reason",
        "error_code",
        "provider",
        "utterance_count",
        "cue_count",
        "channel",
    }
)

MAX_LOG_STRING_LEN = 128


def sanitize_log_fields(fields: dict[str, Any]) -> dict[str, Any]:
    """Allow only bounded scalar structural telemetry fields; drop audio, text, and nested objects."""
    clean: dict[str, Any] = {}
    for key, value in fields.items():
        lowered = key.lower()
        if lowered in FORBIDDEN_LOG_KEYS or lowered not in ALLOWED_LOG_KEYS:
            continue
        if value is None or isinstance(value, (bool, int, float)):
            clean[key] = value
        elif isinstance(value, str):
            # Reject multiline strings or oversized values that could carry transcript text.
            sanitized = value.replace("\r", " ").replace("\n", " ").strip()
            clean[key] = sanitized[:MAX_LOG_STRING_LEN]
        # Drop bytes, dicts, lists, and arbitrary objects to prevent nested payload smuggling.
    return clean


class PrivacySafeLogger:
    """Structured logger that guarantees raw audio and transcripts never hit logs."""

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
