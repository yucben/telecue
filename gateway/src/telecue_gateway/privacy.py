from __future__ import annotations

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

# Strict ASCII token identifier pattern preventing arbitrary transcript prose from entering logs.
SAFE_IDENTIFIER_RE = re.compile(r"^[A-Za-z0-9._:-]{1,64}$")


def sanitize_log_fields(fields: dict[str, Any]) -> dict[str, Any]:
    """Allow only strict ASCII identifier tokens and numeric telemetry; drop prose, audio, and nested objects."""
    clean: dict[str, Any] = {}
    for key, value in fields.items():
        lowered = key.lower()
        if lowered in FORBIDDEN_LOG_KEYS or lowered not in ALLOWED_LOG_KEYS:
            continue
        if value is None or isinstance(value, (bool, int, float)):
            clean[key] = value
        elif isinstance(value, str):
            stripped = value.strip()
            if SAFE_IDENTIFIER_RE.match(stripped):
                clean[key] = stripped
            else:
                clean[key] = "redacted_invalid_id"
        # Drop bytes, dicts, lists, and arbitrary objects.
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
