from __future__ import annotations

from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Protocol

from telecue_gateway.domain import CueCategory, CueGenerationRequest


@dataclass(frozen=True)
class AsrEvent:
    utterance_id: str
    text: str
    is_final: bool
    start_ms: int
    end_ms: int
    revision: int = 1
    stability: float = 1.0
    ack_seq: int = 0
    topic_epoch: int = 0
    capture_start_wall_ms: int = 0
    capture_end_wall_ms: int = 0
    ambient_enabled: bool | None = None
    ambient_gen: int = 0
    is_backfill: bool = False


@dataclass(frozen=True)
class LlmCueChunk:
    delta: str = ""
    should_cue: bool | None = None
    topic_key: str | None = None
    category: CueCategory | None = None
    priority: int | None = None
    done: bool = False


class AsrStream(Protocol):
    async def send_audio(self, pcm_bytes: bytes) -> None: ...

    async def finish(self) -> None: ...

    def events(self) -> AsyncIterator[AsrEvent]: ...

    async def close(self) -> None: ...


class StreamingAsrProvider(Protocol):
    async def open_stream(
        self, session_id: str, sample_rate_hz: int = 16000
    ) -> AsrStream: ...


class LlmProvider(Protocol):
    def stream_merged_gate_and_cue(
        self, request: CueGenerationRequest
    ) -> AsyncIterator[LlmCueChunk]: ...
