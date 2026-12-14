from __future__ import annotations

import asyncio
from collections import deque
from dataclasses import dataclass
import io
import json
import re
import uuid
import wave
from collections.abc import AsyncIterator
from typing import Any

import httpx
import websockets

from telecue_gateway.config import should_trust_env_proxy, validate_fast_channel_endpoint
from telecue_gateway.domain import CueCategory, CueGenerationRequest
from telecue_gateway.ports import AsrEvent, AsrStream, LlmCueChunk
from telecue_gateway.prompts import build_fast_cue_messages


class ProviderConfigError(RuntimeError):
    """Raised when required external provider credentials or settings are missing."""


class ProviderRequestError(RuntimeError):
    """Raised when an external ASR or LLM boundary call fails."""


def extract_partial_cue_lines(raw_json_prefix: str) -> str:
    """Incrementally extract ONLY valid JSON string elements from `"lines": [...]` with full escape decoding."""
    marker = '"lines"'
    idx = raw_json_prefix.find(marker)
    if idx < 0:
        return ""
    colon = raw_json_prefix.find(":", idx + len(marker))
    if colon < 0:
        return ""
    pos = colon + 1
    n = len(raw_json_prefix)
    while pos < n and raw_json_prefix[pos] in " \t\r\n":
        pos += 1
    if pos >= n or raw_json_prefix[pos] != "[":
        # Value of "lines" is not a JSON array (e.g., null or string) — never scan into other fields.
        return ""

    out: list[str] = []
    i = pos + 1
    while i < n:
        while i < n and raw_json_prefix[i] in " \t\r\n,":
            i += 1
        if i >= n or raw_json_prefix[i] == "]":
            break
        if raw_json_prefix[i] != '"':
            return ""
        start = i
        i += 1
        escaped = False
        closed = False
        while i < n:
            ch = raw_json_prefix[i]
            if escaped:
                if ch == "u":
                    if i + 4 >= n:
                        break
                    # Check if high surrogate (\uD800-\uDBFF) awaits a low surrogate pair (\uXXXX).
                    hex_code = raw_json_prefix[i + 1 : i + 5]
                    try:
                        code_val = int(hex_code, 16)
                    except ValueError:
                        return ""
                    if 0xD800 <= code_val <= 0xDBFF:
                        if i + 10 >= n or raw_json_prefix[i + 5 : i + 7] != "\\u":
                            # Incomplete surrogate pair at prefix tail; stop cleanly before emitting unpaired surrogate.
                            i -= 1
                            break
                        i += 11
                        escaped = False
                        continue
                    i += 5
                    escaped = False
                    continue
                escaped = False
                i += 1
                continue
            if ch == "\\":
                escaped = True
                i += 1
                continue
            if ch == '"':
                closed = True
                i += 1
                break
            i += 1

        token_slice = raw_json_prefix[start:i] if closed else (raw_json_prefix[start:i] + '"')
        if not closed and token_slice.endswith('\\"') and not token_slice.endswith('\\\\"'):
            token_slice = token_slice[:-2] + '"'
        try:
            decoded = json.loads(token_slice)
        except json.JSONDecodeError:
            break
        if isinstance(decoded, str) and decoded.strip():
            # Final safeguard against unpaired UTF-16 surrogates.
            if any(0xD800 <= ord(c) <= 0xDFFF for c in decoded):
                break
            out.append(decoded)
        if not closed:
            break
    return "\n".join(out)


def parse_merged_cue_json(raw_text: str) -> LlmCueChunk:
    """Parse and strictly schema-validate structured JSON returned by a merged gate-and-cue LLM call."""
    stripped = raw_text.strip()
    if stripped.startswith("```"):
        lines = [line for line in stripped.splitlines() if not line.strip().startswith("```")]
        stripped = "\n".join(lines).strip()

    try:
        payload = json.loads(stripped)
    except json.JSONDecodeError as exc:
        raise ProviderRequestError("LLM returned malformed non-JSON cue payload") from exc

    if not isinstance(payload, dict):
        raise ProviderRequestError("LLM cue payload must be a JSON object")

    raw_should_cue = payload.get("should_cue")
    if isinstance(raw_should_cue, bool):
        should_cue = raw_should_cue
    elif isinstance(raw_should_cue, str):
        should_cue = raw_should_cue.strip().lower() == "true"
    else:
        should_cue = False
    topic_key = str(payload.get("topic_key") or "general")[:64]
    raw_category = str(payload.get("category") or "blind_spot_rescue")
    valid_categories: tuple[CueCategory, ...] = (
        "blind_spot_rescue",
        "concept_decode",
        "requirement_probe",
    )
    category: CueCategory = (
        raw_category if raw_category in valid_categories else "blind_spot_rescue"  # type: ignore[assignment]
    )
    try:
        priority = max(1, min(100, int(payload.get("priority", 75))))
    except (ValueError, TypeError):
        priority = 75

    raw_lines = payload.get("lines")
    if raw_lines is None:
        raw_cue = payload.get("cue")
        if raw_cue is None:
            text = ""
        elif isinstance(raw_cue, str):
            text = raw_cue.strip()
        else:
            raise ProviderRequestError("LLM cue field must be a string")
    elif isinstance(raw_lines, list):
        if any(not isinstance(item, str) for item in raw_lines):
            raise ProviderRequestError("LLM lines array must contain only strings")
        text = "\n".join(item.strip() for item in raw_lines if item.strip())
    else:
        raise ProviderRequestError("LLM lines field must be a JSON array of strings")

    return LlmCueChunk(
        delta=text,
        should_cue=should_cue,
        topic_key=topic_key,
        category=category,
        priority=priority,
        done=True,
    )


class OpenAICompatibleLlmProvider:
    """Thin OpenAI-compatible non-reasoning LLM adapter with pooled HTTP client & SSE streaming."""

    def __init__(
        self,
        base_url: str,
        api_key: str,
        model: str,
        timeout_sec: float = 10.0,
        transport: httpx.AsyncBaseTransport | None = None,
        http_client: httpx.AsyncClient | None = None,
        enforce_fast_channel_boundary: bool = True,
        is_tunneled: bool = False,
    ) -> None:
        if enforce_fast_channel_boundary:
            self._base_url = validate_fast_channel_endpoint(base_url, is_tunneled=is_tunneled)
        else:
            self._base_url = base_url.strip().rstrip("/")
        self._api_key = api_key.strip()
        self._model = model
        self._timeout_sec = timeout_sec
        self._transport = transport
        self._external_client = http_client
        self._pooled_client: httpx.AsyncClient | None = None

    def _get_client(self) -> httpx.AsyncClient:
        if self._external_client is not None:
            return self._external_client
        if self._pooled_client is None or self._pooled_client.is_closed:
            self._pooled_client = httpx.AsyncClient(
                timeout=self._timeout_sec,
                transport=self._transport,
                trust_env=should_trust_env_proxy(self._base_url),
                limits=httpx.Limits(max_keepalive_connections=16, max_connections=32),
            )
        return self._pooled_client

    async def aclose(self) -> None:
        if self._pooled_client is not None and not self._pooled_client.is_closed:
            await self._pooled_client.aclose()
        self._pooled_client = None

    async def stream_merged_gate_and_cue(
        self, request: CueGenerationRequest
    ) -> AsyncIterator[LlmCueChunk]:
        if not self._api_key:
            raise ProviderConfigError("TELECUE_FAST_LLM_API_KEY is required for live LLM mode")

        messages = build_fast_cue_messages(request)
        body = {
            "model": self._model,
            "messages": messages,
            "temperature": 0.2,
            "max_tokens": 180,
            "stream": True,
        }
        headers = {
            "Authorization": f"Bearer {self._api_key}",
            "Content-Type": "application/json",
        }

        collected: list[str] = []
        emitted_display_chars = 0
        client = self._get_client()
        try:
            async with client.stream(
                "POST",
                f"{self._base_url}/chat/completions",
                headers=headers,
                json=body,
            ) as response:
                if response.status_code >= 400:
                    raise ProviderRequestError(
                        f"LLM endpoint returned HTTP {response.status_code}"
                    )
                async for line in response.aiter_lines():
                    if not line or not line.startswith("data:"):
                        continue
                    data = line[5:].strip()
                    if data == "[DONE]":
                        break
                    try:
                        event = json.loads(data)
                    except json.JSONDecodeError:
                        continue
                    choices = event.get("choices") or []
                    if not choices:
                        continue
                    delta_obj = choices[0].get("delta") or {}
                    token = delta_obj.get("content")
                    if isinstance(token, str) and token:
                        collected.append(token)
                        joined = "".join(collected)
                        if not request.manual_trigger:
                            if re.search(r'"should_cue"\s*:\s*(?:false|"false")', joined, re.IGNORECASE):
                                yield LlmCueChunk(should_cue=False, done=False)
                                continue
                            if not re.search(r'"should_cue"\s*:\s*(?:true|"true")', joined, re.IGNORECASE):
                                continue
                        # Extract only human-readable cue text inside `"lines":[...]` — never stream raw JSON syntax.
                        display_so_far = extract_partial_cue_lines(joined)
                        if len(display_so_far) > emitted_display_chars:
                            new_text = display_so_far[emitted_display_chars:]
                            emitted_display_chars = len(display_so_far)
                            yield LlmCueChunk(delta=new_text, done=False)
        except httpx.HTTPError as exc:
            raise ProviderRequestError(f"LLM transport failure: {type(exc).__name__}") from exc

        yield parse_merged_cue_json("".join(collected))

    async def complete_json(
        self,
        messages: list[dict[str, str]],
        max_tokens: int = 900,
    ) -> str:
        if not self._api_key:
            raise ProviderConfigError("API key is required for live LLM completion")
        headers = {
            "Authorization": f"Bearer {self._api_key}",
            "Content-Type": "application/json",
        }
        body = {
            "model": self._model,
            "messages": messages,
            "temperature": 0.2,
            "max_tokens": max_tokens,
            "stream": False,
        }
        client = self._get_client()
        try:
            resp = await client.post(
                f"{self._base_url}/chat/completions",
                headers=headers,
                json=body,
            )
            if resp.status_code >= 400:
                raise ProviderRequestError(f"LLM endpoint returned HTTP {resp.status_code}")
            data = resp.json()
        except (httpx.HTTPError, ValueError) as exc:
            raise ProviderRequestError(f"LLM completion failure: {type(exc).__name__}") from exc

        choices = data.get("choices") or []
        if not choices:
            raise ProviderRequestError("LLM response contained no choices")
        content = (choices[0].get("message") or {}).get("content")
        if not isinstance(content, str):
            raise ProviderRequestError("LLM response choice missing message content")
        return content

    async def complete_tool_calls(
        self,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]],
        max_tokens: int = 550,
    ) -> dict[str, Any]:
        """Execute one OpenAI-compatible chat completion step with function tool-calling enabled."""
        if not self._api_key:
            raise ProviderConfigError("API key is required for tool-calling LLM completion")
        headers = {
            "Authorization": f"Bearer {self._api_key}",
            "Content-Type": "application/json",
        }
        body: dict[str, Any] = {
            "model": self._model,
            "messages": messages,
            "tools": tools,
            "tool_choice": "auto",
            "temperature": 0.1,
            "max_tokens": max_tokens,
            "stream": False,
        }
        client = self._get_client()
        try:
            resp = await client.post(
                f"{self._base_url}/chat/completions",
                headers=headers,
                json=body,
            )
            if resp.status_code >= 400:
                raise ProviderRequestError(f"LLM endpoint returned HTTP {resp.status_code}")
            data = resp.json()
        except (httpx.HTTPError, ValueError) as exc:
            raise ProviderRequestError(f"LLM tool-calling failure: {type(exc).__name__}") from exc

        choices = data.get("choices") or []
        if not choices:
            raise ProviderRequestError("LLM tool-calling response contained no choices")
        msg = choices[0].get("message")
        if not isinstance(msg, dict):
            raise ProviderRequestError("LLM tool-calling choice missing message object")
        return msg


class DashScopeParaformerAsrStream:
    """Streaming ASR session backed by Alibaba DashScope Paraformer Realtime v2."""

    def __init__(
        self,
        ws_url: str,
        api_key: str,
        model: str,
        session_id: str,
        sample_rate_hz: int = 16000,
        startup_timeout_sec: float = 5.0,
        ws_factory: Any = None,
    ) -> None:
        self._ws_url = ws_url
        self._api_key = api_key
        self._model = model
        self._session_id = session_id
        self._sample_rate_hz = sample_rate_hz
        self._startup_timeout_sec = startup_timeout_sec
        self._ws_factory = ws_factory
        self._task_id = uuid.uuid4().hex
        self._stream_id = uuid.uuid4().hex[:8]
        self._ws: Any = None
        self._task_started = False
        self._seq = 0
        self._active_utt_id: str | None = None
        self._active_revision = 0

    async def connect(self) -> None:
        if not self._api_key:
            raise ProviderConfigError("TELECUE_ASR_API_KEY is required for live DashScope ASR")
        if self._ws_factory is not None:
            self._ws = await self._ws_factory(self._ws_url, self._api_key)
        else:
            self._ws = await websockets.connect(
                self._ws_url,
                additional_headers={"Authorization": f"bearer {self._api_key}"},
                open_timeout=self._startup_timeout_sec,
            )
        run_task = {
            "header": {
                "action": "run-task",
                "task_id": self._task_id,
                "streaming": "duplex",
            },
            "payload": {
                "task_group": "audio",
                "task": "asr",
                "function": "recognition",
                "model": self._model,
                "parameters": {
                    "format": "pcm",
                    "sample_rate": self._sample_rate_hz,
                },
                "input": {},
            },
        }
        await self._ws.send(json.dumps(run_task))

        # DashScope protocol requires waiting for `task-started` before streaming binary PCM frames.
        try:
            async with asyncio.timeout(self._startup_timeout_sec):
                while True:
                    raw = await self._ws.recv()
                    if not isinstance(raw, str):
                        continue
                    frame = json.loads(raw)
                    event_name = (frame.get("header") or {}).get("event")
                    if event_name == "task-started":
                        self._task_started = True
                        break
                    if event_name == "task-failed":
                        await self.close()
                        raise ProviderRequestError("DashScope ASR rejected run-task startup")
        except TimeoutError as exc:
            await self.close()
            raise ProviderRequestError("DashScope ASR timed out waiting for task-started") from exc

    async def send_audio(self, pcm_bytes: bytes) -> None:
        if not self._task_started or self._ws is None:
            raise ProviderRequestError("Cannot send PCM before DashScope task-started acknowledgment")
        if pcm_bytes:
            await self._ws.send(pcm_bytes)

    async def finish(self) -> None:
        if self._ws is None or not self._task_started:
            return
        finish_msg = {
            "header": {
                "action": "finish-task",
                "task_id": self._task_id,
                "streaming": "duplex",
            },
            "payload": {"input": {}},
        }
        await self._ws.send(json.dumps(finish_msg))

    async def events(self) -> AsyncIterator[AsrEvent]:
        if self._ws is None:
            return
        saw_task_finished = False
        async for raw in self._ws:
            if not isinstance(raw, str):
                continue
            try:
                frame = json.loads(raw)
            except json.JSONDecodeError:
                continue
            event_name = (frame.get("header") or {}).get("event")
            if event_name == "task-finished":
                saw_task_finished = True
                break
            if event_name == "task-failed":
                raise ProviderRequestError("DashScope ASR task failed")
            if event_name != "result-generated":
                continue
            sentence = ((frame.get("payload") or {}).get("output") or {}).get("sentence") or {}
            text = str(sentence.get("text") or "").strip()
            if not text:
                continue
            is_final = bool(sentence.get("sentence_end", False))
            if self._active_utt_id is None:
                self._seq += 1
                self._active_utt_id = f"utt_{self._session_id}_{self._stream_id}_{self._seq}"
                self._active_revision = 0
            self._active_revision += 1
            utt_id = self._active_utt_id
            rev = self._active_revision
            if is_final:
                self._active_utt_id = None
                self._active_revision = 0
            yield AsrEvent(
                utterance_id=utt_id,
                text=text,
                is_final=is_final,
                start_ms=int(sentence.get("begin_time") or 0),
                end_ms=int(sentence.get("end_time") or 0),
                revision=rev,
                stability=1.0 if is_final else 0.75,
            )
        if not saw_task_finished:
            raise ProviderRequestError("DashScope ASR closed without task-finished acknowledgment")

    async def close(self) -> None:
        self._task_started = False
        if self._ws is not None:
            await self._ws.close()
            self._ws = None


class DashScopeParaformerAsrProvider:
    def __init__(self, ws_url: str, api_key: str, model: str, ws_factory: Any = None) -> None:
        self._ws_url = ws_url
        self._api_key = api_key.strip()
        self._model = model
        self._ws_factory = ws_factory

    async def open_stream(
        self, session_id: str, sample_rate_hz: int = 16000
    ) -> AsrStream:
        stream = DashScopeParaformerAsrStream(
            ws_url=self._ws_url,
            api_key=self._api_key,
            model=self._model,
            session_id=session_id,
            sample_rate_hz=sample_rate_hz,
            ws_factory=self._ws_factory,
        )
        await stream.connect()
        return stream


def pcm16_to_wav_bytes(pcm_bytes: bytes, sample_rate_hz: int = 16000) -> bytes:
    """Wrap raw 16-bit little-endian mono PCM in a standard WAV container."""
    buf = io.BytesIO()
    with wave.open(buf, "wb") as wf:
        wf.setnchannels(1)
        wf.setsampwidth(2)
        wf.setframerate(sample_rate_hz)
        wf.writeframes(pcm_bytes)
    return buf.getvalue()


def normalize_transcriptions_url(base_or_endpoint: str) -> str:
    url = base_or_endpoint.strip().rstrip("/")
    if not url:
        raise ProviderConfigError("TELECUE_ASR_HTTP_URL is required for openai_transcriptions ASR")
    if not url.startswith(("http://", "https://")):
        raise ProviderConfigError("TELECUE_ASR_HTTP_URL must start with http:// or https://")
    if url.endswith("/audio/transcriptions"):
        return url
    return f"{url}/audio/transcriptions"


def _pcm16_rms(pcm: bytes) -> float:
    """Compute RMS amplitude of 16-bit little-endian mono PCM bytes."""
    sample_count = len(pcm) // 2
    if sample_count <= 0:
        return 0.0
    total = 0.0
    for idx in range(0, sample_count * 2, 2):
        sample = int.from_bytes(pcm[idx : idx + 2], byteorder="little", signed=True)
        total += sample * sample
    return (total / sample_count) ** 0.5


def _find_smart_split_offset(
    pcm: bytes,
    min_bytes: int,
    max_bytes: int,
    bytes_per_ms: float,
    pause_rms_threshold: float = 350.0,
) -> int | None:
    """Find a low-energy pause split point between min_bytes and max_bytes to avoid chopping words."""
    buf_len = len(pcm)
    if buf_len < min_bytes:
        return None
    window = max(int(bytes_per_ms * 100), 2) & ~1
    step = max(int(bytes_per_ms * 50), 2) & ~1
    # Check if the boundary right at min_bytes is already quiet (preserves exact fixed splits for silence/tests).
    edge_start = max(0, (min_bytes - window) & ~1)
    if _pcm16_rms(pcm[edge_start:min_bytes]) <= pause_rms_threshold:
        return min_bytes & ~1

    # Scan forward from min_bytes up to min(buf_len, max_bytes) for a natural speech pause.
    limit = min(buf_len, max_bytes) & ~1
    best_offset = limit
    best_rms = float("inf")
    pos = max(min_bytes, window) & ~1
    while pos <= limit:
        win_rms = _pcm16_rms(pcm[pos - window : pos])
        if win_rms <= pause_rms_threshold:
            return pos
        if win_rms < best_rms:
            best_rms = win_rms
            best_offset = pos
        pos += step

    # Only force-split at the quietest valley once max_bytes is reached.
    if buf_len >= max_bytes:
        return max(min_bytes & ~1, best_offset & ~1)
    return None


@dataclass(frozen=True)
class _QueuedAsrChunk:
    pcm_chunk: bytes
    start_ms: int
    end_ms: int
    ack_seq: int
    topic_epoch: int
    capture_start_wall_ms: int
    capture_end_wall_ms: int
    ambient_enabled: bool | None
    ambient_gen: int
    prompt_gen: int
    is_backfill: bool = False


class OpenAITranscriptionsAsrStream:
    """Chunked HTTP ASR stream backed by OpenAI-compatible POST /v1/audio/transcriptions."""

    def __init__(
        self,
        endpoint_url: str,
        api_key: str,
        model: str,
        session_id: str,
        sample_rate_hz: int = 16000,
        chunk_ms: int = 2000,
        idle_flush_ms: int = 650,
        language: str = "zh",
        timeout_sec: float = 12.0,
        http_client: httpx.AsyncClient | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._endpoint_url = normalize_transcriptions_url(endpoint_url)
        self._api_key = api_key.strip()
        self._model = model.strip() or "whisper-1"
        self._session_id = session_id
        self._sample_rate_hz = sample_rate_hz
        self._bytes_per_ms = (sample_rate_hz * 2) / 1000.0
        self._chunk_bytes = max(int(self._bytes_per_ms * 400), int(self._bytes_per_ms * chunk_ms))
        self._max_chunk_bytes = max(self._chunk_bytes * 2, self._chunk_bytes + int(self._bytes_per_ms * 500))
        self._idle_flush_sec = max(0.0, idle_flush_ms / 1000.0)
        self._min_idle_flush_bytes = max(int(self._bytes_per_ms * 250), 2)
        self._language = language.strip()
        self._last_transcript_tail = ""
        self._prompt_generation = 1
        self._active_topic_epoch = 0
        self._timeout_sec = timeout_sec
        self._external_client = http_client
        self._owned_client: httpx.AsyncClient | None = None
        self._transport = transport
        self._stream_id = uuid.uuid4().hex[:8]
        self._seq = 0
        self._total_bytes = 0
        self._buffer = bytearray()
        self._buffer_start_ms = 0
        self._buffer_topic_epoch = 0
        self._buffer_ambient_enabled: bool | None = None
        self._buffer_ambient_gen = 0
        self._buffer_is_backfill = False
        self._buffer_max_seq = 0
        self._last_acked_seq = 0
        self._frame_spans: deque[tuple[int, int, int, int]] = deque()
        self._chunk_queue: asyncio.Queue[_QueuedAsrChunk | None] = asyncio.Queue(maxsize=16)
        self._event_queue: asyncio.Queue[AsrEvent | Exception | None] = asyncio.Queue(maxsize=256)
        self._in_flight_chunks = 0
        self._worker_task: asyncio.Task[None] | None = None
        self._idle_flush_task: asyncio.Task[None] | None = None
        self._worker_failed = False
        self._closed = False

    @property
    def uses_deferred_ack(self) -> bool:
        return True

    def has_pending_audio(self) -> bool:
        if self._closed or self._worker_failed:
            return False
        return (
            len(self._buffer) > 0
            or self._in_flight_chunks > 0
            or not self._chunk_queue.empty()
            or not self._event_queue.empty()
        )

    async def start(self) -> None:
        if not self._api_key:
            raise ProviderConfigError("TELECUE_ASR_API_KEY is required for openai_transcriptions ASR")
        if self._external_client is None:
            self._owned_client = httpx.AsyncClient(
                timeout=self._timeout_sec,
                transport=self._transport,
                trust_env=should_trust_env_proxy(self._endpoint_url),
            )
        self._worker_task = asyncio.create_task(self._worker_loop())

    def _client(self) -> httpx.AsyncClient:
        client = self._external_client or self._owned_client
        if client is None:
            raise ProviderRequestError("HTTP ASR client is not initialized")
        return client

    async def _worker_loop(self) -> None:
        headers = {"Authorization": f"Bearer {self._api_key}"}
        try:
            while True:
                item = await self._chunk_queue.get()
                if item is None:
                    break
                self._in_flight_chunks += 1
                try:
                    pcm_chunk = item.pcm_chunk
                    start_ms = item.start_ms
                    end_ms = item.end_ms
                    ack_seq = item.ack_seq
                    wav_bytes = pcm16_to_wav_bytes(pcm_chunk, sample_rate_hz=self._sample_rate_hz)
                    data: dict[str, str] = {"model": self._model}
                    if self._language:
                        data["language"] = self._language
                    # B13: Only attach continuity prompt if this chunk belongs to the active topic/prompt generation!
                    chunk_in_active_topic = (
                        item.topic_epoch == self._active_topic_epoch
                        if (item.topic_epoch > 0 or self._active_topic_epoch > 0)
                        else item.prompt_gen == self._prompt_generation
                    )
                    if chunk_in_active_topic and self._last_transcript_tail:
                        data["prompt"] = self._last_transcript_tail[-80:]
                    try:
                        resp = await self._client().post(
                            self._endpoint_url,
                            headers=headers,
                            data=data,
                            files={"file": ("chunk.wav", wav_bytes, "audio/wav")},
                        )
                    except httpx.HTTPError as exc:
                        self._worker_failed = True
                        await self._event_queue.put(
                            ProviderRequestError(f"HTTP ASR transport failure: {type(exc).__name__}")
                        )
                        return
                    if resp.status_code >= 400:
                        self._worker_failed = True
                        await self._event_queue.put(
                            ProviderRequestError(f"HTTP ASR endpoint returned HTTP {resp.status_code}")
                        )
                        return
                    try:
                        payload = resp.json()
                    except ValueError:
                        self._worker_failed = True
                        await self._event_queue.put(
                            ProviderRequestError("HTTP ASR endpoint returned invalid JSON")
                        )
                        return
                    # Strictly validate OpenAI transcription schema before acknowledging audio (P0-06).
                    if not isinstance(payload, dict) or not isinstance(payload.get("text"), str):
                        self._worker_failed = True
                        await self._event_queue.put(
                            ProviderRequestError("HTTP ASR response missing required string 'text' field")
                        )
                        return
                    text = payload["text"].strip()
                    if not text:
                        # Valid empty silence response: emit ACK-only marker so gateway ACKs in event order.
                        if ack_seq > 0:
                            await self._event_queue.put(
                                AsrEvent(
                                    utterance_id="",
                                    text="",
                                    is_final=False,
                                    start_ms=start_ms,
                                    end_ms=end_ms,
                                    ack_seq=ack_seq,
                                    topic_epoch=item.topic_epoch,
                                    capture_start_wall_ms=item.capture_start_wall_ms,
                                    capture_end_wall_ms=item.capture_end_wall_ms,
                                    ambient_enabled=item.ambient_enabled,
                                    ambient_gen=item.ambient_gen,
                                    is_backfill=item.is_backfill,
                                )
                            )
                        continue
                    self._seq += 1
                    # B13: Never allow an older in-flight HTTP response to restore cleared prompt context!
                    still_in_active_topic = (
                        item.topic_epoch == self._active_topic_epoch
                        if (item.topic_epoch > 0 or self._active_topic_epoch > 0)
                        else item.prompt_gen == self._prompt_generation
                    )
                    if still_in_active_topic:
                        self._last_transcript_tail = (self._last_transcript_tail + text)[-120:]
                    await self._event_queue.put(
                        AsrEvent(
                            utterance_id=f"utt_{self._session_id}_{self._stream_id}_{self._seq}",
                            text=text,
                            is_final=True,
                            start_ms=start_ms,
                            end_ms=end_ms,
                            ack_seq=ack_seq,
                            topic_epoch=item.topic_epoch,
                            capture_start_wall_ms=item.capture_start_wall_ms,
                            capture_end_wall_ms=item.capture_end_wall_ms,
                            ambient_enabled=item.ambient_enabled,
                            ambient_gen=item.ambient_gen,
                            is_backfill=item.is_backfill,
                        )
                    )
                finally:
                    self._in_flight_chunks = max(0, self._in_flight_chunks - 1)
            await self._event_queue.put(None)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._worker_failed = True
            await self._event_queue.put(ProviderRequestError(f"HTTP ASR worker failed: {type(exc).__name__}"))

    async def _enqueue_chunk_safe(self, item: _QueuedAsrChunk | None) -> None:
        """Enqueue without deadlocking if the worker task has already terminated (P0-09)."""
        while True:
            if self._worker_failed or (self._worker_task is not None and self._worker_task.done()):
                if item is None:
                    return
                raise ProviderRequestError("HTTP ASR worker terminated before accepting chunk")
            try:
                self._chunk_queue.put_nowait(item)
                return
            except asyncio.QueueFull:
                await asyncio.sleep(0.01)

    def reset_prompt_context(self, new_topic_epoch: int = 0) -> None:
        """Advance topic/prompt generation and clear continuity tail so in-flight old-topic HTTP responses never restore it (B04/B13)."""
        self._prompt_generation += 1
        if new_topic_epoch > self._active_topic_epoch:
            self._active_topic_epoch = new_topic_epoch
        self._last_transcript_tail = ""

    def _cancel_idle_flush_timer(self) -> None:
        task = self._idle_flush_task
        self._idle_flush_task = None
        if task is not None and not task.done() and task is not asyncio.current_task():
            task.cancel()

    def _schedule_idle_flush_timer(self) -> None:
        self._cancel_idle_flush_timer()
        if self._closed or self._idle_flush_sec <= 0.0 or len(self._buffer) == 0:
            return
        self._idle_flush_task = asyncio.create_task(self._idle_flush_after_delay())

    def _consume_frame_bytes(self, consumed_bytes: int) -> tuple[int, int, int]:
        """Advance byte-aligned (seq, wall_start_ms, wall_end_ms) spans across smart splits & capture gaps (P0-8 / B28)."""
        remaining = max(0, consumed_bytes)
        fully_consumed_seq = self._last_acked_seq
        first_wall_start = 0
        last_wall_end = 0
        saw_wall = False
        while remaining > 0 and self._frame_spans:
            span_len, span_seq, w_start, w_end = self._frame_spans[0]
            if remaining >= span_len:
                remaining -= span_len
                self._frame_spans.popleft()
                if span_seq > fully_consumed_seq:
                    fully_consumed_seq = span_seq
                if w_end > 0 or w_start > 0:
                    if not saw_wall:
                        first_wall_start = w_start
                        saw_wall = True
                    last_wall_end = max(last_wall_end, w_end)
            else:
                if w_end > 0 or w_start > 0:
                    ratio = remaining / max(1, span_len)
                    split_wall = w_start + int(round((w_end - w_start) * ratio))
                    if not saw_wall:
                        first_wall_start = w_start
                        saw_wall = True
                    last_wall_end = max(last_wall_end, split_wall)
                    self._frame_spans[0] = (span_len - remaining, span_seq, split_wall, max(split_wall, w_end))
                else:
                    self._frame_spans[0] = (span_len - remaining, span_seq, 0, 0)
                remaining = 0
        if fully_consumed_seq > self._last_acked_seq:
            self._last_acked_seq = fully_consumed_seq
        return fully_consumed_seq, first_wall_start, max(first_wall_start, last_wall_end)

    def _pop_buffered_chunk(self, byte_count: int) -> _QueuedAsrChunk:
        """Atomically slice `byte_count` from `_buffer`, advance `_frame_spans`, and snapshot provenance (B01/B12/B14/B21/B28)."""
        take = min(max(0, byte_count), len(self._buffer))
        chunk = bytes(self._buffer[:take])
        del self._buffer[:take]
        ack_seq, w_start, w_end = self._consume_frame_bytes(len(chunk))
        chunk_dur_ms = int(len(chunk) / self._bytes_per_ms)
        start_ms = self._buffer_start_ms
        if len(self._buffer) == 0:
            end_ms = max(start_ms, int(self._total_bytes / self._bytes_per_ms))
        else:
            end_ms = start_ms + chunk_dur_ms
        self._buffer_start_ms = end_ms
        return _QueuedAsrChunk(
            pcm_chunk=chunk,
            start_ms=start_ms,
            end_ms=end_ms,
            ack_seq=ack_seq,
            topic_epoch=self._buffer_topic_epoch,
            capture_start_wall_ms=w_start,
            capture_end_wall_ms=w_end,
            ambient_enabled=self._buffer_ambient_enabled,
            ambient_gen=self._buffer_ambient_gen,
            prompt_gen=self._prompt_generation,
            is_backfill=self._buffer_is_backfill,
        )

    async def _idle_flush_after_delay(self) -> None:
        try:
            await asyncio.sleep(self._idle_flush_sec)
            while self._chunk_queue.full():
                if (
                    self._closed
                    or self._worker_failed
                    or (self._worker_task is not None and self._worker_task.done())
                ):
                    return
                await asyncio.sleep(0.01)
            if (
                self._closed
                or self._worker_failed
                or len(self._buffer) == 0
                or self._chunk_queue.full()
            ):
                return
            # Atomic non-yielding handoff: cancellation at any await above preserves _buffer & _seq_spans (B01/B06).
            self._chunk_queue.put_nowait(self._pop_buffered_chunk(len(self._buffer)))
        except asyncio.CancelledError:
            return

    async def send_audio(
        self,
        pcm_bytes: bytes,
        *,
        audio_seq: int = 0,
        topic_epoch: int = 0,
        capture_wall_ms: int = 0,
        ambient_enabled: bool | None = None,
        ambient_gen: int = 0,
        is_backfill: bool = False,
    ) -> None:
        if self._closed or not pcm_bytes:
            return
        if self._worker_failed or (self._worker_task is not None and self._worker_task.done()):
            raise ProviderRequestError("HTTP ASR worker already failed")
        self._cancel_idle_flush_timer()
        if topic_epoch > self._active_topic_epoch:
            self._active_topic_epoch = topic_epoch
            self._last_transcript_tail = ""
        # B12/B21/Slice3: Never merge audio across topic_epoch, ambient_mode, or backfill/live boundaries into one HTTP request!
        if len(self._buffer) > 0 and (
            topic_epoch != self._buffer_topic_epoch
            or ambient_enabled != self._buffer_ambient_enabled
            or ambient_gen != self._buffer_ambient_gen
            or bool(is_backfill) != bool(self._buffer_is_backfill)
        ):
            await self._enqueue_chunk_safe(self._pop_buffered_chunk(len(self._buffer)))

        frame_dur_ms = max(1, int(round(len(pcm_bytes) / self._bytes_per_ms)))
        if not self._buffer:
            self._buffer_start_ms = int(self._total_bytes / self._bytes_per_ms)
            self._buffer_topic_epoch = topic_epoch
            self._buffer_ambient_enabled = ambient_enabled
            self._buffer_ambient_gen = ambient_gen
            self._buffer_is_backfill = bool(is_backfill)

        frame_w_end = max(0, capture_wall_ms)
        frame_w_start = max(0, frame_w_end - frame_dur_ms) if frame_w_end > 0 else 0
        self._buffer.extend(pcm_bytes)
        self._frame_spans.append((len(pcm_bytes), max(0, audio_seq), frame_w_start, frame_w_end))
        self._total_bytes += len(pcm_bytes)
        if audio_seq > self._buffer_max_seq:
            self._buffer_max_seq = audio_seq
        while len(self._buffer) >= self._chunk_bytes:
            split_at = _find_smart_split_offset(
                self._buffer,
                min_bytes=self._chunk_bytes,
                max_bytes=self._max_chunk_bytes,
                bytes_per_ms=self._bytes_per_ms,
            )
            if split_at is None or split_at <= 0:
                break
            await self._enqueue_chunk_safe(self._pop_buffered_chunk(split_at))
        if len(self._buffer) > 0:
            self._schedule_idle_flush_timer()

    async def finish(self) -> None:
        if self._closed:
            return
        self._cancel_idle_flush_timer()
        # Never silently discard short trailing audio (P0-06): transcribe any non-empty tail.
        if len(self._buffer) > 0:
            await self._enqueue_chunk_safe(self._pop_buffered_chunk(len(self._buffer)))
        await self._enqueue_chunk_safe(None)

    async def events(self) -> AsyncIterator[AsrEvent]:
        while True:
            item = await self._event_queue.get()
            if item is None:
                break
            if isinstance(item, Exception):
                raise item
            yield item

    async def close(self) -> None:
        self._closed = True
        self._cancel_idle_flush_timer()
        if self._worker_task and not self._worker_task.done():
            self._worker_task.cancel()
            try:
                await self._worker_task
            except asyncio.CancelledError:
                pass
        self._worker_task = None
        if self._owned_client is not None:
            await self._owned_client.aclose()
            self._owned_client = None
        # R2-P2-06: Never deadlock teardown if the bounded event queue is full and consumer is cancelled.
        while True:
            try:
                self._event_queue.put_nowait(None)
                break
            except asyncio.QueueFull:
                try:
                    self._event_queue.get_nowait()
                except asyncio.QueueEmpty:
                    break


class OpenAITranscriptionsAsrProvider:
    def __init__(
        self,
        http_url: str,
        api_key: str,
        model: str,
        chunk_ms: int = 2000,
        idle_flush_ms: int = 650,
        language: str = "zh",
        http_client: httpx.AsyncClient | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._endpoint_url = normalize_transcriptions_url(http_url)
        self._api_key = api_key.strip()
        self._model = model
        self._chunk_ms = chunk_ms
        self._idle_flush_ms = idle_flush_ms
        self._language = language
        self._http_client = http_client
        self._transport = transport

    async def open_stream(
        self, session_id: str, sample_rate_hz: int = 16000
    ) -> AsrStream:
        stream = OpenAITranscriptionsAsrStream(
            endpoint_url=self._endpoint_url,
            api_key=self._api_key,
            model=self._model,
            session_id=session_id,
            sample_rate_hz=sample_rate_hz,
            chunk_ms=self._chunk_ms,
            idle_flush_ms=self._idle_flush_ms,
            language=self._language,
            http_client=self._http_client,
            transport=self._transport,
        )
        await stream.start()
        return stream


class MockAsrStream:
    """Offline deterministic ASR stream with globally unique per-stream utterance IDs."""

    def __init__(self, session_id: str, sample_rate_hz: int = 16000) -> None:
        self._session_id = session_id
        self._stream_id = uuid.uuid4().hex[:8]
        self._bytes_per_ms = (sample_rate_hz * 2) / 1000.0
        self._total_bytes = 0
        self._last_emit_bytes = 0
        self._seq = 0
        self._queue: asyncio.Queue[AsrEvent | None] = asyncio.Queue()

    async def send_audio(self, pcm_bytes: bytes) -> None:
        self._total_bytes += len(pcm_bytes)
        chunk_threshold = int(self._bytes_per_ms * 3000)
        if (self._total_bytes - self._last_emit_bytes) >= chunk_threshold:
            start_ms = int(self._last_emit_bytes / self._bytes_per_ms)
            end_ms = int(self._total_bytes / self._bytes_per_ms)
            self._last_emit_bytes = self._total_bytes
            self._seq += 1
            await self._queue.put(
                AsrEvent(
                    utterance_id=f"utt_{self._session_id}_{self._stream_id}_{self._seq}",
                    text=f"[mock-segment-{self._seq}] 客户询问交付周期、报价边界与合规能力",
                    is_final=True,
                    start_ms=start_ms,
                    end_ms=end_ms,
                )
            )

    async def finish(self) -> None:
        if self._total_bytes > self._last_emit_bytes:
            start_ms = int(self._last_emit_bytes / self._bytes_per_ms)
            end_ms = int(self._total_bytes / self._bytes_per_ms)
            self._seq += 1
            await self._queue.put(
                AsrEvent(
                    utterance_id=f"utt_{self._session_id}_{self._stream_id}_{self._seq}",
                    text=f"[mock-segment-{self._seq}] 确认下周沟通细节与试用范围",
                    is_final=True,
                    start_ms=start_ms,
                    end_ms=end_ms,
                )
            )
        await self._queue.put(None)

    async def events(self) -> AsyncIterator[AsrEvent]:
        while True:
            item = await self._queue.get()
            if item is None:
                break
            yield item

    async def close(self) -> None:
        await self._queue.put(None)


class MockAsrProvider:
    async def open_stream(
        self, session_id: str, sample_rate_hz: int = 16000
    ) -> AsrStream:
        return MockAsrStream(session_id=session_id, sample_rate_hz=sample_rate_hz)


class MockLlmProvider:
    """Offline deterministic fast LLM provider for local dev and replay validation."""

    async def stream_merged_gate_and_cue(
        self, request: CueGenerationRequest
    ) -> AsyncIterator[LlmCueChunk]:
        await asyncio.sleep(0.015)
        yield LlmCueChunk(
            delta="先明确边界：只承诺已验证能力，不口头特批价格或加急。\n",
            should_cue=True,
            topic_key="commercial_boundary_check",
            category="requirement_probe",
            priority=85,
        )
        await asyncio.sleep(0.01)
        yield LlmCueChunk(
            delta="追问：对方当前最核心的验收指标和上线时间是什么？",
            done=True,
        )
