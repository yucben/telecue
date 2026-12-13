from __future__ import annotations

import io
import wave

import httpx
import pytest

from telecue_gateway.providers import (
    OpenAITranscriptionsAsrProvider,
    ProviderConfigError,
    ProviderRequestError,
    normalize_transcriptions_url,
    pcm16_to_wav_bytes,
)


def test_pcm16_to_wav_bytes_produces_valid_16k_mono_wav() -> None:
    pcm = b"\x01\x02" * 1600  # 100ms at 16kHz
    wav_data = pcm16_to_wav_bytes(pcm, sample_rate_hz=16000)
    with wave.open(io.BytesIO(wav_data), "rb") as wf:
        assert wf.getnchannels() == 1
        assert wf.getsampwidth() == 2
        assert wf.getframerate() == 16000
        assert wf.getnframes() == 1600


def test_normalize_transcriptions_url_handles_base_and_full_endpoint() -> None:
    assert (
        normalize_transcriptions_url("http://127.0.0.1:3425/v1")
        == "http://127.0.0.1:3425/v1/audio/transcriptions"
    )
    assert (
        normalize_transcriptions_url("http://127.0.0.1:3425/v1/audio/transcriptions/")
        == "http://127.0.0.1:3425/v1/audio/transcriptions"
    )
    with pytest.raises(ProviderConfigError):
        normalize_transcriptions_url("")


@pytest.mark.asyncio
async def test_openai_transcriptions_asr_chunks_skips_empty_and_flushes_tail() -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        assert request.url.path.endswith("/audio/transcriptions")
        assert request.headers.get("authorization") == "Bearer test-key"
        # First chunk silent/empty, second and third emit transcripts.
        if calls == 1:
            return httpx.Response(200, json={"text": "   "})
        return httpx.Response(200, json={"text": f"识别句 {calls}"})

    provider = OpenAITranscriptionsAsrProvider(
        http_url="http://127.0.0.1:3425/v1",
        api_key="test-key",
        model="workbuddy/workbuddy-transcribe",
        chunk_ms=500,
        transport=httpx.MockTransport(handler),
    )
    stream = await provider.open_stream(session_id="sess_http_1", sample_rate_hz=16000)
    # 500ms = 16000 bytes; send 1250ms total -> 2 full chunks + 250ms tail
    await stream.send_audio(b"\x00\x00" * 20000)
    await stream.finish()

    events = [ev async for ev in stream.events()]
    await stream.close()

    assert calls == 3
    assert len(events) == 2
    assert events[0].text == "识别句 2"
    assert events[0].start_ms == 500
    assert events[0].end_ms == 1000
    assert events[1].text == "识别句 3"
    assert events[1].start_ms == 1000
    assert events[1].end_ms == 1250


@pytest.mark.asyncio
async def test_openai_transcriptions_asr_surfaces_http_error() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(502, json={"error": "upstream down"})

    provider = OpenAITranscriptionsAsrProvider(
        http_url="http://127.0.0.1:3425/v1",
        api_key="test-key",
        model="workbuddy/workbuddy-transcribe",
        chunk_ms=500,
        transport=httpx.MockTransport(handler),
    )
    stream = await provider.open_stream(session_id="sess_http_err", sample_rate_hz=16000)
    await stream.send_audio(b"\x01\x00" * 8000)
    await stream.finish()

    with pytest.raises(ProviderRequestError, match="HTTP 502"):
        async for _ in stream.events():
            pass
    await stream.close()


@pytest.mark.asyncio
async def test_openai_transcriptions_asr_idle_flushes_short_utterance_without_finish() -> None:
    import asyncio

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"text": "短句实时出字"})

    provider = OpenAITranscriptionsAsrProvider(
        http_url="http://127.0.0.1:3425/v1",
        api_key="test-key",
        model="workbuddy/workbuddy-transcribe",
        chunk_ms=2000,
        idle_flush_ms=60,
        transport=httpx.MockTransport(handler),
    )
    stream = await provider.open_stream(session_id="sess_http_idle", sample_rate_hz=16000)
    # Send 600ms (19200 bytes) < 2000ms chunk_ms, and do NOT call finish() yet.
    await stream.send_audio(b"\x01\x00" * 9600, audio_seq=7)

    first_event = await asyncio.wait_for(stream.events().__anext__(), timeout=2.0)
    await stream.finish()
    await stream.close()

    assert first_event.text == "短句实时出字"
    assert first_event.is_final is True
    assert first_event.ack_seq == 7
