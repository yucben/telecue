from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

import av

TARGET_SAMPLE_RATE = 16000
BYTES_PER_SAMPLE = 2  # 16-bit signed little-endian mono PCM


@dataclass(frozen=True)
class DecodedAudioSummary:
    source_name: str
    sample_rate_hz: int
    total_bytes: int
    duration_ms: int
    frame_count: int


def _extract_valid_pcm_bytes(resampled: av.AudioFrame) -> bytes:
    """Extract only valid mono s16le PCM bytes, stripping FFmpeg SIMD plane stride padding."""
    expected_bytes = resampled.samples * BYTES_PER_SAMPLE
    if expected_bytes <= 0:
        return b""
    plane_bytes = bytes(resampled.planes[0])
    return plane_bytes[:expected_bytes]


def iter_pcm16_frames(
    audio_path: Path,
    *,
    start_sec: float = 0.0,
    duration_sec: float | None = None,
    frame_ms: int = 100,
) -> Iterator[bytes]:
    """Decode local audio (.m4a/.wav/.mp3) to 16 kHz mono s16le PCM frames using PyAV."""
    if not audio_path.exists():
        raise FileNotFoundError(f"Audio file not found: {audio_path}")
    if start_sec < 0:
        raise ValueError("start_sec must be >= 0")
    if duration_sec is not None and duration_sec <= 0:
        raise ValueError("duration_sec must be > 0")
    if frame_ms <= 0:
        raise ValueError("frame_ms must be > 0")

    frame_byte_size = int((TARGET_SAMPLE_RATE * BYTES_PER_SAMPLE * frame_ms) / 1000)
    skip_bytes = int(start_sec * TARGET_SAMPLE_RATE * BYTES_PER_SAMPLE)
    max_emit_bytes = (
        int(duration_sec * TARGET_SAMPLE_RATE * BYTES_PER_SAMPLE)
        if duration_sec is not None
        else None
    )

    resampler = av.AudioResampler(
        format="s16",
        layout="mono",
        rate=TARGET_SAMPLE_RATE,
    )

    emitted_bytes = 0
    seen_bytes = 0
    buffer = bytearray()

    with av.open(str(audio_path)) as container:
        audio_streams = [s for s in container.streams if s.type == "audio"]
        if not audio_streams:
            raise ValueError(f"No audio stream found in {audio_path.name}")
        stream = audio_streams[0]

        if start_sec > 0 and stream.time_base is not None:
            try:
                seek_pts = int(start_sec / float(stream.time_base))
                container.seek(seek_pts, stream=stream, backward=True, any_frame=False)
                skip_bytes = 0
            except (av.FFmpegError, ValueError, RuntimeError):
                pass

        for packet in container.demux(stream):
            for frame in packet.decode():
                if start_sec > 0 and frame.pts is not None and stream.time_base is not None:
                    frame_start_sec = float(frame.pts * stream.time_base)
                    if frame_start_sec + (frame.samples / max(frame.sample_rate, 1)) < start_sec:
                        continue
                for resampled in resampler.resample(frame):
                    raw = _extract_valid_pcm_bytes(resampled)
                    if not raw:
                        continue
                    if skip_bytes > 0:
                        if seen_bytes + len(raw) <= skip_bytes:
                            seen_bytes += len(raw)
                            continue
                        offset = max(0, skip_bytes - seen_bytes)
                        seen_bytes += len(raw)
                        raw = raw[offset:]

                    if max_emit_bytes is not None:
                        remaining = max_emit_bytes - emitted_bytes - len(buffer)
                        if remaining <= 0:
                            break
                        if len(raw) > remaining:
                            raw = raw[:remaining]

                    buffer.extend(raw)
                    while len(buffer) >= frame_byte_size:
                        chunk = bytes(buffer[:frame_byte_size])
                        del buffer[:frame_byte_size]
                        emitted_bytes += len(chunk)
                        yield chunk

                if max_emit_bytes is not None and emitted_bytes + len(buffer) >= max_emit_bytes:
                    break
            if max_emit_bytes is not None and emitted_bytes + len(buffer) >= max_emit_bytes:
                break

        # Flush resampler tail
        for resampled in resampler.resample(None):
            raw = _extract_valid_pcm_bytes(resampled)
            if not raw:
                continue
            if max_emit_bytes is not None:
                remaining = max_emit_bytes - emitted_bytes - len(buffer)
                if remaining <= 0:
                    break
                raw = raw[:remaining]
            buffer.extend(raw)

    if buffer:
        yield bytes(buffer)


def decode_audio_slice(
    audio_path: Path,
    *,
    start_sec: float = 0.0,
    duration_sec: float | None = None,
    frame_ms: int = 100,
) -> tuple[list[bytes], DecodedAudioSummary]:
    frames = list(
        iter_pcm16_frames(
            audio_path,
            start_sec=start_sec,
            duration_sec=duration_sec,
            frame_ms=frame_ms,
        )
    )
    total_bytes = sum(len(f) for f in frames)
    duration_ms = int((total_bytes / (TARGET_SAMPLE_RATE * BYTES_PER_SAMPLE)) * 1000)
    summary = DecodedAudioSummary(
        source_name=audio_path.name,
        sample_rate_hz=TARGET_SAMPLE_RATE,
        total_bytes=total_bytes,
        duration_ms=duration_ms,
        frame_count=len(frames),
    )
    return frames, summary
