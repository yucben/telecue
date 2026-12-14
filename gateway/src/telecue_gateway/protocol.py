from __future__ import annotations

import struct
from dataclasses import dataclass
from typing import Literal

AudioTrack = Literal["mic", "playback"]

V2_AUDIO_MAGIC = b"TCQ2"
V2_AUDIO_HEADER_STRUCT = struct.Struct(">4sIQI")
V2_AUDIO_HEADER_SIZE = V2_AUDIO_HEADER_STRUCT.size  # 20 bytes

V3_AUDIO_MAGIC = b"TCQ3"
V3_AUDIO_HEADER_STRUCT = struct.Struct(">4sIQIBQ")
V3_AUDIO_HEADER_SIZE = V3_AUDIO_HEADER_STRUCT.size  # 29 bytes

TRACK_ID_MIC = 1
TRACK_ID_PLAYBACK = 2
TRACK_FLAG_BACKFILL = 0x80


@dataclass(frozen=True)
class DecodedAudioFrame:
    is_v2: bool
    stream_epoch: int
    audio_seq: int
    sample_count: int
    pcm_bytes: bytes
    track: AudioTrack = "mic"
    capture_wall_ms: int = 0
    frame_version: int = 1
    is_backfill: bool = False


def encode_v2_audio_frame(stream_epoch: int, audio_seq: int, pcm_bytes: bytes) -> bytes:
    """Encode a 20-byte big-endian TCQ2 header followed by raw 16-bit mono PCM."""
    sample_count = len(pcm_bytes) // 2
    header = V2_AUDIO_HEADER_STRUCT.pack(
        V2_AUDIO_MAGIC,
        max(0, stream_epoch),
        max(0, audio_seq),
        sample_count,
    )
    return header + pcm_bytes


def encode_v3_audio_frame(
    stream_epoch: int,
    audio_seq: int,
    pcm_bytes: bytes,
    *,
    track: AudioTrack = "mic",
    capture_wall_ms: int = 0,
    is_backfill: bool = False,
) -> bytes:
    """Encode a 29-byte big-endian TCQ3 header (dual-track + backfill bit + wall-clock timestamp) followed by PCM16."""
    sample_count = len(pcm_bytes) // 2
    track_id = TRACK_ID_PLAYBACK if track == "playback" else TRACK_ID_MIC
    if is_backfill:
        track_id |= TRACK_FLAG_BACKFILL
    header = V3_AUDIO_HEADER_STRUCT.pack(
        V3_AUDIO_MAGIC,
        max(0, stream_epoch),
        max(0, audio_seq),
        sample_count,
        track_id,
        max(0, capture_wall_ms),
    )
    return header + pcm_bytes


def parse_binary_audio_frame(
    raw: bytes,
    *,
    negotiated_v2: bool = True,
    negotiated_version: int | None = None,
) -> DecodedAudioFrame:
    """Decode a sequenced binary audio frame matching the negotiated protocol version (1, 2, or 3)."""
    eff_ver = negotiated_version if negotiated_version is not None else (3 if negotiated_v2 else 1)
    if eff_ver >= 2:
        if len(raw) >= 4 and raw[:4] == V3_AUDIO_MAGIC:
            if eff_ver < 3:
                raise ValueError("TCQ3 frame received on protocol_version < 3 connection")
            if len(raw) < V3_AUDIO_HEADER_SIZE:
                raise ValueError("Truncated v3 TCQ3 frame header")
            _magic, stream_epoch, audio_seq, sample_count, raw_track_id, capture_wall_ms = (
                V3_AUDIO_HEADER_STRUCT.unpack_from(raw, 0)
            )
            is_backfill = bool(raw_track_id & TRACK_FLAG_BACKFILL)
            track_id = raw_track_id & ~TRACK_FLAG_BACKFILL
            if track_id not in (TRACK_ID_MIC, TRACK_ID_PLAYBACK):
                raise ValueError(f"Unsupported TCQ3 track_id: {raw_track_id}")
            pcm = raw[V3_AUDIO_HEADER_SIZE:]
            if sample_count <= 0 or len(pcm) != sample_count * 2:
                raise ValueError("Invalid v3 audio frame: PCM byte length does not match declared sample_count")
            track: AudioTrack = "playback" if track_id == TRACK_ID_PLAYBACK else "mic"
            return DecodedAudioFrame(
                is_v2=True,
                stream_epoch=stream_epoch,
                audio_seq=audio_seq,
                sample_count=sample_count,
                pcm_bytes=pcm,
                track=track,
                capture_wall_ms=capture_wall_ms,
                frame_version=3,
                is_backfill=is_backfill,
            )

        if len(raw) < V2_AUDIO_HEADER_SIZE or raw[:4] != V2_AUDIO_MAGIC:
            raise ValueError("Negotiated v2/v3 protocol requires a valid TCQ2 or TCQ3 frame header")
        _magic, stream_epoch, audio_seq, sample_count = V2_AUDIO_HEADER_STRUCT.unpack_from(raw, 0)
        pcm = raw[V2_AUDIO_HEADER_SIZE:]
        if sample_count <= 0 or len(pcm) != sample_count * 2:
            raise ValueError("Invalid v2 audio frame: PCM byte length does not match declared sample_count")
        return DecodedAudioFrame(
            is_v2=True,
            stream_epoch=stream_epoch,
            audio_seq=audio_seq,
            sample_count=sample_count,
            pcm_bytes=pcm,
            track="mic",
            capture_wall_ms=0,
            frame_version=2,
        )
    if len(raw) >= V3_AUDIO_HEADER_SIZE and raw[:4] == V3_AUDIO_MAGIC:
        _m3, _ep3, _sq3, sc3, tid3, _cw3 = V3_AUDIO_HEADER_STRUCT.unpack_from(raw, 0)
        if (tid3 & ~TRACK_FLAG_BACKFILL) in (TRACK_ID_MIC, TRACK_ID_PLAYBACK) and sc3 > 0 and (len(raw) - V3_AUDIO_HEADER_SIZE) == sc3 * 2:
            raise ValueError("TCQ3 frame received on protocol_version 1 connection")
    if len(raw) >= V2_AUDIO_HEADER_SIZE and raw[:4] == V2_AUDIO_MAGIC:
        _m2, ep2, sq2, sc2 = V2_AUDIO_HEADER_STRUCT.unpack_from(raw, 0)
        if ep2 >= 0 and sq2 > 0 and sc2 > 0 and (len(raw) - V2_AUDIO_HEADER_SIZE) == sc2 * 2:
            raise ValueError("TCQ2 frame received on protocol_version 1 connection")
    return DecodedAudioFrame(
        is_v2=False,
        stream_epoch=0,
        audio_seq=0,
        sample_count=len(raw) // 2,
        pcm_bytes=raw,
        track="mic",
        capture_wall_ms=0,
        frame_version=1,
    )
