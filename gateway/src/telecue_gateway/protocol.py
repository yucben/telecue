from __future__ import annotations

import struct
from dataclasses import dataclass

V2_AUDIO_MAGIC = b"TCQ2"
V2_AUDIO_HEADER_STRUCT = struct.Struct(">4sIQI")
V2_AUDIO_HEADER_SIZE = V2_AUDIO_HEADER_STRUCT.size  # 20 bytes


@dataclass(frozen=True)
class DecodedAudioFrame:
    is_v2: bool
    stream_epoch: int
    audio_seq: int
    sample_count: int
    pcm_bytes: bytes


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


def parse_binary_audio_frame(raw: bytes, *, negotiated_v2: bool = True) -> DecodedAudioFrame:
    """Decode a v2 sequenced binary audio frame ONLY when protocol_version >= 2 was negotiated (P1-01).

    In v2 mode, unframed or truncated payloads raise ValueError rather than falling back silently.
    """
    if negotiated_v2:
        if len(raw) < V2_AUDIO_HEADER_SIZE or raw[:4] != V2_AUDIO_MAGIC:
            raise ValueError("Negotiated v2 protocol requires a valid 20-byte TCQ2 frame header")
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
        )
    return DecodedAudioFrame(
        is_v2=False,
        stream_epoch=0,
        audio_seq=0,
        sample_count=len(raw) // 2,
        pcm_bytes=raw,
    )
