from __future__ import annotations

import asyncio
from collections import deque
import math
from pathlib import Path
import re
import threading
from typing import Any, Protocol

import numpy as np

from telecue_gateway.domain import SpeakerRole

LOGMEL_PROSODY_MODEL_ID = "logmel-prosody-v3"
LEGACY_SPECTRAL16_MODEL_ID = "spectral-v1"

_WAKE_ANCHOR_RE = re.compile(r"(?:telecue|第二大脑|记忆小助手)", re.IGNORECASE)

_LEGACY_PROBE_FREQS_HZ = np.array(
    [
        120.0,
        180.0,
        250.0,
        350.0,
        500.0,
        700.0,
        950.0,
        1250.0,
        1600.0,
        2000.0,
        2500.0,
        3100.0,
        3800.0,
        4600.0,
        5600.0,
    ],
    dtype=np.float64,
)


def _hz_to_mel(hz: float) -> float:
    return 2595.0 * math.log10(1.0 + hz / 700.0)


def _mel_to_hz(mel: float) -> float:
    return 700.0 * (10.0 ** (mel / 2595.0) - 1.0)


def build_mel_filterbank(
    *,
    num_bands: int = 24,
    fft_size: int = 512,
    sample_rate_hz: int = 16000,
    f_min_hz: float = 80.0,
    f_max_hz: float = 7600.0,
) -> np.ndarray:
    """Build deterministic triangular Mel filterbank matrix of shape (num_bands, fft_size // 2 + 1)."""
    num_bins = fft_size // 2 + 1
    mel_min = _hz_to_mel(f_min_hz)
    mel_max = _hz_to_mel(min(f_max_hz, sample_rate_hz / 2.0))
    mel_points = np.linspace(mel_min, mel_max, num_bands + 2, dtype=np.float64)
    hz_points = np.array([_mel_to_hz(float(m)) for m in mel_points], dtype=np.float64)
    bin_freqs = np.linspace(0.0, sample_rate_hz / 2.0, num_bins, dtype=np.float64)

    fb = np.zeros((num_bands, num_bins), dtype=np.float64)
    for m in range(num_bands):
        left = hz_points[m]
        center = hz_points[m + 1]
        right = hz_points[m + 2]
        up_slope = (bin_freqs - left) / max(center - left, 1e-6)
        down_slope = (right - bin_freqs) / max(right - center, 1e-6)
        fb[m] = np.maximum(0.0, np.minimum(up_slope, down_slope))
    return fb


_MEL24_FB_16K = build_mel_filterbank(num_bands=24, fft_size=512, sample_rate_hz=16000)
_HANN_512 = 0.5 - 0.5 * np.cos(2.0 * math.pi * np.arange(512, dtype=np.float64) / 512.0)
_BIN_FREQS_16K = np.linspace(0.0, 8000.0, 257, dtype=np.float64)


def cosine_similarity(a: list[float] | np.ndarray, b: list[float] | np.ndarray) -> float:
    va = np.asarray(a, dtype=np.float64)
    vb = np.asarray(b, dtype=np.float64)
    if va.ndim != 1 or vb.ndim != 1 or va.size == 0 or va.size != vb.size:
        return 0.0
    denom = float(np.linalg.norm(va) * np.linalg.norm(vb))
    if denom <= 1e-8 or not math.isfinite(denom):
        return 0.0
    sim = float(np.dot(va, vb) / denom)
    return max(-1.0, min(1.0, sim))


def extract_legacy_spectral16_embedding(
    pcm_bytes: bytes,
    sample_rate_hz: int = 16000,
    min_signal_rms: float = 0.005,
) -> list[float] | None:
    """Server-side mirror of V1 Android 16-dim `spectral-v1` embedding for backward compatibility."""
    sample_count = len(pcm_bytes) // 2
    if sample_count < 16:
        return None
    samples = np.frombuffer(pcm_bytes[: sample_count * 2], dtype="<i2").astype(np.float64) / 32768.0
    rms = float(np.sqrt(np.mean(samples * samples)))
    if rms < min_signal_rms:
        return None

    sign_changes = int(np.sum((samples[:-1] >= 0.0) != (samples[1:] >= 0.0)))
    window_len = min(sample_count, 1024)
    max_windows = 12
    window_count = min(max_windows, max(1, sample_count // window_len))
    stride = ((sample_count - window_len) // (window_count - 1)) if window_count > 1 else 0

    n_idx = np.arange(window_len, dtype=np.float64)
    omegas = (2.0 * math.pi * _LEGACY_PROBE_FREQS_HZ[:, None]) / float(sample_rate_hz)
    cos_mat = np.cos(omegas * n_idx[None, :])
    sin_mat = np.sin(omegas * n_idx[None, :])

    raw = np.zeros(16, dtype=np.float64)
    for w in range(window_count):
        offset = w * stride
        seg = samples[offset : offset + window_len]
        real = cos_mat @ seg
        imag = sin_mat @ seg
        raw[:15] += (np.sqrt(real * real + imag * imag) / float(window_len)) / float(window_count)
    raw[15] = min(1.0, max(0.0, sign_changes / float(sample_count)))
    norm = float(np.linalg.norm(raw))
    if norm <= 1e-6:
        return None
    return [round(float(abs(x) / norm), 6) for x in raw]


class SpeakerEmbeddingBackend(Protocol):
    @property
    def model_id(self) -> str: ...

    @property
    def embedding_dim(self) -> int: ...

    def extract_embedding(
        self,
        pcm_bytes: bytes,
        sample_rate_hz: int = 16000,
    ) -> list[float] | None: ...


class AcousticLogMelSpeakerExtractor:
    """Fast 40-dim CMN Log-Mel + F0/Harmonic speaker embedding aligned between Gateway and Android."""

    model_id: str = LOGMEL_PROSODY_MODEL_ID
    embedding_dim: int = 40

    def __init__(self, min_signal_rms: float = 0.005) -> None:
        self._min_signal_rms = min_signal_rms

    def extract_embedding(
        self,
        pcm_bytes: bytes,
        sample_rate_hz: int = 16000,
    ) -> list[float] | None:
        sample_count = len(pcm_bytes) // 2
        if sample_count < 512:
            return None
        raw_samples = (
            np.frombuffer(pcm_bytes[: sample_count * 2], dtype="<i2").astype(np.float64) / 32768.0
        )
        overall_rms = float(np.sqrt(np.mean(raw_samples * raw_samples)))
        if overall_rms < self._min_signal_rms:
            return None

        pre = np.empty_like(raw_samples)
        pre[0] = raw_samples[0]
        pre[1:] = raw_samples[1:] - 0.97 * raw_samples[:-1]

        frame_len = 512
        base_hop = max(1, int(round(sample_rate_hz * 0.010)))
        max_frames = 160
        total_span = sample_count - frame_len
        if total_span <= 0:
            starts = np.array([0], dtype=np.int64)
        else:
            est_count = total_span // base_hop + 1
            if est_count <= max_frames:
                starts = np.arange(0, total_span + 1, base_hop, dtype=np.int64)
            else:
                starts = np.linspace(0, total_span, max_frames, dtype=np.int64)

        raw_frames = np.stack([raw_samples[s : s + frame_len] for s in starts], axis=0)
        pre_frames = np.stack([pre[s : s + frame_len] for s in starts], axis=0)

        frame_rms = np.sqrt(np.mean(raw_frames * raw_frames, axis=1))
        max_rms = float(np.max(frame_rms))
        active_thresh = max(self._min_signal_rms, 0.18 * max_rms)
        active_mask = frame_rms >= active_thresh
        if int(np.sum(active_mask)) < 3:
            return None

        active_raw = raw_frames[active_mask]
        active_pre = pre_frames[active_mask]
        active_rms = frame_rms[active_mask]

        win = (
            _HANN_512
            if frame_len == 512
            else (0.5 - 0.5 * np.cos(2.0 * math.pi * np.arange(frame_len) / frame_len))
        )
        fb = (
            _MEL24_FB_16K
            if sample_rate_hz == 16000
            else build_mel_filterbank(num_bands=24, fft_size=frame_len, sample_rate_hz=sample_rate_hz)
        )
        bin_freqs = (
            _BIN_FREQS_16K
            if sample_rate_hz == 16000
            else np.linspace(0.0, sample_rate_hz / 2.0, frame_len // 2 + 1, dtype=np.float64)
        )

        spec = np.fft.rfft(active_pre * win[None, :], n=frame_len, axis=1)
        power = (spec.real * spec.real + spec.imag * spec.imag) / float(frame_len)
        mel_energy = power @ fb.T
        log_mel = np.log(mel_energy + 1e-10)

        band_mean = np.mean(log_mel, axis=0)
        cmn = (band_mean - float(np.mean(band_mean))) * 0.5

        band_std = np.std(log_mel, axis=0)
        grouped_std = np.array(
            [float(np.mean(band_std[g * 3 : (g + 1) * 3])) * 0.35 for g in range(8)],
            dtype=np.float64,
        )

        # Pitch / F0 autocorrelation over strongly voiced frames in [75 Hz, 400 Hz].
        min_lag = max(8, int(math.floor(sample_rate_hz / 400.0)))
        max_lag = min(frame_len - 16, int(math.ceil(sample_rate_hz / 75.0)))
        pitch_thresh = max(self._min_signal_rms * 1.5, 0.25 * max_rms)
        voiced_candidates = active_raw[active_rms >= pitch_thresh]
        if voiced_candidates.shape[0] == 0:
            voiced_candidates = active_raw

        f0_values: list[float] = []
        rmax_values: list[float] = []
        for row in voiced_candidates[:64]:
            xw = row * win
            best_r = 0.0
            best_lag = 0
            # Vectorized lag correlation via FFT autocorrelation for exact normalized lag peaks
            energy_prefix = np.cumsum(xw * xw)
            total_e = float(energy_prefix[-1])
            if total_e <= 1e-9:
                continue
            pad_fft = np.fft.rfft(xw, n=frame_len * 2)
            acf_full = np.fft.irfft(pad_fft * np.conj(pad_fft), n=frame_len * 2)[:frame_len]
            lags = np.arange(min_lag, max_lag + 1, dtype=np.int64)
            e0 = energy_prefix[frame_len - 1 - lags]
            e1 = total_e - energy_prefix[lags - 1]
            denom = np.sqrt(np.maximum(0.0, e0 * e1)) + 1e-8
            r_vals = acf_full[lags] / denom
            idx = int(np.argmax(r_vals))
            best_r = float(r_vals[idx])
            best_lag = int(lags[idx])
            rmax_values.append(max(0.0, min(1.0, best_r)))
            if best_r >= 0.32 and best_lag > 0:
                f0_values.append(float(sample_rate_hz) / float(best_lag))

        if f0_values:
            f0_arr = np.array(f0_values, dtype=np.float64)
            mean_f0 = float(np.mean(f0_arr))
            log_f0_norm = (math.log(max(65.0, min(420.0, mean_f0)) / 65.0) / math.log(420.0 / 65.0)) * 1.6 - 0.8
            f0_cv = min(0.8, float(np.std(f0_arr)) / max(mean_f0, 1.0))
        else:
            log_f0_norm = 0.0
            f0_cv = 0.0

        mean_harm = (float(np.mean(rmax_values)) - 0.5) if rmax_values else -0.2
        voiced_ratio = (len(f0_values) / float(max(1, len(voiced_candidates[:64])))) - 0.5

        power_sum = np.sum(power, axis=1) + 1e-10
        centroids = (power @ bin_freqs) / power_sum
        mean_centroid_norm = (float(np.mean(centroids)) - 1800.0) / 1800.0

        cum_power = np.cumsum(power, axis=1)
        rolloff_targets = 0.85 * power_sum[:, None]
        rolloff_bins = np.argmax(cum_power >= rolloff_targets, axis=1)
        mean_rolloff_norm = (float(np.mean(bin_freqs[rolloff_bins])) - 3400.0) / 2500.0

        spectral_tilt = float(np.mean(band_mean[:8]) - np.mean(band_mean[16:24])) * 0.25
        formant_balance = float(np.mean(band_mean[8:16]) - np.mean(band_mean[:8])) * 0.25

        prosody = np.array(
            [
                log_f0_norm,
                f0_cv,
                mean_harm,
                voiced_ratio,
                max(-1.2, min(1.2, mean_centroid_norm)) * 0.45,
                max(-1.2, min(1.2, mean_rolloff_norm)) * 0.45,
                max(-1.2, min(1.2, spectral_tilt)),
                max(-1.2, min(1.2, formant_balance)),
            ],
            dtype=np.float64,
        )

        vec = np.concatenate([cmn, grouped_std, prosody], axis=0)
        norm = float(np.linalg.norm(vec))
        if norm <= 1e-8 or not math.isfinite(norm):
            return None
        unit = vec / norm
        return [round(float(x), 6) for x in unit]


class OnnxSpeakerEmbeddingExtractor:
    """ONNX Runtime neural speaker embedding extractor supporting waveform [1, N] or Fbank [1, T, D] models."""

    def __init__(
        self,
        model_path: str | Path | None = None,
        *,
        onnx_session: Any | None = None,
        min_signal_rms: float = 0.005,
    ) -> None:
        if onnx_session is not None:
            self._session = onnx_session
            stem = "custom"
        else:
            if model_path is None:
                raise ValueError("model_path or onnx_session is required")
            resolved = Path(model_path).expanduser().resolve()
            if not resolved.is_file():
                raise FileNotFoundError(f"Speaker ONNX model not found: {resolved}")
            import onnxruntime as ort

            opts = ort.SessionOptions()
            opts.intra_op_num_threads = 2
            opts.inter_op_num_threads = 1
            self._session = ort.InferenceSession(
                str(resolved),
                sess_options=opts,
                providers=["CPUExecutionProvider"],
            )
            stem = resolved.stem

        inputs = self._session.get_inputs()
        if not inputs:
            raise ValueError("ONNX speaker model has no inputs")
        self._input_name: str = inputs[0].name
        self._input_shape: tuple[Any, ...] = tuple(inputs[0].shape or ())
        outputs = self._session.get_outputs()
        out_shape = tuple(outputs[0].shape or ()) if outputs else ()
        raw_dim = out_shape[-1] if out_shape and isinstance(out_shape[-1], int) and out_shape[-1] > 0 else 192
        self._embedding_dim = int(raw_dim)
        self._model_id = f"onnx-{stem}"
        self._min_signal_rms = min_signal_rms

    @property
    def model_id(self) -> str:
        return self._model_id

    @property
    def embedding_dim(self) -> int:
        return self._embedding_dim

    def extract_embedding(
        self,
        pcm_bytes: bytes,
        sample_rate_hz: int = 16000,
    ) -> list[float] | None:
        sample_count = len(pcm_bytes) // 2
        if sample_count < 512:
            return None
        waveform = (
            np.frombuffer(pcm_bytes[: sample_count * 2], dtype="<i2").astype(np.float32) / 32768.0
        )
        rms = float(np.sqrt(np.mean(waveform * waveform)))
        if rms < self._min_signal_rms:
            return None

        if len(self._input_shape) == 3:
            feat_dim = (
                int(self._input_shape[2])
                if isinstance(self._input_shape[2], int) and self._input_shape[2] > 0
                else 80
            )
            fbank = self._compute_cmn_fbank(waveform, sample_rate_hz=sample_rate_hz, num_bands=feat_dim)
            if fbank is None:
                return None
            feed = {self._input_name: fbank[None, :, :].astype(np.float32)}
        else:
            feed = {self._input_name: waveform[None, :].astype(np.float32)}

        outputs = self._session.run(None, feed)
        if not outputs:
            return None
        arr = np.asarray(outputs[0], dtype=np.float64)
        if arr.ndim >= 3:
            vec = np.mean(arr.reshape(-1, arr.shape[-1]), axis=0)
        elif arr.ndim == 2:
            vec = np.mean(arr, axis=0)
        else:
            vec = arr.reshape(-1)
        norm = float(np.linalg.norm(vec))
        if norm <= 1e-8 or not math.isfinite(norm):
            return None
        self._embedding_dim = int(vec.size)
        return [round(float(x / norm), 6) for x in vec]

    @staticmethod
    def _compute_cmn_fbank(
        waveform: np.ndarray,
        *,
        sample_rate_hz: int,
        num_bands: int,
    ) -> np.ndarray | None:
        frame_len = 512
        hop = max(1, int(round(sample_rate_hz * 0.010)))
        if waveform.size < frame_len:
            return None
        pre = np.empty(waveform.size, dtype=np.float64)
        pre[0] = float(waveform[0])
        pre[1:] = waveform[1:].astype(np.float64) - 0.97 * waveform[:-1].astype(np.float64)
        starts = np.arange(0, waveform.size - frame_len + 1, hop, dtype=np.int64)
        if starts.size < 3:
            return None
        frames = np.stack([pre[s : s + frame_len] for s in starts], axis=0)
        spec = np.fft.rfft(frames * _HANN_512[None, :], n=frame_len, axis=1)
        power = (spec.real * spec.real + spec.imag * spec.imag) / float(frame_len)
        fb = build_mel_filterbank(
            num_bands=num_bands,
            fft_size=frame_len,
            sample_rate_hz=sample_rate_hz,
        )
        log_mel = np.log((power @ fb.T) + 1e-10)
        log_mel -= np.mean(log_mel, axis=0, keepdims=True)
        return log_mel.astype(np.float32)


def build_speaker_backend(onnx_model_path: str | None = None) -> SpeakerEmbeddingBackend:
    clean = (onnx_model_path or "").strip()
    if clean:
        return OnnxSpeakerEmbeddingExtractor(clean)
    return AcousticLogMelSpeakerExtractor()


def validate_speaker_profile(
    embedding: list[float] | None,
    *,
    model_id: str = "",
    backend: SpeakerEmbeddingBackend | None = None,
) -> tuple[list[float], str]:
    """Strictly validate speaker model_id and embedding dimension before saving or activating."""
    if not embedding or not isinstance(embedding, list):
        raise ValueError("embedding must be a non-empty list")
    if not (8 <= len(embedding) <= 512):
        raise ValueError("embedding length must be between 8 and 512")
    parsed: list[float] = []
    for x in embedding:
        if isinstance(x, bool):
            raise ValueError("embedding must contain finite numbers")
        fv = float(x)
        if not math.isfinite(fv):
            raise ValueError("embedding must contain finite numbers")
        parsed.append(fv)
    arr = np.asarray(parsed, dtype=np.float64)
    norm = float(np.linalg.norm(arr))
    if norm <= 1e-6 or not math.isfinite(norm):
        raise ValueError("embedding cannot be all zeros")

    resolved_model = (model_id or "").strip()
    dim = int(arr.size)
    if not resolved_model:
        if backend is not None and dim == backend.embedding_dim:
            resolved_model = backend.model_id
        elif dim == 40:
            resolved_model = LOGMEL_PROSODY_MODEL_ID
        elif dim == 16:
            resolved_model = LEGACY_SPECTRAL16_MODEL_ID
        else:
            raise ValueError(f"Unsupported embedding dimension {dim} without matching model_id")
    elif resolved_model == LOGMEL_PROSODY_MODEL_ID:
        if dim != 40:
            raise ValueError(f"{LOGMEL_PROSODY_MODEL_ID} requires 40-dim embedding, got {dim}")
    elif resolved_model == LEGACY_SPECTRAL16_MODEL_ID:
        if dim != 16:
            raise ValueError(f"{LEGACY_SPECTRAL16_MODEL_ID} requires 16-dim embedding, got {dim}")
    else:
        if backend is None or resolved_model != backend.model_id:
            raise ValueError(f"Incompatible speaker model_id '{resolved_model}' for active backend")
        if dim != backend.embedding_dim:
            raise ValueError(
                f"Speaker model '{resolved_model}' requires {backend.embedding_dim}-dim embedding, got {dim}"
            )

    unit = [round(float(v / norm), 6) for v in arr]
    return unit, resolved_model


class SessionSpeakerDiscriminator:
    """Bounded per-session microphone audio ring buffer + server-side Owner vs Interlocutor attribution."""

    def __init__(
        self,
        *,
        backend: SpeakerEmbeddingBackend | None = None,
        sample_rate_hz: int = 16000,
        max_ring_duration_ms: int = 120_000,
        min_utterance_ms: int = 900,
        owner_threshold: float = 0.72,
        interlocutor_threshold: float = 0.42,
        legacy_owner_threshold: float = 0.85,
        legacy_interlocutor_threshold: float = 0.55,
    ) -> None:
        self._backend: SpeakerEmbeddingBackend = backend or AcousticLogMelSpeakerExtractor()
        self._sample_rate_hz = sample_rate_hz
        self._bytes_per_ms = max(1.0, (sample_rate_hz * 2) / 1000.0)
        self._max_ring_ms = max(10_000, max_ring_duration_ms)
        self._min_utterance_ms = max(400, min_utterance_ms)
        self._owner_threshold = owner_threshold
        self._interlocutor_threshold = interlocutor_threshold
        self._legacy_owner_threshold = legacy_owner_threshold
        self._legacy_interlocutor_threshold = legacy_interlocutor_threshold

        self._spans: deque[tuple[int, int, bytes]] = deque()
        self._cursor_ms: int = 0
        self._owner_ref: np.ndarray | None = None
        self._owner_ref_model: str = ""
        self._explicit_enrolled: bool = False
        self._lock = threading.RLock()
        self._infer_sem = asyncio.Semaphore(2)

    @property
    def backend_model_id(self) -> str:
        return self._backend.model_id

    @property
    def has_owner_anchor(self) -> bool:
        with self._lock:
            return self._owner_ref is not None

    def set_owner_voiceprint(
        self,
        embedding: list[float] | None,
        *,
        model_id: str = "",
        explicit: bool = True,
    ) -> bool:
        try:
            unit, resolved_model = validate_speaker_profile(
                embedding,
                model_id=model_id,
                backend=self._backend,
            )
        except (ValueError, TypeError):
            return False
        arr = np.asarray(unit, dtype=np.float64)
        norm = float(np.linalg.norm(arr))
        if norm <= 1e-6:
            return False
        with self._lock:
            self._owner_ref = arr / norm
            self._owner_ref_model = resolved_model
            self._explicit_enrolled = explicit
        return True

    def record_mic_frame(self, pcm_bytes: bytes) -> tuple[int, int]:
        with self._lock:
            if not pcm_bytes:
                return self._cursor_ms, self._cursor_ms
            dur_ms = max(1, int(round(len(pcm_bytes) / self._bytes_per_ms)))
            start_ms = self._cursor_ms
            end_ms = start_ms + dur_ms
            self._cursor_ms = end_ms
            self._spans.append((start_ms, end_ms, pcm_bytes))
            cutoff = self._cursor_ms - self._max_ring_ms
            while self._spans and self._spans[0][1] <= cutoff:
                self._spans.popleft()
            return start_ms, end_ms

    def slice_pcm_interval(self, start_ms: int, end_ms: int, *, prune_before_ms: int | None = None) -> bytes:
        with self._lock:
            if end_ms <= start_ms or not self._spans:
                return b""
            chunks: list[bytes] = []
            for seg_start, seg_end, seg_pcm in self._spans:
                if seg_end <= start_ms:
                    continue
                if seg_start >= end_ms:
                    break
                ov_start = max(seg_start, start_ms)
                ov_end = min(seg_end, end_ms)
                if ov_end <= ov_start:
                    continue
                byte_start = int(round((ov_start - seg_start) * self._bytes_per_ms)) & ~1
                byte_end = int(round((ov_end - seg_start) * self._bytes_per_ms)) & ~1
                byte_start = max(0, min(len(seg_pcm), byte_start))
                byte_end = max(byte_start, min(len(seg_pcm), byte_end))
                if byte_end > byte_start:
                    chunks.append(seg_pcm[byte_start:byte_end])
            if prune_before_ms is not None and prune_before_ms > 0:
                while self._spans and self._spans[0][1] <= prune_before_ms:
                    self._spans.popleft()
            return b"".join(chunks)

    async def classify_utterance_async(
        self,
        start_ms: int,
        end_ms: int,
        *,
        text: str = "",
    ) -> tuple[SpeakerRole, float, str]:
        """Run speaker inference off the asyncio event loop with bounded concurrency and fault isolation."""
        try:
            async with self._infer_sem:
                return await asyncio.to_thread(
                    self.classify_utterance,
                    start_ms,
                    end_ms,
                    text=text,
                )
        except asyncio.CancelledError:
            raise
        except Exception:
            return "uncertain", 0.0, "speaker_backend_error"

    def classify_utterance(
        self,
        start_ms: int,
        end_ms: int,
        *,
        text: str = "",
    ) -> tuple[SpeakerRole, float, str]:
        try:
            return self._classify_utterance_inner(start_ms, end_ms, text=text)
        except Exception:
            return "uncertain", 0.0, "speaker_backend_error"

    def _classify_utterance_inner(
        self,
        start_ms: int,
        end_ms: int,
        *,
        text: str = "",
    ) -> tuple[SpeakerRole, float, str]:
        duration_ms = max(0, end_ms - start_ms)
        if duration_ms < self._min_utterance_ms:
            return "uncertain", 0.0, "short_utterance_guard"

        pcm = self.slice_pcm_interval(
            start_ms,
            end_ms,
            prune_before_ms=max(0, start_ms - 15_000),
        )
        min_bytes = int(self._min_utterance_ms * self._bytes_per_ms * 0.5)
        if len(pcm) < max(1024, min_bytes):
            return "uncertain", 0.0, "no_aligned_audio"

        with self._lock:
            owner_ref = self._owner_ref.copy() if self._owner_ref is not None else None
            owner_ref_model = self._owner_ref_model
            explicit_enrolled = self._explicit_enrolled

        # Self-anchor Owner voiceprint on unmistakable assistant wake-phrase when not explicitly enrolled yet.
        if owner_ref is None:
            if duration_ms >= 1200 and _WAKE_ANCHOR_RE.search(text):
                cand = self._backend.extract_embedding(pcm, self._sample_rate_hz)
                if cand is not None and self.set_owner_voiceprint(
                    cand,
                    model_id=self._backend.model_id,
                    explicit=False,
                ):
                    return "owner", 0.92, "wake_phrase_self_anchored"
            return "uncertain", 0.0, "not_enrolled"

        if owner_ref_model == LEGACY_SPECTRAL16_MODEL_ID and owner_ref.size == 16:
            cand = extract_legacy_spectral16_embedding(pcm, self._sample_rate_hz)
            owner_th = self._legacy_owner_threshold
            inter_th = self._legacy_interlocutor_threshold
        elif (
            owner_ref_model == LOGMEL_PROSODY_MODEL_ID
            and self._backend.model_id != LOGMEL_PROSODY_MODEL_ID
        ):
            cand = AcousticLogMelSpeakerExtractor().extract_embedding(pcm, self._sample_rate_hz)
            owner_th = self._owner_threshold
            inter_th = self._interlocutor_threshold
        else:
            cand = self._backend.extract_embedding(pcm, self._sample_rate_hz)
            owner_th = self._owner_threshold
            inter_th = self._interlocutor_threshold

        if cand is None:
            return "uncertain", 0.0, "low_signal_energy"

        cand_arr = np.asarray(cand, dtype=np.float64)
        if cand_arr.size != owner_ref.size:
            return "uncertain", 0.0, "dimension_mismatch"

        sim = cosine_similarity(cand_arr, owner_ref)
        if sim >= owner_th:
            if not explicit_enrolled and sim >= 0.86:
                with self._lock:
                    if self._owner_ref is not None and not self._explicit_enrolled:
                        blended = 0.92 * self._owner_ref + 0.08 * (
                            cand_arr / max(float(np.linalg.norm(cand_arr)), 1e-8)
                        )
                        bnorm = float(np.linalg.norm(blended))
                        if bnorm > 1e-8:
                            self._owner_ref = blended / bnorm
            conf = round(max(0.0, min(1.0, (sim + 1.0) / 2.0 if sim < 0.5 else sim)), 4)
            return "owner", conf, "similarity_high"
        if sim <= inter_th:
            # Map low/negative similarity into [0.55..1.0] confidence for interlocutor attribution
            span = max(0.2, 1.0 + inter_th)
            inter_conf = round(max(0.55, min(0.99, (inter_th - sim) / span + 0.65)), 4)
            return "interlocutor", inter_conf, "similarity_low"
        return "uncertain", round(max(0.0, min(1.0, sim)), 4), "similarity_ambiguous"
