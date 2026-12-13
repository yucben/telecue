from __future__ import annotations

import argparse
import array
import json
import math
import threading
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from fastapi.testclient import TestClient

from telecue_gateway.app import create_app
from telecue_gateway.audio_decode import decode_audio_slice
from telecue_gateway.config import GatewaySettings, validate_fast_channel_endpoint
from telecue_gateway.domain import SellerProfile
from telecue_gateway.fast_cue import FastCueConfig
from telecue_gateway.providers import (
    DashScopeParaformerAsrProvider,
    MockAsrProvider,
    MockLlmProvider,
    OpenAICompatibleLlmProvider,
    OpenAITranscriptionsAsrProvider,
)


def percentile(values: list[float], pct: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    idx = max(0, min(len(ordered) - 1, math.ceil((pct / 100.0) * len(ordered)) - 1))
    return round(ordered[idx], 2)


@dataclass(frozen=True)
class ReplayEvalSummary:
    run_id: str
    mode: str
    audio_file: str
    decoded_duration_ms: int
    frames_sent: int
    utterances_received: int
    cues_received: int
    cues_cancelled: int
    asr_final_p50_ms: float | None
    asr_final_p90_ms: float | None
    llm_first_token_p50_ms: float | None
    llm_first_token_p90_ms: float | None
    llm_complete_p50_ms: float | None
    llm_complete_p90_ms: float | None
    feedback_counts: dict[str, int]
    report_path: str
    vad_streaming: bool = False
    speech_frames_sent: int = 0


def _rms_speech_prob(pcm16: bytes, norm_floor: float = 2000.0) -> float:
    if len(pcm16) < 2:
        return 0.0
    samples = array.array("h")
    samples.frombytes(pcm16[: len(pcm16) - (len(pcm16) % 2)])
    if not samples:
        return 0.0
    rms = math.sqrt(sum(s * s for s in samples) / len(samples))
    return min(1.0, max(0.0, rms / norm_floor))


def _filter_vad_streaming_frames(
    frames: list[bytes],
    *,
    threshold: float = 0.25,
    pre_frames: int = 3,
    post_frames: int = 4,
    emit_group_frames: int = 2,
) -> list[bytes]:
    """Emulate Android incremental VAD framing (32ms frames -> 64ms speech chunks)."""
    pre_buf: list[bytes] = []
    pending_emit = bytearray()
    out_chunks: list[bytes] = []
    in_speech = False
    silence_streak = 0
    chunk_frames = 0

    for frame in frames:
        is_speech = _rms_speech_prob(frame) >= threshold
        if not in_speech:
            if is_speech:
                in_speech = True
                silence_streak = 0
                for pf in pre_buf:
                    pending_emit.extend(pf)
                pre_buf.clear()
                pending_emit.extend(frame)
                out_chunks.append(bytes(pending_emit))
                pending_emit.clear()
                chunk_frames = 0
            else:
                pre_buf.append(frame)
                if len(pre_buf) > pre_frames:
                    pre_buf.pop(0)
            continue

        pending_emit.extend(frame)
        chunk_frames += 1
        if chunk_frames >= emit_group_frames:
            out_chunks.append(bytes(pending_emit))
            pending_emit.clear()
            chunk_frames = 0

        if is_speech:
            silence_streak = 0
        else:
            silence_streak += 1
            if silence_streak >= post_frames:
                if pending_emit:
                    out_chunks.append(bytes(pending_emit))
                    pending_emit.clear()
                in_speech = False
                silence_streak = 0
                chunk_frames = 0

    if pending_emit:
        out_chunks.append(bytes(pending_emit))
    return out_chunks


def run_replay_eval(
    *,
    audio_path: Path,
    out_dir: Path,
    mode: str = "mock",
    start_sec: float = 0.0,
    duration_sec: float = 12.0,
    trigger_every_sec: float = 4.0,
    frame_ms: int = 100,
    pace_ms: int | None = None,
    vad_streaming: bool = False,
    default_feedback: str = "unrated",
    cue_ratings: dict[str, str] | None = None,
    seller_profile: SellerProfile | None = None,
    settings: GatewaySettings | None = None,
) -> ReplayEvalSummary:
    """Decode local .m4a audio slice and replay with decoupled concurrent send/receive loops."""
    cfg = settings or GatewaySettings()
    effective_frame_ms = 32 if vad_streaming else frame_ms
    effective_pace_ms = effective_frame_ms if (pace_ms is None and mode == "live") else (pace_ms or 0)
    frames, decoded = decode_audio_slice(
        audio_path,
        start_sec=start_sec,
        duration_sec=duration_sec,
        frame_ms=effective_frame_ms,
    )
    if vad_streaming:
        stream_chunks = _filter_vad_streaming_frames(frames)
        # Fallback to raw frames when test fixture is ultra-quiet synthetic PCM.
        tx_frames = stream_chunks if stream_chunks else frames
        tx_frame_ms = 64 if stream_chunks else effective_frame_ms
    else:
        tx_frames = frames
        tx_frame_ms = effective_frame_ms

    if mode == "live":
        validated_fast_url = validate_fast_channel_endpoint(
            cfg.fast_llm_base_url,
            is_tunneled=cfg.fast_llm_is_tunneled,
        )
        if cfg.asr_provider == "openai_transcriptions":
            asr_provider: Any = OpenAITranscriptionsAsrProvider(
                http_url=cfg.asr_http_url,
                api_key=cfg.asr_api_key,
                model=cfg.asr_model,
                chunk_ms=cfg.asr_chunk_ms,
                language=cfg.asr_language,
            )
        else:
            asr_provider = DashScopeParaformerAsrProvider(
                ws_url=cfg.asr_ws_url,
                api_key=cfg.asr_api_key,
                model=cfg.asr_model,
            )
        llm_provider: Any = OpenAICompatibleLlmProvider(
            base_url=validated_fast_url,
            api_key=cfg.fast_llm_api_key,
            model=cfg.fast_llm_model,
            enforce_fast_channel_boundary=True,
            is_tunneled=cfg.fast_llm_is_tunneled,
        )
    else:
        asr_provider = MockAsrProvider()
        llm_provider = MockLlmProvider()

    app = create_app(
        asr_provider=asr_provider,
        llm_provider=llm_provider,
        fast_cue_config=FastCueConfig(
            deadline_ms=cfg.fast_cue_deadline_ms,
            cue_ttl_ms=cfg.cue_ttl_ms,
        ),
    )

    run_id = f"eval_{int(time.time())}_{uuid.uuid4().hex[:6]}"
    session_id = f"sess_{uuid.uuid4().hex[:10]}"
    profile = seller_profile or SellerProfile(
        owner_name="Owner",
        product_summary="Telecue Seller external brain",
        capabilities=["实时提词", "会后复盘"],
        pricing_boundaries=["标准定价，不口头承诺未审批折扣"],
        delivery_boundaries=["按确认排期交付，不口头加急"],
    )

    trigger_interval_frames = max(1, int((trigger_every_sec * 1000) / tx_frame_ms))
    records: list[dict[str, Any]] = []
    stage_latencies: dict[str, list[float]] = {
        "asr_final": [],
        "llm_first_token": [],
        "llm_complete": [],
    }
    utterances_received = 0
    cues_received = 0
    cues_cancelled = 0
    feedback_counts = {"up": 0, "down": 0, "unrated": 0}
    ratings_map = cue_ratings or {}
    trigger_index_by_trace: dict[str, int] = {}
    context_version = 1

    def consume_message(msg: dict[str, Any]) -> str | None:
        nonlocal utterances_received, cues_received, cues_cancelled
        msg_type = msg.get("type")
        if msg_type == "utterance":
            utterances_received += 1
            records.append(
                {
                    "event": "utterance_meta",
                    "utterance_id": msg["utterance"]["utterance_id"],
                    "start_ms": msg["utterance"]["start_ms"],
                    "end_ms": msg["utterance"]["end_ms"],
                    "char_len": len(msg["utterance"]["text"]),
                }
            )
        elif msg_type == "telemetry":
            stage = msg.get("stage")
            elapsed = msg.get("elapsed_ms")
            if stage in stage_latencies and isinstance(elapsed, (int, float)):
                stage_latencies[stage].append(float(elapsed))
            records.append({"event": "telemetry", **msg})
        elif msg_type == "cue_final":
            cues_received += 1
            cue = msg["cue"]
            trace_id = str(cue["trace_id"])
            trigger_idx = trigger_index_by_trace.get(trace_id, cues_received)
            # Bind ratings by stable trace_id or trigger index (never shifting when an earlier trigger is cancelled).
            chosen = ratings_map.get(trace_id) or ratings_map.get(str(trigger_idx), default_feedback)
            fb = chosen if chosen in feedback_counts else "unrated"
            feedback_counts[fb] += 1
            records.append(
                {
                    "event": "cue_eval",
                    "trigger_index": trigger_idx,
                    "trace_id": trace_id,
                    "cue_id": cue["cue_id"],
                    "topic_key": cue["topic_key"],
                    "category": cue["category"],
                    "line_count": len(cue["lines"]),
                    "feedback": fb,
                }
            )
        elif msg_type == "cue_cancelled":
            cues_cancelled += 1
            records.append({"event": "cue_cancelled", **msg})
        return msg_type

    client = TestClient(app)
    with client.websocket_connect(f"/ws/sessions/{session_id}") as ws:
        ws.send_json(
            {
                "type": "session_start",
                "context_version": context_version,
                "seller_profile": profile.model_dump(),
            }
        )
        ack = ws.receive_json()
        assert ack["type"] == "session_ack", f"Expected session_ack, got {ack}"

        # Decouple paced audio transmission from cue reception so slow cues never stall audio streaming (P1-4).
        receiver_done = threading.Event()
        receiver_error: list[BaseException] = []
        last_trigger_settled = threading.Event()
        last_trigger_trace_id: list[str] = []

        def receiver_loop() -> None:
            try:
                while True:
                    msg = ws.receive_json()
                    mtype = consume_message(msg)
                    if last_trigger_trace_id:
                        target_trace = last_trigger_trace_id[0]
                        if mtype == "cue_final" and (msg.get("cue") or {}).get("trace_id") == target_trace:
                            last_trigger_settled.set()
                        elif mtype == "cue_cancelled" and msg.get("trace_id") == target_trace:
                            last_trigger_settled.set()
                    if mtype == "session_ended":
                        break
            except BaseException as exc:
                receiver_error.append(exc)
            finally:
                last_trigger_settled.set()
                receiver_done.set()

        recv_thread = threading.Thread(target=receiver_loop, daemon=True)
        recv_thread.start()

        triggers_sent = 0
        # Ensure at least minimal spacing between mock triggers when unpaced so they don't overwrite in 0.1ms.
        inter_trigger_yield_sec = 0.04 if (effective_pace_ms == 0 and mode == "mock") else 0.0
        last_tid: str | None = None
        for idx, pcm_frame in enumerate(tx_frames, start=1):
            ws.send_bytes(pcm_frame)
            if effective_pace_ms > 0:
                time.sleep((tx_frame_ms if vad_streaming else effective_pace_ms) / 1000.0)
            if idx % trigger_interval_frames == 0:
                triggers_sent += 1
                context_version += 1
                tid = f"tr_{uuid.uuid4().hex[:10]}"
                last_tid = tid
                trigger_index_by_trace[tid] = triggers_sent
                ws.send_json(
                    {
                        "type": "manual_cue",
                        "trace_id": tid,
                        "context_version": context_version,
                    }
                )
                if inter_trigger_yield_sec > 0:
                    time.sleep(inter_trigger_yield_sec)

        if triggers_sent == 0:
            tid = f"tr_{uuid.uuid4().hex[:10]}"
            last_tid = tid
            trigger_index_by_trace[tid] = 1
            ws.send_json(
                {
                    "type": "manual_cue",
                    "trace_id": tid,
                    "context_version": context_version,
                }
            )
            if inter_trigger_yield_sec > 0:
                time.sleep(inter_trigger_yield_sec)

        # Wait for the final triggered cue to settle before sending session_end (P1-12).
        if last_tid is not None:
            last_trigger_trace_id.append(last_tid)
            if any(
                (r.get("event") in ("cue_eval", "cue_cancelled") and r.get("trace_id") == last_tid)
                for r in records
            ):
                last_trigger_settled.set()
            last_trigger_settled.wait(timeout=(cfg.fast_cue_deadline_ms / 1000.0) + 1.0)

        ws.send_json({"type": "session_end"})
        recv_thread.join(timeout=15.0)
        if receiver_error:
            raise receiver_error[0]
        assert receiver_done.is_set(), "Replay receiver timed out waiting for session_ended"

    out_dir.mkdir(parents=True, exist_ok=True)
    jsonl_path = out_dir / f"{run_id}.jsonl"
    with jsonl_path.open("w", encoding="utf-8") as fh:
        for row in records:
            fh.write(json.dumps(row, ensure_ascii=False) + "\n")

    summary = ReplayEvalSummary(
        run_id=run_id,
        mode=mode,
        audio_file=audio_path.name,
        decoded_duration_ms=decoded.duration_ms,
        frames_sent=decoded.frame_count,
        utterances_received=utterances_received,
        cues_received=cues_received,
        cues_cancelled=cues_cancelled,
        asr_final_p50_ms=percentile(stage_latencies["asr_final"], 50),
        asr_final_p90_ms=percentile(stage_latencies["asr_final"], 90),
        llm_first_token_p50_ms=percentile(stage_latencies["llm_first_token"], 50),
        llm_first_token_p90_ms=percentile(stage_latencies["llm_first_token"], 90),
        llm_complete_p50_ms=percentile(stage_latencies["llm_complete"], 50),
        llm_complete_p90_ms=percentile(stage_latencies["llm_complete"], 90),
        feedback_counts=feedback_counts,
        report_path=str(jsonl_path),
        vad_streaming=vad_streaming,
        speech_frames_sent=len(tx_frames),
    )
    summary_path = out_dir / f"{run_id}_summary.json"
    summary_path.write_text(json.dumps(summary.__dict__, ensure_ascii=False, indent=2), encoding="utf-8")
    return summary


def load_ratings_file(path: Path | None) -> dict[str, str]:
    if path is None:
        return {}
    raw = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError("Ratings file must be a JSON object mapping trace_id or 1-based trigger index to 'up'|'down'|'unrated'")
    return {str(k): str(v) for k, v in raw.items()}


def main() -> None:
    parser = argparse.ArgumentParser(description="Telecue Slice 0 desktop replay evaluator")
    parser.add_argument("--audio", required=True, type=Path, help="Path to local .m4a/.wav file")
    parser.add_argument("--start", type=float, default=0.0, help="Start offset in seconds")
    parser.add_argument("--duration", type=float, default=12.0, help="Duration slice in seconds")
    parser.add_argument("--trigger-every-sec", type=float, default=4.0, help="Manual cue interval")
    parser.add_argument("--pace-ms", type=int, default=None, help="Optional inter-frame sleep in ms (defaults to real-time in live mode)")
    parser.add_argument("--vad-streaming", action="store_true", help="Emulate Android 32ms VAD incremental chunk streaming")
    parser.add_argument("--mode", choices=("mock", "live"), default="mock")
    parser.add_argument("--feedback", choices=("up", "down", "unrated"), default="unrated")
    parser.add_argument("--ratings-file", type=Path, default=None, help="Optional JSON file mapping 1-based cue index to up/down rating")
    parser.add_argument("--out-dir", type=Path, default=Path("../eval_runs"))
    args = parser.parse_args()

    result = run_replay_eval(
        audio_path=args.audio,
        out_dir=args.out_dir,
        mode=args.mode,
        start_sec=args.start,
        duration_sec=args.duration,
        trigger_every_sec=args.trigger_every_sec,
        pace_ms=args.pace_ms,
        vad_streaming=args.vad_streaming,
        default_feedback=args.feedback,
        cue_ratings=load_ratings_file(args.ratings_file),
    )
    print(json.dumps(result.__dict__, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
