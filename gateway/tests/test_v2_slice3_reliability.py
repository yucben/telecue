from __future__ import annotations

import asyncio
import base64
from dataclasses import dataclass
import json
import math
from pathlib import Path
import time
from typing import Any

from fastapi.testclient import TestClient
import httpx
import numpy as np
import pytest

from telecue_gateway.ambient import (
    AttentionRouter,
    EpisodeBuffer,
    SemanticTurn,
    TrackTimelineMapper,
    TurnAggregator,
)
from telecue_gateway.app import create_app
from telecue_gateway.domain import SellerProfile, Utterance
from telecue_gateway.memory_vault import MemoryVault
from telecue_gateway.privacy import PrivacySafeLogger
from telecue_gateway.protocol import (
    TRACK_FLAG_BACKFILL,
    TRACK_ID_MIC,
    TRACK_ID_PLAYBACK,
    encode_v3_audio_frame,
    parse_binary_audio_frame,
)
from telecue_gateway.providers import MockLlmProvider, OpenAITranscriptionsAsrProvider
from telecue_gateway.speaker import (
    AcousticLogMelSpeakerExtractor,
    LOGMEL_PROSODY_MODEL_ID,
    OnnxSpeakerEmbeddingExtractor,
    SessionSpeakerDiscriminator,
    cosine_similarity,
    extract_legacy_spectral16_embedding,
)


def _synthesize_voiced_speech_pcm16(
    *,
    f0_hz: float,
    formants_hz: tuple[float, float, float],
    duration_ms: int = 1600,
    amplitude: float = 0.35,
    sample_rate_hz: int = 16000,
) -> bytes:
    """Generate deterministic multi-harmonic voiced speech-like PCM16 with formant envelope."""
    n = int((sample_rate_hz * duration_ms) / 1000)
    t = np.arange(n, dtype=np.float64) / float(sample_rate_hz)
    # Slight natural vibrato so temporal modulation is realistic
    inst_phase = 2.0 * math.pi * f0_hz * t + 0.15 * np.sin(2.0 * math.pi * 4.5 * t)
    sig = np.zeros(n, dtype=np.float64)
    max_harm = min(28, int((sample_rate_hz * 0.45) / max(f0_hz, 50.0)))
    for h in range(1, max_harm + 1):
        freq = h * f0_hz
        # Formant resonance weighting
        env = sum(
            math.exp(-0.5 * ((freq - fm) / (0.22 * fm)) ** 2)
            for fm in formants_hz
        )
        weight = (0.15 + env) / (h ** 0.75)
        sig += weight * np.sin(h * inst_phase + 0.1 * h)
    # Apply syllable amplitude envelope
    syllable_env = 0.65 + 0.35 * np.sin(2.0 * math.pi * 3.2 * t)
    sig = sig * syllable_env
    peak = float(np.max(np.abs(sig))) or 1.0
    pcm = np.clip((sig / peak) * amplitude * 32767.0, -32767.0, 32767.0).astype("<i2")
    return pcm.tobytes()


def test_tcq3_backfill_flag_roundtrip_and_strict_validation() -> None:
    pcm = b"\x10\x00" * 320
    live_mic = encode_v3_audio_frame(2, 10, pcm, track="mic", capture_wall_ms=1700000000123, is_backfill=False)
    assert live_mic[20] == TRACK_ID_MIC
    dec_live = parse_binary_audio_frame(live_mic, negotiated_version=3)
    assert dec_live.track == "mic"
    assert dec_live.is_backfill is False
    assert dec_live.capture_wall_ms == 1700000000123

    bf_mic = encode_v3_audio_frame(2, 11, pcm, track="mic", capture_wall_ms=1700000000456, is_backfill=True)
    assert bf_mic[20] == (TRACK_ID_MIC | TRACK_FLAG_BACKFILL)
    dec_bf_mic = parse_binary_audio_frame(bf_mic, negotiated_version=3)
    assert dec_bf_mic.track == "mic"
    assert dec_bf_mic.is_backfill is True
    assert dec_bf_mic.capture_wall_ms == 1700000000456

    bf_pb = encode_v3_audio_frame(2, 12, pcm, track="playback", capture_wall_ms=1700000000789, is_backfill=True)
    assert bf_pb[20] == (TRACK_ID_PLAYBACK | TRACK_FLAG_BACKFILL)
    dec_bf_pb = parse_binary_audio_frame(bf_pb, negotiated_version=3)
    assert dec_bf_pb.track == "playback"
    assert dec_bf_pb.is_backfill is True

    # Invalid base track with backfill bit set must still be rejected
    bad = bytearray(bf_mic)
    bad[20] = 0x80 | 0x05
    with pytest.raises(ValueError, match="Unsupported TCQ3 track_id"):
        parse_binary_audio_frame(bytes(bad), negotiated_version=3)

    # Backfill TCQ3 on v1/v2 connections must be rejected
    with pytest.raises(ValueError, match="protocol_version < 3"):
        parse_binary_audio_frame(bf_mic, negotiated_version=2)
    with pytest.raises(ValueError, match="protocol_version 1"):
        parse_binary_audio_frame(bf_mic, negotiated_version=1)


def test_acoustic_and_onnx_speaker_discriminator_separates_owner_vs_interlocutor_across_volume() -> None:
    extractor = AcousticLogMelSpeakerExtractor()
    owner_enroll_pcm = _synthesize_voiced_speech_pcm16(
        f0_hz=118.0,
        formants_hz=(520.0, 1480.0, 2550.0),
        duration_ms=2400,
        amplitude=0.45,
    )
    # Same Owner speaking quieter / slightly varied F0 (121 Hz, 3x lower volume)
    owner_live_pcm = _synthesize_voiced_speech_pcm16(
        f0_hz=121.0,
        formants_hz=(530.0, 1500.0, 2520.0),
        duration_ms=1600,
        amplitude=0.14,
    )
    # Distinct Interlocutor voice (higher pitch 228 Hz, shifted vocal tract formants)
    interlocutor_pcm = _synthesize_voiced_speech_pcm16(
        f0_hz=228.0,
        formants_hz=(860.0, 2280.0, 3300.0),
        duration_ms=1600,
        amplitude=0.30,
    )
    short_pcm = _synthesize_voiced_speech_pcm16(
        f0_hz=118.0,
        formants_hz=(520.0, 1480.0, 2550.0),
        duration_ms=500,
        amplitude=0.40,
    )

    owner_emb = extractor.extract_embedding(owner_enroll_pcm)
    owner_live_emb = extractor.extract_embedding(owner_live_pcm)
    inter_emb = extractor.extract_embedding(interlocutor_pcm)
    assert owner_emb is not None and len(owner_emb) == 40
    assert owner_live_emb is not None and inter_emb is not None

    same_sim = cosine_similarity(owner_emb, owner_live_emb)
    diff_sim = cosine_similarity(owner_emb, inter_emb)
    assert same_sim >= 0.85, f"Expected high intra-speaker similarity across gain, got {same_sim}"
    assert diff_sim <= 0.25, f"Expected strong inter-speaker separation, got {diff_sim}"

    disc = SessionSpeakerDiscriminator(backend=extractor)
    assert disc.set_owner_voiceprint(owner_emb, model_id=LOGMEL_PROSODY_MODEL_ID)

    s0, e0 = disc.record_mic_frame(owner_live_pcm)
    role_owner, conf_owner, reason_owner = disc.classify_utterance(s0, e0, text="我们这套AI改造按模块交付")
    assert role_owner == "owner"
    assert conf_owner >= 0.80
    assert reason_owner == "similarity_high"

    s1, e1 = disc.record_mic_frame(interlocutor_pcm)
    role_inter, conf_inter, reason_inter = disc.classify_utterance(s1, e1, text="你们这个报价太贵了能不能打七折")
    assert role_inter == "interlocutor"
    assert conf_inter >= 0.65
    assert reason_inter == "similarity_low"

    s2, e2 = disc.record_mic_frame(short_pcm)
    role_short, conf_short, reason_short = disc.classify_utterance(s2, e2, text="好的")
    assert role_short == "uncertain"
    assert conf_short == 0.0
    assert reason_short == "short_utterance_guard"

    # Legacy 16-dim spectral-v1 compatibility check
    legacy_emb = extract_legacy_spectral16_embedding(owner_enroll_pcm)
    assert legacy_emb is not None and len(legacy_emb) == 16
    legacy_disc = SessionSpeakerDiscriminator(backend=extractor)
    assert legacy_disc.set_owner_voiceprint(legacy_emb, model_id="spectral-v1")
    ls0, le0 = legacy_disc.record_mic_frame(owner_live_pcm)
    l_role, _, _ = legacy_disc.classify_utterance(ls0, le0)
    assert l_role == "owner"

    # ONNX Fbank [1, T, 80] neural session adapter verification
    @dataclass
    class _FakeTensorMeta:
        name: str
        shape: tuple[Any, ...]

    class _FakeOnnxFbankSession:
        def get_inputs(self) -> list[_FakeTensorMeta]:
            return [_FakeTensorMeta("feats", (1, "T", 80))]

        def get_outputs(self) -> list[_FakeTensorMeta]:
            return [_FakeTensorMeta("embs", (1, 80))]

        def run(self, _out_names: Any, feed: dict[str, np.ndarray]) -> list[np.ndarray]:
            x = feed["feats"]
            assert x.ndim == 3 and x.shape[0] == 1 and x.shape[2] == 80
            # Mean-pool CMN fbank across frames as deterministic projection
            return [np.mean(x, axis=1)]

    onnx_ext = OnnxSpeakerEmbeddingExtractor(onnx_session=_FakeOnnxFbankSession())
    onnx_vec = onnx_ext.extract_embedding(owner_enroll_pcm)
    assert onnx_vec is not None and len(onnx_vec) == 80
    assert abs(float(np.linalg.norm(onnx_vec)) - 1.0) < 1e-4


@pytest.mark.asyncio
async def test_speaker_turn_split_and_owner_rescue_suppression_with_bounded_epoch_lru() -> None:
    ep = EpisodeBuffer()
    routed_turns: list[SemanticTurn] = []

    async def _capture_turn(t: SemanticTurn) -> None:
        routed_turns.append(t)

    agg = TurnAggregator(
        session_id="sess_spk",
        episode_buffer=ep,
        on_mic_turn=_capture_turn,
        settle_ms=50,
    )
    # Consecutive utterances 200ms apart from INTERLOCUTOR then OWNER must NOT merge into one turn!
    u_client = Utterance(
        utterance_id="u_c1",
        session_id="sess_spk",
        text="你们独立站套餐报价多少钱？",
        speaker="interlocutor",
        track="mic",
        capture_start_wall_ms=1000,
        capture_wall_ms=2600,
        start_ms=0,
        end_ms=1600,
    )
    u_owner = Utterance(
        utterance_id="u_o1",
        session_id="sess_spk",
        text="我们标准版报价十万不口头打折。",
        speaker="owner",
        track="mic",
        capture_start_wall_ms=2800,
        capture_wall_ms=4500,
        start_ms=1600,
        end_ms=3300,
    )
    await agg.ingest_final_utterance(u_client, context_version=1, topic_epoch=1)
    await agg.ingest_final_utterance(u_owner, context_version=1, topic_epoch=1)
    await agg.flush_now()
    await asyncio.sleep(0.05)
    await agg.shutdown()

    assert len(routed_turns) == 2
    assert routed_turns[0].speaker == "interlocutor"
    assert routed_turns[0].text == "你们独立站套餐报价多少钱？"
    assert routed_turns[1].speaker == "owner"
    assert routed_turns[1].text == "我们标准版报价十万不口头打折。"

    rendered = ep.render_window()
    assert "[麦克风/对方] 你们独立站套餐报价多少钱？" in rendered
    assert "[麦克风/机主] 我们标准版报价十万不口头打折。" in rendered

    rescued: list[str] = []

    async def _fast_cue(turn: SemanticTurn, _ctx: str) -> None:
        rescued.append(turn.turn_id)

    async def _noop_json(_msgs: list[dict[str, str]]) -> tuple[dict[str, Any] | None, str]:
        return {"action": "STAY_SILENT"}, "fast"

    async def _noop_send(_payload: dict[str, Any]) -> None:
        return None

    router = AttentionRouter(
        episode_buffer=ep,
        complete_json_fn=_noop_json,
        trigger_auto_fast_cue_fn=_fast_cue,
        send_json_fn=_noop_send,
        get_profile_fn=SellerProfile,
        get_context_version_fn=lambda: 1,
        get_topic_epoch_fn=lambda: 1,
        get_ambient_state_fn=lambda: (True, 1),
        logger=PrivacySafeLogger(),
        rescue_cooldown_ms=0,
    )
    # Interlocutor asking price triggers FAST_RESCUE; Owner stating pricing boundary stays silent!
    act_client = await router.route_turn(routed_turns[0])
    act_owner = await router.route_turn(routed_turns[1])
    assert act_client == "FAST_RESCUE"
    assert act_owner == "STAY_SILENT"
    assert rescued == [routed_turns[0].turn_id]

    # Verify AttentionRouter._last_rescue_by_epoch is strictly bounded to <= 32 epochs
    for epoch_idx in range(1, 60):
        t_ep = SemanticTurn(
            turn_id=f"t_{epoch_idx}",
            session_id="sess_spk",
            track="mic",
            text="这个方案报价多少钱？",
            trigger_utterance_id=f"u_{epoch_idx}",
            utterance_ids=(f"u_{epoch_idx}",),
            start_wall_ms=epoch_idx * 1000,
            end_wall_ms=epoch_idx * 1000 + 800,
            context_version=1,
            topic_epoch=epoch_idx,
            speaker="interlocutor",
        )
        router._get_topic_epoch = lambda ep_val=epoch_idx: ep_val  # type: ignore[assignment]
        await router.route_turn(t_ep)
    assert len(router._last_rescue_by_epoch) <= 32


class _SequencedToolMemoryAgentModel:
    """Deterministic tool-calling Memory Agent double that archives client_project facts verbatim."""

    def __init__(self) -> None:
        self.calls = 0

    async def complete_tool_calls(
        self,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]],
        max_tokens: int = 550,
    ) -> dict[str, Any]:
        self.calls += 1
        user_content = next(m["content"] for m in reversed(messages) if m.get("role") == "user")
        # Extract first [utt_xxx] line from transcript block
        utt_id = ""
        utt_text = ""
        for line in str(user_content).splitlines():
            if line.startswith("- [utt_") and "[麦克风/interlocutor]" in line:
                utt_id = line.split("]", 1)[0].removeprefix("- [").strip()
                utt_text = line.split("]: ", 1)[-1].strip()
                break
        if not utt_id or not utt_text:
            return {"content": "noop", "tool_calls": []}
        return {
            "content": "",
            "tool_calls": [
                {
                    "id": "call_bf_1",
                    "type": "function",
                    "function": {
                        "name": "upsert_memory",
                        "arguments": json.dumps(
                            {
                                "category": "client_project",
                                "title": "电梯离线客户GEO预算诉求",
                                "summary": f"客户离线期间提出：{utt_text}",
                                "tags": ["GEO", "离线补录"],
                                "source_utterance_id": utt_id,
                                "source_quote": utt_text,
                            },
                            ensure_ascii=False,
                        ),
                    },
                }
            ],
        }


def test_ws_backfill_suppresses_stale_rescue_popups_while_archiving_historical_date_and_attributing_speaker(
    tmp_path: Path,
) -> None:
    http_asr_requests: list[int] = []
    transcripts = [
        "我们海外独立站想做GEO改造，预算二十万但觉得太贵能不能打八折",
        "我们标准GEO改造按季度里程碑交付，不口头打折",
    ]

    def _mock_asr_handler(request: httpx.Request) -> httpx.Response:
        idx = len(http_asr_requests)
        http_asr_requests.append(len(request.content))
        txt = transcripts[idx] if idx < len(transcripts) else ""
        return httpx.Response(200, json={"text": txt})

    asr_provider = OpenAITranscriptionsAsrProvider(
        http_url="http://mock-asr.local/v1/audio/transcriptions",
        api_key="test-key",
        model="whisper-1",
        chunk_ms=1500,
        idle_flush_ms=120,
        transport=httpx.MockTransport(_mock_asr_handler),
    )
    vault_dir = tmp_path / "vault"
    vault = MemoryVault(tmp_path / "gateway.db", vault_dir=vault_dir)
    agent_model = _SequencedToolMemoryAgentModel()

    app = create_app(
        asr_provider=asr_provider,
        llm_provider=MockLlmProvider(),
        memory_vault=vault,
        memory_agent_model=agent_model,
        ambient_settle_ms=80,
        episode_silence_archive_ms=500,
    )

    owner_enroll_pcm = _synthesize_voiced_speech_pcm16(
        f0_hz=118.0,
        formants_hz=(520.0, 1480.0, 2550.0),
        duration_ms=2200,
        amplitude=0.42,
    )
    interlocutor_offline_pcm = _synthesize_voiced_speech_pcm16(
        f0_hz=230.0,
        formants_hz=(870.0, 2300.0, 3320.0),
        duration_ms=1600,
        amplitude=0.32,
    )
    owner_live_pcm = _synthesize_voiced_speech_pcm16(
        f0_hz=120.0,
        formants_hz=(525.0, 1490.0, 2530.0),
        duration_ms=1600,
        amplitude=0.25,
    )

    # Historical offline timestamp: 2026-05-01 12:00:00 UTC (1777636800000 ms)
    historical_wall_ms = 1_777_636_800_000

    with TestClient(app) as client:
        # 1) Enroll Owner voiceprint via server HTTP endpoint
        enroll_resp = client.post(
            "/api/v1/speaker/enroll",
            json={
                "pcm16_base64": base64.b64encode(owner_enroll_pcm).decode("ascii"),
                "sample_rate_hz": 16000,
            },
        )
        assert enroll_resp.status_code == 200
        enroll_body = enroll_resp.json()
        assert enroll_body["status"] == "enrolled"
        assert enroll_body["model_id"] == LOGMEL_PROSODY_MODEL_ID
        assert enroll_body["embedding_dim"] == 40

        with client.websocket_connect("/ws/sessions/sess_slice3_bf") as ws:
            ws.send_json(
                {
                    "type": "session_start",
                    "protocol_version": 3,
                    "stream_epoch": 1,
                    "context_version": 1,
                    "topic_epoch": 1,
                    "ambient_auto": True,
                    "seller_profile": SellerProfile(owner_name="Windiro").model_dump(),
                }
            )
            ack = ws.receive_json()
            assert ack["type"] == "session_ack"
            assert "backfill_audio" in ack["capabilities"]
            assert "speaker_diarization" in ack["capabilities"]

            # 2) Send offline-spooled interlocutor objection with is_backfill=True, immediately followed by
            # live Owner statement with is_backfill=False: HTTP ASR MUST split at backfill->live boundary!
            ws.send_bytes(
                encode_v3_audio_frame(
                    1,
                    1,
                    interlocutor_offline_pcm,
                    track="mic",
                    capture_wall_ms=historical_wall_ms,
                    is_backfill=True,
                )
            )
            ws.send_bytes(
                encode_v3_audio_frame(
                    1,
                    2,
                    owner_live_pcm,
                    track="mic",
                    capture_wall_ms=historical_wall_ms + 300_000,
                    is_backfill=False,
                )
            )

            # Keep live session open across ASR delivery + turn-aggregator settle window BEFORE session_end
            # so zero-popup suppression is proven on a continuing live session!
            received: list[dict[str, Any]] = []
            while True:
                msg = ws.receive_json()
                received.append(msg)
                if msg["type"] == "audio_ack" and msg.get("acked_seq", 0) >= 2:
                    break
            time.sleep(0.85)
            ws.send_json({"type": "session_end"})
            while True:
                msg = ws.receive_json()
                received.append(msg)
                if msg["type"] == "session_ended":
                    break

        # Verify HTTP ASR did NOT merge backfill frame with live frame
        assert len(http_asr_requests) == 2

        utterance_msgs = [m["utterance"] for m in received if m["type"] == "utterance"]
        assert len(utterance_msgs) == 2

        bf_utt = utterance_msgs[0]
        assert bf_utt["is_backfill"] is True
        assert bf_utt["speaker"] == "interlocutor"
        assert bf_utt["capture_wall_ms"] == historical_wall_ms

        live_utt = utterance_msgs[1]
        assert live_utt["is_backfill"] is False
        assert live_utt["speaker"] == "owner"

        # CRITICAL: Zero expired FAST_RESCUE cue or InsightCard popups emitted for either frame!
        popup_types = {m["type"] for m in received} & {
            "cue_delta",
            "cue_final",
            "insight_loading",
            "insight_card",
        }
        assert popup_types == set(), f"Unexpected stale popups emitted: {popup_types}"

        # Wait inside active TestClient lifespan for background archival worker to settle before shutdown() cancels tasks.
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            if len(vault.sync_changes(after_cursor=0, limit=20).memories) >= 1 and not app.state.memory_archival_service._tasks:
                break
            time.sleep(0.02)

    # Verify backfilled memory was archived under historical timestamp and mirrored to 2026-05-01 daily markdown!
    synced = vault.sync_changes(after_cursor=0, limit=20)
    assert len(synced.memories) == 1
    mem = synced.memories[0]
    assert mem.category == "client_project"
    assert mem.created_at_ms == historical_wall_ms
    historical_daily_files = list((vault_dir / "daily").glob("2026-05-01*.md"))
    assert len(historical_daily_files) == 1
    assert "电梯离线客户GEO预算诉求" in historical_daily_files[0].read_text(encoding="utf-8")
    vault.close()


@pytest.mark.asyncio
async def test_review_regressions_mixed_backfill_uncertain_split_fault_isolation_and_monotonic_merge(
    tmp_path: Path,
) -> None:
    # 1) Finding 2: Mixed backfill + live interval in TrackTimelineMapper MUST resolve as is_backfill=True
    mapper = TrackTimelineMapper(sample_rate_hz=16000)
    mapper.record_frame(
        track="mic",
        pcm_byte_len=32000,
        capture_wall_ms=1_700_000_001_000,
        fallback_now_ms=1_700_000_050_000,
        topic_epoch=1,
        ambient_enabled=True,
        ambient_gen=1,
        is_backfill=True,
    )
    mapper.record_frame(
        track="mic",
        pcm_byte_len=32000,
        capture_wall_ms=1_700_000_051_000,
        fallback_now_ms=1_700_000_051_000,
        topic_epoch=1,
        ambient_enabled=True,
        ambient_gen=1,
        is_backfill=False,
    )
    _ws, _we, _ep, _amb, _gen, mixed_is_bf = mapper.resolve_interval_v3(
        track="mic",
        asr_start_ms=0,
        asr_end_ms=2000,
        fallback_now_ms=1_700_000_051_000,
        current_topic_epoch=1,
        is_final=True,
    )
    assert mixed_is_bf is True

    # 2) Finding 9: INTERLOCUTOR -> UNCERTAIN -> OWNER MUST flush before OWNER so Owner commercial speech stays suppressed
    flushed_turns: list[SemanticTurn] = []

    async def _collect_turn(turn: SemanticTurn) -> None:
        flushed_turns.append(turn)

    ep_buf = EpisodeBuffer()
    agg = TurnAggregator(
        session_id="sess_split",
        episode_buffer=ep_buf,
        on_mic_turn=_collect_turn,
        settle_ms=80,
    )
    await agg.ingest_final_utterance(
        Utterance(
            utterance_id="u_inter",
            session_id="sess_split",
            text="你们独立站多少钱？",
            speaker="interlocutor",
            track="mic",
            capture_start_wall_ms=10_000,
            capture_wall_ms=11_200,
            start_ms=0,
            end_ms=1200,
            is_final=True,
        ),
        context_version=1,
        topic_epoch=1,
    )
    await agg.ingest_final_utterance(
        Utterance(
            utterance_id="u_unc",
            session_id="sess_split",
            text="嗯对",
            speaker="uncertain",
            track="mic",
            capture_start_wall_ms=11_300,
            capture_wall_ms=11_700,
            start_ms=1300,
            end_ms=1700,
            is_final=True,
        ),
        context_version=1,
        topic_epoch=1,
    )
    await agg.ingest_final_utterance(
        Utterance(
            utterance_id="u_own",
            session_id="sess_split",
            text="我们标准报价不打折。",
            speaker="owner",
            track="mic",
            capture_start_wall_ms=11_800,
            capture_wall_ms=13_200,
            start_ms=1800,
            end_ms=3200,
            is_final=True,
        ),
        context_version=1,
        topic_epoch=1,
    )
    await agg.flush_now()
    await asyncio.sleep(0.05)
    assert len(flushed_turns) == 2
    assert flushed_turns[0].speaker == "interlocutor"
    assert flushed_turns[0].utterance_ids == ("u_inter", "u_unc")
    assert flushed_turns[1].speaker == "owner"
    assert flushed_turns[1].utterance_ids == ("u_own",)
    await agg.shutdown()

    # 3) Finding 10: Broken speaker backend never crashes classification
    class _ExplodingBackend:
        model_id = "onnx-broken"
        embedding_dim = 40

        def extract_embedding(self, pcm_bytes: bytes, sample_rate_hz: int = 16000) -> list[float] | None:
            raise RuntimeError("simulated_onnx_ort_crash")

    disc = SessionSpeakerDiscriminator(backend=_ExplodingBackend())
    assert disc.set_owner_voiceprint([0.25] * 40, model_id="onnx-broken", explicit=True)
    disc.record_mic_frame(b"\x10\x05" * 16000)
    role, conf, reason = await disc.classify_utterance_async(0, 1500, text="测试异常隔离")
    assert (role, conf, reason) == ("uncertain", 0.0, "speaker_backend_error")

    # 4) Finding 13: Merging older historical backfill into newer memory keeps updated_at_ms monotonic
    vault = MemoryVault(db_path=tmp_path / "mono.db", vault_dir=tmp_path / "mono_vault")
    newer_ts = 1_780_200_000_000
    older_ts = 1_780_100_000_000
    u_new = Utterance(
        utterance_id="u_new",
        session_id="s_new",
        text="星海客户确认独立站预算二十五万下周启动",
        speaker="interlocutor",
        track="mic",
        start_ms=0,
        end_ms=1500,
        is_final=True,
    )
    u_old = Utterance(
        utterance_id="u_old",
        session_id="s_old",
        text="星海客户初次沟通独立站改造意向",
        speaker="interlocutor",
        track="mic",
        start_ms=0,
        end_ms=1500,
        is_final=True,
    )
    out1 = vault.upsert_from_agent(
        session_id="s_new",
        category="client_project",
        title="星海客户独立站项目",
        summary="星海客户确认独立站预算二十五万下周启动",
        tags=["星海", "独立站"],
        source_utterance_id="u_new",
        source_quote="星海客户确认独立站预算二十五万下周启动",
        episode_utterances={"u_new": u_new},
        now_ms=newer_ts,
    )
    assert out1.action == "inserted"
    out2 = vault.upsert_from_agent(
        session_id="s_old",
        category="client_project",
        title="星海客户独立站项目",
        summary="星海客户初次沟通独立站改造意向",
        tags=["星海"],
        source_utterance_id="u_old",
        source_quote="星海客户初次沟通独立站改造意向",
        episode_utterances={"u_old": u_old},
        now_ms=older_ts,
    )
    assert out2.action == "merged"
    assert out2.item is not None
    assert out2.item.created_at_ms == newer_ts
    assert out2.item.updated_at_ms == newer_ts
    assert out2.item.source_quote == "星海客户确认独立站预算二十五万下周启动"
    vault.close()


def test_enrollment_dimension_validation_and_delayed_topic_reset_backfill_archival(
    tmp_path: Path,
) -> None:
    # Covers Finding 1 (burst backfill no-drop), Finding 3 (topic reset before HTTP ASR finishes),
    # and Finding 14 (enrollment dimension mismatch rejected without clobbering valid profile).
    def _delayed_asr_handler(request: httpx.Request) -> httpx.Response:
        time.sleep(0.05)
        return httpx.Response(200, json={"text": "远航外贸客户要求GEO方案下周三交付"})

    asr_provider = OpenAITranscriptionsAsrProvider(
        http_url="http://mock-asr.local/v1/audio/transcriptions",
        api_key="sk-test-asr",
        model="whisper-1",
        chunk_ms=1000,
        idle_flush_ms=120,
        transport=httpx.MockTransport(_delayed_asr_handler),
    )

    class _SimpleArchiveAgent:
        async def complete_tool_calls(
            self,
            *,
            messages: list[dict[str, Any]],
            tools: list[dict[str, Any]],
            max_tokens: int = 550,
        ) -> dict[str, Any]:
            if any(m.get("role") == "tool" for m in messages):
                return {"content": "done", "tool_calls": []}
            user_text = next((str(m.get("content") or "") for m in messages if m.get("role") == "user"), "")
            m_id = None
            import re as _re

            found = _re.search(r"- \[([^\]]+)\] \[麦克风/", user_text)
            if found:
                m_id = found.group(1)
            if not m_id:
                return {"content": "skip", "tool_calls": []}
            return {
                "content": "",
                "tool_calls": [
                    {
                        "id": "call_hist_topic",
                        "type": "function",
                        "function": {
                            "name": "upsert_memory",
                            "arguments": json.dumps(
                                {
                                    "category": "client_project",
                                    "title": "远航外贸GEO方案交付节点",
                                    "summary": "远航外贸客户要求GEO方案下周三交付",
                                    "tags": ["远航外贸", "GEO"],
                                    "source_utterance_id": m_id,
                                    "source_quote": "远航外贸客户要求GEO方案下周三交付",
                                },
                                ensure_ascii=False,
                            ),
                        },
                    }
                ],
            }

    vault = MemoryVault(db_path=tmp_path / "r1.db", vault_dir=tmp_path / "r1_vault")
    app = create_app(
        asr_provider=asr_provider,
        llm_provider=MockLlmProvider(),
        logger=PrivacySafeLogger(),
        memory_vault=vault,
        memory_agent_model=_SimpleArchiveAgent(),
    )

    with TestClient(app) as client:
        # Finding 14: Enroll valid 40-dim logmel-prosody-v3, then attempt invalid 16-dim under logmel-prosody-v3
        ok_resp = client.post(
            "/api/v1/speaker/enroll",
            json={"embedding": [0.2] * 40, "model_id": LOGMEL_PROSODY_MODEL_ID},
        )
        assert ok_resp.status_code == 200
        bad_resp = client.post(
            "/api/v1/speaker/enroll",
            json={"embedding": [0.2] * 16, "model_id": LOGMEL_PROSODY_MODEL_ID},
        )
        assert bad_resp.status_code == 422
        saved_prof = vault.load_speaker_profile()
        assert saved_prof is not None
        assert len(saved_prof[0]) == 40
        assert saved_prof[1] == LOGMEL_PROSODY_MODEL_ID

        # Finding 1 & Finding 3: Burst 160 backfill chunks (64ms each), then advance topic_epoch BEFORE HTTP ASR finishes!
        chunk_64ms = b"\x20\x08" * 1024
        with client.websocket_connect("/ws/sessions/sess_bf_topic") as ws:
            ws.send_json(
                {
                    "type": "session_start",
                    "protocol_version": 3,
                    "stream_epoch": 1,
                    "context_version": 1,
                    "topic_epoch": 1,
                    "ambient_auto": True,
                }
            )
            assert ws.receive_json()["type"] == "session_ack"
            for seq in range(1, 161):
                ws.send_bytes(
                    encode_v3_audio_frame(
                        1,
                        seq,
                        chunk_64ms,
                        track="mic",
                        capture_wall_ms=1_777_615_200_000 + seq * 64,
                        is_backfill=True,
                    )
                )
            # Advance topic immediately before delayed HTTP ASR completes!
            ws.send_json(
                {
                    "type": "context_update",
                    "context_version": 2,
                    "reset_topic": True,
                    "topic_epoch": 2,
                }
            )
            ws.send_json({"type": "session_end"})
            events: list[dict[str, Any]] = []
            while True:
                m = ws.receive_json()
                events.append(m)
                if m["type"] == "session_ended":
                    break

        ended = next(m for m in events if m["type"] == "session_ended")
        assert ended["last_acked_seq"] == 160
        assert ended["audio_gap_count"] == 0

        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            if len(vault.sync_changes(after_cursor=0, limit=20).memories) >= 1 and not app.state.memory_archival_service._tasks:
                break
            time.sleep(0.02)

    synced = vault.sync_changes(after_cursor=0, limit=20)
    assert len(synced.memories) == 1
    assert synced.memories[0].title == "远航外贸GEO方案交付节点"
    vault.close()


@pytest.mark.asyncio
async def test_round2_regressions_archival_saturation_mirror_pagination_compaction_and_close_deadlock(
    tmp_path: Path,
) -> None:
    """Round 2 P1-07, P1-09, P2-04, P2-06, P2-07 regressions."""
    from datetime import datetime, timezone
    from telecue_gateway.memory_agent import MemoryArchivalService
    from telecue_gateway.privacy import ALLOWED_EVENTS
    from telecue_gateway.providers import AsrEvent, OpenAITranscriptionsAsrStream

    # P2-07: New failure events are allowlisted in privacy logger
    assert "speaker_classify_failed" in ALLOWED_EVENTS
    assert "memory_archival_queue_full" in ALLOWED_EVENTS

    # P2-06: Bounded ASR event queue full at 256 does NOT deadlock close()
    stream = OpenAITranscriptionsAsrStream(
        endpoint_url="http://127.0.0.1:9999/v1/audio/transcriptions",
        api_key="test-key",
        model="whisper-1",
        session_id="sess_close_test",
    )
    for i in range(256):
        stream._event_queue.put_nowait(
            AsrEvent(utterance_id=f"u_{i}", text="x", start_ms=0, end_ms=10, is_final=False)
        )
    assert stream._event_queue.full()
    await asyncio.wait_for(stream.close(), timeout=1.0)

    # P1-07: Archival saturation beyond 32 pending LLM jobs still durably persists all episodes in SQLite!
    vault = MemoryVault(tmp_path / "r2_sat.db", vault_dir=tmp_path / "r2_vault")
    release_workers = asyncio.Event()

    class BlockingMemoryModel:
        async def complete_tool_calls(self, **kwargs: Any) -> dict[str, Any]:
            await release_workers.wait()
            return {"content": "ok", "tool_calls": []}

    archival = MemoryArchivalService(vault=vault, model=BlockingMemoryModel(), max_concurrency=2)
    profile = SellerProfile(owner_name="Windiro")
    for idx in range(34):
        utt = Utterance(
            utterance_id=f"u_sat_{idx}",
            session_id="sess_sat",
            text=f"客户确认第 {idx} 批次独立站上线排期与报价需求",
            speaker="interlocutor",
            track="mic",
            capture_wall_ms=1_777_615_200_000 + idx * 1000,
            topic_epoch=1,
            start_ms=idx * 100,
            end_ms=idx * 100 + 80,
            is_final=True,
        )
        archival.submit_episode(
            session_id="sess_sat",
            topic_epoch=1,
            reason="historical_backfill_flush",
            utterances=[utt],
            profile=profile,
        )
    assert len(archival._tasks) <= 32
    release_workers.set()
    await archival.drain()
    with vault._lock:
        ep_count = int(vault._conn.execute("SELECT COUNT(*) FROM episodes WHERE session_id = 'sess_sat'").fetchone()[0])
    assert ep_count == 34

    # P2-04: Compaction (>12 contributions from same session) sorts chronologically before overwriting quote
    contribs = [
        {
            "session_id": "sess_comp",
            "title": "客户交付",
            "summary": f"第 {i} 轮更新",
            "source_quote": f"第 {i} 轮原话",
            "source_utterance_id": f"u_{i}",
            "ts_ms": 1_777_600_000_000 + i * 10_000,
            "tags": ["geo"],
        }
        for i in range(1, 13)
    ]
    # Add an older 13th backfill contribution
    contribs.append(
        {
            "session_id": "sess_comp",
            "title": "客户交付",
            "summary": "历史回补旧版本",
            "source_quote": "最早的历史旧原话",
            "source_utterance_id": "u_old",
            "ts_ms": 1_777_500_000_000,
            "tags": ["geo"],
        }
    )
    compacted = MemoryVault._compact_contributions_preserving_sessions(contribs)
    assert len(compacted) == 1
    assert compacted[0]["source_quote"] == "第 12 轮原话"

    # P1-09: Mirror sync pages past 2,000 active memories without deleting oldest valid daily file!
    old_ts_ms = 1_704_067_200_000  # 2024-01-01
    new_ts_ms = 1_777_615_200_000
    with vault._lock:
        vault._conn.execute(
            """
            INSERT INTO memory_items (
                memory_id, cursor_seq, session_id, contributing_sessions_json, contributions_json,
                category, title, summary, tags_json, source_track, source_utterance_ids_json,
                source_quote, trust_level, status, grams, created_at_ms, updated_at_ms
            ) VALUES ('mem_hist_oldest', 1, 'sess_hist_oldest', '["sess_hist_oldest"]', '[]',
                      'knowledge_insight', '历史最早保留记忆', '2024 年首条有效长期记忆', '[]', 'mic', '[]',
                      '', 'verified_user', 'active', '', ?, ?)
            """,
            (old_ts_ms, old_ts_ms),
        )
        for i in range(2005):
            ts = new_ts_ms + i
            vault._conn.execute(
                """
                INSERT INTO memory_items (
                    memory_id, cursor_seq, session_id, contributing_sessions_json, contributions_json,
                    category, title, summary, tags_json, source_track, source_utterance_ids_json,
                    source_quote, trust_level, status, grams, created_at_ms, updated_at_ms
                ) VALUES (?, ?, 'sess_bulk', '["sess_bulk"]', '[]',
                          'knowledge_insight', ?, ?, '[]', 'mic', '[]',
                          '', 'verified_user', 'active', '', ?, ?)
                """,
                (f"mem_bulk_{i}", i + 10, f"批量记忆 {i}", f"内容 {i}", ts, ts),
            )
        vault._conn.commit()
    vault.sync_markdown_mirror()
    old_date_key = datetime.fromtimestamp(old_ts_ms / 1000.0, tz=timezone.utc).astimezone().strftime("%Y-%m-%d")
    assert (tmp_path / "r2_vault" / "daily" / f"{old_date_key}.md").exists()
    vault.close()

