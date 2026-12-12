from __future__ import annotations

import json
from pathlib import Path

import httpx
import pytest

from telecue_gateway.audio_decode import decode_audio_slice
from telecue_gateway.config import (
    GatewaySettings,
    SlowChannelCircuitBreaker,
    validate_fast_channel_endpoint,
)
from telecue_gateway.domain import CueGenerationRequest, SellerProfile, Utterance
from telecue_gateway.eval_cli import run_replay_eval
from telecue_gateway.providers import (
    OpenAICompatibleLlmProvider,
    ProviderConfigError,
    parse_merged_cue_json,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
LOCAL_FIXTURE = REPO_ROOT / "素材" / "2026年11月24日 11点15分.m4a"


def test_fast_channel_rejects_magpie_and_tunneled_endpoints() -> None:
    with pytest.raises(ValueError, match="forbidden on the latency-critical fast Cue channel"):
        validate_fast_channel_endpoint("https://magpie.example.com/v1")

    with pytest.raises(ValueError, match="forbidden on the latency-critical fast Cue channel"):
        validate_fast_channel_endpoint("https://demo.ngrok.io/v1")

    with pytest.raises(ValueError, match="forbidden on the latency-critical fast Cue channel"):
        GatewaySettings(
            fast_llm_provider="openai_compatible",
            fast_llm_base_url="https://api.example.com/v1",
            fast_llm_is_tunneled=True,
        )

    # Slow channel allows Magpie endpoints without error.
    cfg = GatewaySettings(
        fast_llm_provider="openai_compatible",
        fast_llm_base_url="https://api.deepseek.com/v1",
        slow_llm_provider="openai_compatible",
        slow_llm_base_url="https://magpie-tunnel.internal.example/v1",
    )
    assert cfg.slow_llm_base_url == "https://magpie-tunnel.internal.example/v1"


@pytest.mark.asyncio
async def test_slow_channel_circuit_breaker_opens_after_failures() -> None:
    breaker = SlowChannelCircuitBreaker(failure_threshold=2, recovery_timeout_sec=60.0)

    def failing_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(503)

    async with httpx.AsyncClient(transport=httpx.MockTransport(failing_handler)) as client:
        assert await breaker.probe_health("https://magpie.example/v1", client=client) is False
        assert breaker.is_open is False
        assert await breaker.probe_health("https://magpie.example/v1", client=client) is False
        assert breaker.is_open is True


@pytest.mark.asyncio
async def test_openai_compatible_llm_adapter_parses_sse_and_validates_key() -> None:
    req = CueGenerationRequest(
        trace_id="tr_1",
        session_id="sess_1",
        trigger_utterance_id="utt_1",
        recent_utterances=[
            Utterance(
                utterance_id="utt_1",
                session_id="sess_1",
                text="能做本地私有化部署吗？",
                start_ms=0,
                end_ms=1500,
            )
        ],
        seller_profile=SellerProfile(capabilities=["云端标准版"]),
        context_version=1,
    )

    no_key_provider = OpenAICompatibleLlmProvider(
        base_url="https://api.deepseek.com/v1",
        api_key="",
        model="deepseek-chat",
    )
    with pytest.raises(ProviderConfigError):
        async for _ in no_key_provider.stream_merged_gate_and_cue(req):
            pass

    payload = json.dumps(
        {
            "should_cue": True,
            "topic_key": "on_prem_deployment",
            "category": "blind_spot_rescue",
            "priority": 90,
            "lines": ["目前仅确认云端标准版，不承诺私有化。", "追问：私有化是法规要求还是内网隔离？"],
        },
        ensure_ascii=False,
    )
    sse_body = (
        f'data: {{"choices":[{{"delta":{{"content":{json.dumps(payload[:30])}}}}}]}}\n\n'
        f'data: {{"choices":[{{"delta":{{"content":{json.dumps(payload[30:])}}}}}]}}\n\n'
        "data: [DONE]\n\n"
    ).encode("utf-8")

    def sse_handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path.endswith("/chat/completions")
        return httpx.Response(200, content=sse_body, headers={"content-type": "text/event-stream"})

    provider = OpenAICompatibleLlmProvider(
        base_url="https://api.deepseek.com/v1",
        api_key="test-key",
        model="deepseek-chat",
        transport=httpx.MockTransport(sse_handler),
    )
    chunks = [c async for c in provider.stream_merged_gate_and_cue(req)]
    # Incremental SSE deltas emitted before final parsed metadata chunk
    assert len(chunks) >= 2
    assert chunks[0].done is False
    assert chunks[-1].done is True
    assert chunks[-1].should_cue is True
    assert chunks[-1].topic_key == "on_prem_deployment"
    assert chunks[-1].category == "blind_spot_rescue"
    assert "云端标准版" in chunks[-1].delta


def test_parse_merged_cue_json_handles_markdown_fences_and_rejects_malformed() -> None:
    fenced = '```json\n{"should_cue": false, "topic_key": "chit_chat", "category": "concept_decode", "priority": 20, "lines": []}\n```'
    parsed = parse_merged_cue_json(fenced)
    assert parsed.should_cue is False
    assert parsed.topic_key == "chit_chat"

    with pytest.raises(Exception):
        parse_merged_cue_json("NOT JSON AT ALL")


@pytest.mark.skipif(not LOCAL_FIXTURE.exists(), reason="Local private .m4a fixture not present")
def test_slice0_real_m4a_decode_and_replay_eval(tmp_path: Path) -> None:
    frames, decoded = decode_audio_slice(
        LOCAL_FIXTURE,
        start_sec=5.0,
        duration_sec=6.0,
        frame_ms=100,
    )
    assert decoded.sample_rate_hz == 16000
    assert decoded.frame_count >= 50
    assert 5000 <= decoded.duration_ms <= 6500
    assert all(len(f) > 0 for f in frames)

    summary = run_replay_eval(
        audio_path=LOCAL_FIXTURE,
        out_dir=tmp_path,
        mode="mock",
        start_sec=5.0,
        duration_sec=6.0,
        trigger_every_sec=3.0,
        default_feedback="up",
    )
    assert summary.decoded_duration_ms >= 5000
    assert summary.utterances_received >= 1
    assert summary.cues_received >= 1
    assert summary.llm_first_token_p50_ms is not None
    assert summary.feedback_counts["up"] == summary.cues_received
    assert Path(summary.report_path).exists()
