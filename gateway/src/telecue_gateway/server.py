from __future__ import annotations

from pathlib import Path

from fastapi import FastAPI

from telecue_gateway.app import create_app
from telecue_gateway.config import GatewaySettings, SlowChannelCircuitBreaker
from telecue_gateway.fast_cue import FastCueConfig
from telecue_gateway.memory_agent import OpenAIMemoryAgentModel
from telecue_gateway.memory_vault import MemoryVault
from telecue_gateway.privacy import install_transport_log_redaction
from telecue_gateway.speaker import build_speaker_backend
from telecue_gateway.providers import (
    DashScopeParaformerAsrProvider,
    MockAsrProvider,
    MockLlmProvider,
    OpenAICompatibleLlmProvider,
    OpenAITranscriptionsAsrProvider,
)


class _OpenAISlowSummaryAdapter:
    def __init__(self, provider: OpenAICompatibleLlmProvider) -> None:
        self._provider = provider

    async def synthesize_review_json(self, messages: list[dict[str, str]]) -> str:
        return await self._provider.complete_json(messages)

    async def aclose(self) -> None:
        await self._provider.aclose()


def build_runtime_app(settings: GatewaySettings | None = None) -> FastAPI:
    install_transport_log_redaction()
    cfg = settings or GatewaySettings()

    if cfg.asr_provider == "dashscope":
        asr_provider = DashScopeParaformerAsrProvider(
            ws_url=cfg.asr_ws_url,
            api_key=cfg.asr_api_key,
            model=cfg.asr_model,
        )
    elif cfg.asr_provider == "openai_transcriptions":
        asr_provider = OpenAITranscriptionsAsrProvider(
            http_url=cfg.asr_http_url,
            api_key=cfg.asr_api_key,
            model=cfg.asr_model,
            chunk_ms=cfg.asr_chunk_ms,
            language=cfg.asr_language,
        )
    else:
        asr_provider = MockAsrProvider()

    fast_tool_llm: OpenAICompatibleLlmProvider | None = None
    if cfg.fast_llm_provider == "openai_compatible":
        fast_tool_llm = OpenAICompatibleLlmProvider(
            base_url=cfg.fast_llm_base_url,
            api_key=cfg.fast_llm_api_key,
            model=cfg.fast_llm_model,
            enforce_fast_channel_boundary=True,
            is_tunneled=cfg.fast_llm_is_tunneled,
        )
        llm_provider = fast_tool_llm
    else:
        llm_provider = MockLlmProvider()

    breaker = SlowChannelCircuitBreaker()
    slow_summary_provider = None
    slow_health_url = None
    slow_tool_llm: OpenAICompatibleLlmProvider | None = None
    if cfg.slow_llm_provider == "openai_compatible" and cfg.slow_llm_base_url:
        slow_tool_llm = OpenAICompatibleLlmProvider(
            base_url=cfg.slow_llm_base_url,
            api_key=cfg.slow_llm_api_key,
            model=cfg.slow_llm_model or cfg.fast_llm_model,
            timeout_sec=cfg.slow_llm_timeout_sec,
            enforce_fast_channel_boundary=False,
        )
        slow_summary_provider = _OpenAISlowSummaryAdapter(slow_tool_llm)
        slow_health_url = cfg.slow_llm_base_url

    gateway_root = Path(__file__).resolve().parents[2]
    raw_db = (cfg.memory_db_path or "").strip()
    if not raw_db or raw_db == ":memory:":
        resolved_db: str | Path = ":memory:"
    else:
        db_candidate = Path(raw_db).expanduser()
        resolved_db = db_candidate if db_candidate.is_absolute() else (gateway_root / db_candidate)

    raw_vault = (cfg.memory_vault_dir or "").strip()
    if not raw_vault or resolved_db == ":memory:":
        resolved_vault: Path | None = None
    else:
        vault_candidate = Path(raw_vault).expanduser()
        resolved_vault = vault_candidate if vault_candidate.is_absolute() else (gateway_root / vault_candidate)

    vault = MemoryVault(
        db_path=resolved_db,
        vault_dir=resolved_vault,
    )
    # P2-5: Isolate Memory Agent circuit breaker from live slow-summary/deep-assist breaker,
    # and never spill background transcripts onto the latency-critical fast_tool_llm when slow_tool_llm is configured!
    memory_agent_breaker = SlowChannelCircuitBreaker()
    memory_agent_model = (
        OpenAIMemoryAgentModel(
            slow_provider=slow_tool_llm,
            fast_provider=None if slow_tool_llm is not None else fast_tool_llm,
            circuit_breaker=memory_agent_breaker,
        )
        if (slow_tool_llm is not None or fast_tool_llm is not None)
        else None
    )

    speaker_backend = build_speaker_backend(cfg.speaker_onnx_model_path)

    return create_app(
        asr_provider=asr_provider,
        llm_provider=llm_provider,
        fast_cue_config=FastCueConfig(
            deadline_ms=cfg.fast_cue_deadline_ms,
            cue_ttl_ms=cfg.cue_ttl_ms,
        ),
        slow_summary_provider=slow_summary_provider,
        slow_circuit_breaker=breaker,
        slow_health_url=slow_health_url,
        slow_health_path=cfg.slow_llm_health_path,
        slow_api_key=cfg.slow_llm_api_key,
        gateway_auth_token=cfg.gateway_auth_token,
        memory_vault=vault,
        memory_agent_model=memory_agent_model,
        episode_silence_archive_ms=cfg.episode_silence_archive_ms,
        speaker_backend=speaker_backend,
    )


app = build_runtime_app()
