from __future__ import annotations

from fastapi import FastAPI

from telecue_gateway.app import create_app
from telecue_gateway.config import GatewaySettings, SlowChannelCircuitBreaker
from telecue_gateway.fast_cue import FastCueConfig
from telecue_gateway.memory_agent import OpenAIMemoryAgentModel
from telecue_gateway.memory_vault import MemoryVault
from telecue_gateway.privacy import install_transport_log_redaction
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

    vault = MemoryVault(
        db_path=cfg.memory_db_path or ":memory:",
        vault_dir=cfg.memory_vault_dir or None,
    )
    memory_agent_model = (
        OpenAIMemoryAgentModel(
            slow_provider=slow_tool_llm,
            fast_provider=fast_tool_llm,
            circuit_breaker=breaker,
        )
        if (slow_tool_llm is not None or fast_tool_llm is not None)
        else None
    )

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
    )


app = build_runtime_app()
