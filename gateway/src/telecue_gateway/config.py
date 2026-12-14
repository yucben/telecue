from __future__ import annotations

import ipaddress
import time
from typing import Literal
from urllib.parse import urlparse

import httpx
from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

TUNNEL_HOST_MARKERS = (
    "magpie",
    "ngrok",
    "trycloudflare",
    "frp.",
    ".frp",
    "natapp",
    "cpolar",
    "sakurafrp",
)


def should_trust_env_proxy(url: str) -> bool:
    """Bypass system HTTP/SOCKS proxies for loopback and RFC1918 private-network endpoints."""
    parsed = urlparse(url.strip())
    host = (parsed.hostname or "").lower()
    if not host or host in ("localhost", "localhost.localdomain"):
        return False
    try:
        ip = ipaddress.ip_address(host)
        return not (ip.is_loopback or ip.is_private or ip.is_link_local)
    except ValueError:
        return True


def is_tunneled_endpoint(url: str) -> bool:
    """Detect NAT-tunneled / Magpie reverse-proxy hostnames."""
    parsed = urlparse(url.strip())
    host = (parsed.hostname or "").lower()
    if not host:
        return False
    return any(marker in host for marker in TUNNEL_HOST_MARKERS)


def validate_fast_channel_endpoint(url: str, *, is_tunneled: bool = False) -> str:
    """Reject tunneled or Magpie reverse-proxy endpoints on the fast Cue channel."""
    normalized = url.strip().rstrip("/")
    if not normalized.startswith(("http://", "https://")):
        raise ValueError("Fast LLM base URL must start with http:// or https://")
    if is_tunneled or is_tunneled_endpoint(normalized):
        raise ValueError(
            "Tunneled or Magpie reverse-proxy endpoints are forbidden on the latency-critical "
            "fast Cue channel; configure them on slow_llm_base_url instead."
        )
    return normalized


class GatewaySettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="TELECUE_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # Optional bearer/query token required when exposing gateway beyond localhost.
    gateway_auth_token: str = ""

    asr_provider: Literal["dashscope", "openai_transcriptions", "mock"] = "mock"
    asr_api_key: str = ""
    asr_ws_url: str = "wss://dashscope.aliyuncs.com/api-ws/v1/inference/"
    asr_http_url: str = ""
    asr_model: str = "paraformer-realtime-v2"
    asr_chunk_ms: int = Field(default=2000, ge=400, le=10000)
    asr_language: str = "zh"

    fast_llm_provider: Literal["openai_compatible", "mock"] = "mock"
    fast_llm_base_url: str = "https://api.deepseek.com/v1"
    fast_llm_api_key: str = ""
    fast_llm_model: str = "deepseek-chat"
    fast_llm_is_tunneled: bool = False

    slow_llm_provider: Literal["openai_compatible", "mock"] = "mock"
    slow_llm_base_url: str | None = None
    slow_llm_api_key: str = ""
    slow_llm_model: str = ""
    slow_llm_health_path: str = "/models"
    slow_llm_timeout_sec: float = Field(default=30.0, gt=0)

    fast_cue_deadline_ms: int = Field(default=3500, ge=100, le=15000)
    cue_ttl_ms: int = Field(default=15000, ge=1000, le=60000)

    memory_db_path: str = ".data/gateway.db"
    memory_vault_dir: str = ".data/vault"
    episode_silence_archive_ms: int = Field(default=10000, ge=500, le=120000)
    speaker_onnx_model_path: str = ""

    @model_validator(mode="after")
    def _validate_routing_boundaries(self) -> GatewaySettings:
        if self.fast_llm_provider != "mock":
            self.fast_llm_base_url = validate_fast_channel_endpoint(
                self.fast_llm_base_url,
                is_tunneled=self.fast_llm_is_tunneled,
            )
        return self


class SlowChannelCircuitBreaker:
    """Health-check circuit breaker protecting slow/Magpie endpoints."""

    def __init__(
        self,
        failure_threshold: int = 2,
        recovery_timeout_sec: float = 30.0,
    ) -> None:
        self._failure_threshold = failure_threshold
        self._recovery_timeout_sec = recovery_timeout_sec
        self._consecutive_failures = 0
        self._opened_at: float | None = None

    @property
    def is_open(self) -> bool:
        if self._opened_at is None:
            return False
        if (time.monotonic() - self._opened_at) >= self._recovery_timeout_sec:
            return False
        return True

    def record_success(self) -> None:
        self._consecutive_failures = 0
        self._opened_at = None

    def record_failure(self) -> None:
        self._consecutive_failures += 1
        if self._consecutive_failures >= self._failure_threshold:
            self._opened_at = time.monotonic()

    async def probe_health(
        self,
        base_url: str,
        health_path: str = "/models",
        api_key: str = "",
        client: httpx.AsyncClient | None = None,
    ) -> bool:
        """Check endpoint reachability (2xx only). Never resets synthesis failure counts."""
        url = f"{base_url.rstrip('/')}/{health_path.lstrip('/')}"
        headers = {"Authorization": f"Bearer {api_key}"} if api_key else {}
        owns_client = client is None
        http = client or httpx.AsyncClient(
            timeout=3.0,
            trust_env=should_trust_env_proxy(base_url),
        )
        try:
            resp = await http.get(url, headers=headers)
            if 200 <= resp.status_code < 300:
                return True
            self.record_failure()
            return False
        except httpx.HTTPError:
            self.record_failure()
            return False
        finally:
            if owns_client:
                await http.aclose()
