from __future__ import annotations

import json
import logging

from fastapi.testclient import TestClient

from telecue_gateway.app import create_app
from telecue_gateway.config import SlowChannelCircuitBreaker
from telecue_gateway.privacy import PrivacySafeLogger
from telecue_gateway.providers import MockAsrProvider, MockLlmProvider


class FakeSlowSummaryProvider:
    def __init__(self, payload: str | None = None, fail: bool = False) -> None:
        self._payload = payload
        self._fail = fail
        self.calls: list[list[dict[str, str]]] = []

    async def synthesize_review_json(self, messages: list[dict[str, str]]) -> str:
        self.calls.append(messages)
        if self._fail:
            raise RuntimeError("Magpie tunnel timeout")
        assert self._payload is not None
        return self._payload


class ListHandler(logging.Handler):
    def __init__(self) -> None:
        super().__init__()
        self.messages: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.messages.append(record.getMessage())


def test_post_session_review_forces_unconfirmed_commitments_and_redacts_logs() -> None:
    secret_quote = "周五下班前我把详细报价和私有化方案发给你"
    slow = FakeSlowSummaryProvider(
        payload=json.dumps(
            {
                "new_knowledge_and_blind_spots": ["对方提到了跨境合规审计要求"],
                "requirement_gaps_and_next_steps": ["确认对方试点团队人数与上线时间"],
                "commitment_candidates": [
                    {
                        "commitment_id": "cm_1",
                        "summary": "周五前发送报价与方案",
                        "source_utterance_id": "utt_9",
                        "source_quote": secret_quote,
                        "confidence": 0.88,
                        "status": "confirmed",  # Boundary MUST force unconfirmed!
                    }
                ],
                "seller_communication_upgrades": ["先反问核心痛点再展开技术架构"],
            },
            ensure_ascii=False,
        )
    )
    py_logger = logging.getLogger("telecue.test.review.privacy")
    py_logger.setLevel(logging.INFO)
    py_logger.propagate = False
    handler = ListHandler()
    py_logger.handlers = [handler]

    app = create_app(
        asr_provider=MockAsrProvider(),
        llm_provider=MockLlmProvider(),
        slow_summary_provider=slow,
        logger=PrivacySafeLogger(py_logger),
    )
    client = TestClient(app)

    resp = client.post(
        "/api/v1/sessions/sess_rev_1/review",
        json={
            "utterances": [
                {
                    "utterance_id": "utt_9",
                    "session_id": "sess_rev_1",
                    "text": secret_quote,
                    "speaker": "owner",
                    "start_ms": 1000,
                    "end_ms": 4200,
                }
            ],
            "seller_profile": {
                "owner_name": "Alex",
                "pricing_boundaries": ["标准定价不打折"],
            },
        },
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["channel"] == "slow_llm"
    assert body["used_fallback"] is False
    assert len(body["commitment_candidates"]) == 1
    cm = body["commitment_candidates"][0]
    assert cm["status"] == "unconfirmed"
    assert cm["source_quote"] == secret_quote
    assert cm["confidence"] == 0.88

    # Guardrails injected into slow summary prompt
    assert "标准定价不打折" in slow.calls[0][0]["content"]

    # Export Markdown after confirming the commitment
    body["commitment_candidates"][0]["status"] = "confirmed"
    md_resp = client.post(
        "/api/v1/sessions/sess_rev_1/export-markdown",
        json={"session_title": "海外客户初谈", "review": body},
    )
    assert md_resp.status_code == 200
    md = md_resp.json()["markdown"]
    assert "# Telecue Seller Review: 海外客户初谈" in md
    assert "[x] Confirmed (88% confidence)" in md
    assert secret_quote in md

    # Privacy audit: no log line contains verbatim quote
    assert len(handler.messages) >= 2
    for log_line in handler.messages:
        assert "周五下班前" not in log_line
        assert "私有化方案" not in log_line


def test_review_falls_back_cleanly_on_empty_malformed_or_open_breaker() -> None:
    malformed_provider = FakeSlowSummaryProvider(payload="NOT VALID JSON {{{")
    breaker = SlowChannelCircuitBreaker(failure_threshold=1, recovery_timeout_sec=60.0)
    app = create_app(
        asr_provider=MockAsrProvider(),
        llm_provider=MockLlmProvider(),
        slow_summary_provider=malformed_provider,
        slow_circuit_breaker=breaker,
    )
    client = TestClient(app)

    # Empty session uses deterministic fallback immediately without tripping breaker
    empty_resp = client.post("/api/v1/sessions/sess_empty/review", json={"utterances": []})
    assert empty_resp.status_code == 200
    assert empty_resp.json()["used_fallback"] is True
    assert breaker.is_open is False

    # Malformed slow provider output falls back deterministically and opens circuit breaker
    bad_resp = client.post(
        "/api/v1/sessions/sess_bad/review",
        json={
            "utterances": [
                {
                    "utterance_id": "utt_1",
                    "session_id": "sess_bad",
                    "text": "明天我发你演示视频",
                    "speaker": "owner",
                    "start_ms": 0,
                    "end_ms": 2000,
                }
            ]
        },
    )
    assert bad_resp.status_code == 200
    data = bad_resp.json()
    assert data["used_fallback"] is True
    assert data["channel"] == "deterministic_fallback"
    assert len(data["commitment_candidates"]) == 1
    assert data["commitment_candidates"][0]["status"] == "unconfirmed"
    assert breaker.is_open is True
