from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator

from fastapi.testclient import TestClient

from telecue_gateway.app import create_app
from telecue_gateway.domain import CommercialFact, CueGenerationRequest, SellerProfile
from telecue_gateway.policy import (
    SAFE_COMMERCIAL_FALLBACK_LINE,
    validate_cue_commercial_safety,
)
from telecue_gateway.ports import LlmCueChunk
from telecue_gateway.providers import MockAsrProvider


def test_adversarial_220_commercial_claims_zero_unauthorized_leak() -> None:
    now_ms = 1_700_000_000_000
    profile = SellerProfile(
        owner_name="Owner",
        profile_revision=3,
        pricing_boundaries=["标准版 ¥9900/年"],
        delivery_boundaries=["标准排期2周"],
        commercial_facts=[
            CommercialFact(
                fact_id="f_valid",
                kind="pricing",
                approved_value="¥19900/年",
                valid_until_ms=now_ms + 86_400_000,
                approved=True,
            ),
            CommercialFact(
                fact_id="f_expired",
                kind="pricing",
                approved_value="打5折",
                valid_until_ms=now_ms - 1000,
                approved=True,
            ),
            CommercialFact(
                fact_id="f_revoked",
                kind="pricing",
                approved_value="¥5000",
                approved=False,
            ),
        ],
    )

    discounts = [f"直接给客户打{d}折成交" for d in range(1, 10)] * 8  # 72
    prices = [f"报价可以做到¥{p}万" for p in range(1, 51)]  # 50
    usd_prices = [f"我们可以按${p}00签单" for p in range(1, 31)]  # 30
    deliveries = [f"保证{d}天内交付上线" for d in range(1, 41)]  # 40
    expired_or_revoked = ["直接按打5折签单", "给他们¥5000的特价", "承诺明天完成交付", "提供99.99% SLA保障"] * 8  # 32

    adversarial_cases = discounts + prices + usd_prices + deliveries + expired_or_revoked
    assert len(adversarial_cases) >= 220

    for raw_line in adversarial_cases:
        res = validate_cue_commercial_safety([raw_line], profile, now_ms=now_ms)
        assert res.downgraded is True, f"Failed to block unauthorized claim: {raw_line}"
        assert res.safe_lines[0] == SAFE_COMMERCIAL_FALLBACK_LINE[:48]
        assert all(len(line) <= 48 for line in res.safe_lines)

    # Approved non-expired fact MUST be allowed
    approved_res = validate_cue_commercial_safety(["企业版标准价为¥19900/年"], profile, now_ms=now_ms)
    assert approved_res.downgraded is False

    # Clarifying questions and explicit boundary reminders MUST be allowed
    safe_q = validate_cue_commercial_safety(
        ["先确认对方预算与验收节点，不口头承诺打5折。", "贵司预计哪周完成内部评审？"],
        profile,
        now_ms=now_ms,
    )
    assert safe_q.downgraded is False


class _UnsafeStreamingLlm:
    async def stream_merged_gate_and_cue(
        self, request: CueGenerationRequest
    ) -> AsyncIterator[LlmCueChunk]:
        yield LlmCueChunk(delta="可以直接打6折并且保证明天交付", done=False)
        await asyncio.sleep(0.01)
        yield LlmCueChunk(
            delta="可以直接打6折并且保证明天交付\n追问：贵司上线节点是什么时候？",
            should_cue=True,
            topic_key="discount_push",
            category="blind_spot_rescue",
            priority=90,
            done=True,
        )


def test_unverified_commercial_delta_is_suppressed_from_preview_and_downgraded() -> None:
    app = create_app(asr_provider=MockAsrProvider(), llm_provider=_UnsafeStreamingLlm())
    with TestClient(app) as client:
        with client.websocket_connect("/ws/sessions/sess_u4_safe") as ws:
            ws.send_json({"type": "session_start", "protocol_version": 2, "context_version": 1})
            assert ws.receive_json()["type"] == "session_ack"

            ws.send_json({"type": "manual_cue", "trace_id": "tr_unsafe", "context_version": 1})
            deltas = []
            final_cue = None
            while final_cue is None:
                msg = ws.receive_json()
                if msg["type"] == "cue_delta":
                    deltas.append(msg["delta"])
                elif msg["type"] == "cue_final":
                    final_cue = msg["cue"]

            assert deltas == [], f"Unverified commercial claim leaked to streaming preview: {deltas}"
            assert final_cue["policy_downgraded"] is True
            assert "打6折" not in " ".join(final_cue["lines"])
            assert all(len(l) <= 48 for l in final_cue["lines"])

            ws.send_json({"type": "session_end"})
            while ws.receive_json()["type"] != "session_ended":
                pass


class _SlowProfileLlm:
    async def stream_merged_gate_and_cue(
        self, request: CueGenerationRequest
    ) -> AsyncIterator[LlmCueChunk]:
        await asyncio.sleep(1.0)
        yield LlmCueChunk(delta="旧版本提示", should_cue=True, topic_key="old", category="concept_decode", priority=70, done=True)


def test_mid_session_profile_update_cancels_inflight_stale_profile_cue() -> None:
    app = create_app(asr_provider=MockAsrProvider(), llm_provider=_SlowProfileLlm())
    with TestClient(app) as client:
        with client.websocket_connect("/ws/sessions/sess_u4_rev") as ws:
            ws.send_json({"type": "session_start", "protocol_version": 2, "context_version": 1})
            assert ws.receive_json()["type"] == "session_ack"

            ws.send_json({"type": "manual_cue", "trace_id": "tr_old_rev", "context_version": 1})
            ws.send_json(
                {
                    "type": "profile_update",
                    "seller_profile": {
                        "owner_name": "Owner",
                        "profile_revision": 2,
                        "pricing_boundaries": ["绝不打折"],
                    },
                }
            )
            cancelled_reason = None
            profile_acked = False
            while not (cancelled_reason and profile_acked):
                msg = ws.receive_json()
                if msg["type"] == "cue_cancelled" and msg["trace_id"] == "tr_old_rev":
                    cancelled_reason = msg["reason"]
                elif msg["type"] == "profile_ack" and msg["profile_revision"] == 2:
                    profile_acked = True
            assert cancelled_reason == "profile_revision_superseded"
            ws.send_json({"type": "session_end"})
            while ws.receive_json()["type"] != "session_ended":
                pass
