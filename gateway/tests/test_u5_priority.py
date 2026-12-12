from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator

from fastapi.testclient import TestClient

from telecue_gateway.app import create_app
from telecue_gateway.domain import CueGenerationRequest
from telecue_gateway.ports import LlmCueChunk
from telecue_gateway.providers import MockAsrProvider


class _DelayedLlm:
    async def stream_merged_gate_and_cue(
        self, request: CueGenerationRequest
    ) -> AsyncIterator[LlmCueChunk]:
        await asyncio.sleep(0.08)
        yield LlmCueChunk(
            delta=f"响应-{request.trace_id}",
            should_cue=True,
            topic_key="priority_check",
            category="requirement_probe",
            priority=90 if request.manual_trigger else 60,
            done=True,
        )


def test_auto_cue_never_cancels_inflight_manual_rescue() -> None:
    app = create_app(asr_provider=MockAsrProvider(), llm_provider=_DelayedLlm())
    with TestClient(app) as client:
        with client.websocket_connect("/ws/sessions/sess_u5_prio") as ws:
            ws.send_json({"type": "session_start", "protocol_version": 2, "context_version": 1})
            assert ws.receive_json()["type"] == "session_ack"

            # Start manual rescue, then fire auto_live while manual is in flight
            ws.send_json({"type": "manual_cue", "trace_id": "tr_manual_1", "context_version": 1})
            ws.send_json(
                {
                    "type": "auto_cue",
                    "trace_id": "tr_auto_1",
                    "context_version": 1,
                    "mode": "auto_live",
                }
            )

            cancelled_auto = False
            completed_manual = False
            while not (cancelled_auto and completed_manual):
                msg = ws.receive_json()
                if msg["type"] == "cue_cancelled" and msg["trace_id"] == "tr_auto_1":
                    assert msg["reason"] == "preempted_by_higher_priority_request"
                    cancelled_auto = True
                elif msg["type"] == "cue_final" and msg["cue"]["trace_id"] == "tr_manual_1":
                    assert msg["cue"]["source"] == "manual"
                    completed_manual = True

            # After manual completes, auto_live is allowed and emits source == "auto_live"
            ws.send_json(
                {
                    "type": "auto_cue",
                    "trace_id": "tr_auto_2",
                    "context_version": 1,
                    "mode": "auto_live",
                }
            )
            while True:
                msg = ws.receive_json()
                if msg["type"] == "cue_final":
                    assert msg["cue"]["trace_id"] == "tr_auto_2"
                    assert msg["cue"]["source"] == "auto_live"
                    break

            ws.send_json({"type": "session_end"})
            while ws.receive_json()["type"] != "session_ended":
                pass
