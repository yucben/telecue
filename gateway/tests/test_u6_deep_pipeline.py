from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator

import pytest
from fastapi.testclient import TestClient

from telecue_gateway.app import create_app
from telecue_gateway.deep_pipeline import AsyncDeepPipeline, RetrievedSnippet
from telecue_gateway.domain import CommercialFact, CueGenerationRequest, SellerProfile
from telecue_gateway.ports import LlmCueChunk
from telecue_gateway.providers import MockAsrProvider


class _BlockingSearchTool:
    def __init__(self, delay_sec: float = 0.0, snippets: list[RetrievedSnippet] | None = None) -> None:
        self.delay_sec = delay_sec
        self.snippets = snippets or [
            RetrievedSnippet(summary="竞品A近期推出入门版", source_ref="https://example.invalid/compA")
        ]
        self.calls = 0

    async def search(self, query: str, timeout_sec: float = 4.0) -> list[RetrievedSnippet]:
        self.calls += 1
        if self.delay_sec > 0:
            await asyncio.sleep(self.delay_sec)
        return self.snippets


class _RecordingFastLlm:
    def __init__(self) -> None:
        self.requests: list[CueGenerationRequest] = []

    async def stream_merged_gate_and_cue(
        self, request: CueGenerationRequest
    ) -> AsyncIterator[LlmCueChunk]:
        self.requests.append(request)
        yield LlmCueChunk(
            delta="按已核准事实回应并确认需求",
            should_cue=True,
            topic_key="deep_check",
            category="requirement_probe",
            priority=85,
            done=True,
        )


@pytest.mark.asyncio
async def test_deep_pipeline_routes_active_to_cache_stale_to_review_and_discards_sourceless() -> None:
    search = _BlockingSearchTool()
    pipeline = AsyncDeepPipeline(search_tool=search)
    profile = SellerProfile(
        owner_name="Owner",
        profile_revision=2,
        commercial_facts=[
            CommercialFact(fact_id="cf1", kind="capability", approved_value="支持私有化部署", approved=True)
        ],
    )

    # 1. Active topic -> context_cache, external search capped at 1 call and stays external_unverified
    ctx_ver = 1
    ev1 = await pipeline.submit_research(
        session_id="s1",
        trigger_utterance_id="u1",
        topic_key="competitor",
        query="私有化部署 竞品A",
        profile=profile,
        context_version=1,
        current_context_version_fn=lambda: ctx_ver,
        current_profile_revision_fn=lambda: 2,
        allow_external_search=True,
    )
    assert search.calls == 1
    assert ev1.disposition == "context_cache"
    assert ev1.trust_level == "external_unverified"
    assert len(pipeline.active_context_evidence(context_version=1, profile_revision=2)) == 1

    # 2. Topic switched mid-flight -> routes to review_candidate, NOT context_cache
    ctx_ver = 2
    ev2 = await pipeline.submit_research(
        session_id="s1",
        trigger_utterance_id="u2",
        topic_key="old_topic",
        query="私有化部署",
        profile=profile,
        context_version=1,
        current_context_version_fn=lambda: ctx_ver,
        current_profile_revision_fn=lambda: 2,
        allow_external_search=False,
    )
    assert ev2.disposition == "review_candidate"
    assert ev2.trust_level == "approved_profile"
    assert len(pipeline.review_candidates()) == 1

    # 3. Sourceless result -> discarded
    empty_pipeline = AsyncDeepPipeline(
        search_tool=_BlockingSearchTool(snippets=[RetrievedSnippet(summary="无来源猜测", source_ref="")]),
    )
    ev3 = await empty_pipeline.submit_research(
        session_id="s1",
        trigger_utterance_id="u3",
        topic_key="unknown",
        query="完全无关查询词",
        profile=SellerProfile(),
        context_version=1,
        current_context_version_fn=lambda: 1,
        current_profile_revision_fn=lambda: 1,
        allow_external_search=True,
    )
    assert ev3.disposition == "discarded"


def test_slow_channel_stall_never_blocks_fast_cue_and_cached_evidence_enriches_next_cue() -> None:
    fast_llm = _RecordingFastLlm()
    slow_search = _BlockingSearchTool(delay_sec=2.0)
    app = create_app(
        asr_provider=MockAsrProvider(),
        llm_provider=fast_llm,
        search_tool=slow_search,
    )

    with TestClient(app) as client:
        with client.websocket_connect("/ws/sessions/sess_u6_iso") as ws:
            ws.send_json(
                {
                    "type": "session_start",
                    "protocol_version": 2,
                    "context_version": 1,
                    "seller_profile": {
                        "owner_name": "Owner",
                        "profile_revision": 1,
                        "commercial_facts": [
                            {
                                "fact_id": "f_soc2",
                                "kind": "capability",
                                "approved_value": "SOC2 Type I 审计已完成",
                                "approved": True,
                            }
                        ],
                    },
                }
            )
            assert ws.receive_json()["type"] == "session_ack"

            # Trigger a stalled slow research task (2s external search)
            ws.send_json(
                {
                    "type": "deep_research",
                    "topic_key": "soc2",
                    "query": "SOC2",
                    "context_version": 1,
                    "allow_external_search": True,
                }
            )
            assert ws.receive_json()["type"] == "deep_research_accepted"

            # Immediately trigger fast manual cue -> MUST complete well under 0.5s despite 2s slow stall!
            t0 = time.perf_counter()
            ws.send_json({"type": "manual_cue", "trace_id": "tr_fast_iso", "context_version": 1})
            while ws.receive_json()["type"] != "cue_final":
                pass
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            assert elapsed_ms < 500.0

            # Trigger fast local-only research (instant profile fact retrieval) -> enriches subsequent manual cue
            ws.send_json(
                {
                    "type": "deep_research",
                    "topic_key": "soc2_local",
                    "query": "SOC2",
                    "context_version": 1,
                    "allow_external_search": False,
                }
            )
            assert ws.receive_json()["type"] == "deep_research_accepted"
            time.sleep(0.05)

            ws.send_json({"type": "manual_cue", "trace_id": "tr_enriched", "context_version": 1})
            while ws.receive_json()["type"] != "cue_final":
                pass

            ws.send_json({"type": "session_end"})
            while ws.receive_json()["type"] != "session_ended":
                pass

    assert len(fast_llm.requests) == 2
    assert any("SOC2" in ev["summary"] for ev in fast_llm.requests[1].verified_evidence)
