from __future__ import annotations

import asyncio
import time
import uuid
from collections.abc import Callable
from typing import Literal, Protocol

from pydantic import BaseModel, Field

from telecue_gateway.config import SlowChannelCircuitBreaker
from telecue_gateway.domain import SellerProfile
from telecue_gateway.privacy import PrivacySafeLogger

TrustLevel = Literal["approved_profile", "session_memory", "external_unverified"]
EvidenceDisposition = Literal["context_cache", "review_candidate", "discarded"]


class Evidence(BaseModel):
    evidence_id: str
    session_id: str
    trigger_utterance_id: str
    topic_key: str
    context_version: int
    profile_revision: int
    summary: str
    source_refs: list[str] = Field(default_factory=list)
    verified_at_ms: int
    valid_until_ms: int
    trust_level: TrustLevel = "external_unverified"
    disposition: EvidenceDisposition = "review_candidate"


class RetrievedSnippet(BaseModel):
    summary: str
    source_ref: str
    trust_level: TrustLevel = "approved_profile"


class EvidenceRetriever(Protocol):
    async def retrieve(
        self,
        query: str,
        profile: SellerProfile,
        limit: int = 3,
    ) -> list[RetrievedSnippet]: ...


class SearchTool(Protocol):
    async def search(self, query: str, timeout_sec: float = 4.0) -> list[RetrievedSnippet]: ...


class DeepReasoner(Protocol):
    async def analyze(self, query: str, snippets: list[RetrievedSnippet]) -> str: ...


class ProfileKeywordRetriever:
    """Zero-dependency local retriever over approved SellerProfile capabilities and CommercialFacts."""

    async def retrieve(
        self,
        query: str,
        profile: SellerProfile,
        limit: int = 3,
    ) -> list[RetrievedSnippet]:
        tokens = [t.strip().lower() for t in query.split() if len(t.strip()) >= 2]
        hits: list[RetrievedSnippet] = []
        now_ms = int(time.time() * 1000)

        for fact in profile.commercial_facts:
            if not fact.approved:
                continue
            if fact.valid_until_ms is not None and now_ms > fact.valid_until_ms:
                continue
            haystack = f"{fact.kind} {fact.approved_value} {fact.conditions}".lower()
            if not tokens or any(tok in haystack for tok in tokens) or fact.kind in query.lower():
                hits.append(
                    RetrievedSnippet(
                        summary=f"[{fact.kind}] {fact.approved_value}"
                        + (f" ({fact.conditions})" if fact.conditions else ""),
                        source_ref=f"commercial_fact:{fact.fact_id}",
                        trust_level="approved_profile",
                    )
                )
        for idx, cap in enumerate(profile.capabilities):
            if not tokens or any(tok in cap.lower() for tok in tokens):
                hits.append(
                    RetrievedSnippet(
                        summary=cap,
                        source_ref=f"profile_capability:{idx}",
                        trust_level="approved_profile",
                    )
                )
        return hits[:limit]


class AsyncDeepPipeline:
    """In-process isolated async slow pipeline (U6).

    Never mutates active live Cue slots and never blocks the fast Cue path.
    """

    def __init__(
        self,
        retriever: EvidenceRetriever | None = None,
        search_tool: SearchTool | None = None,
        reasoner: DeepReasoner | None = None,
        circuit_breaker: SlowChannelCircuitBreaker | None = None,
        logger: PrivacySafeLogger | None = None,
        max_concurrency: int = 2,
        evidence_ttl_ms: int = 90_000,
        retrieve_timeout_sec: float = 3.0,
        search_timeout_sec: float = 4.0,
        reason_timeout_sec: float = 8.0,
        clock_ms: Callable[[], int] | None = None,
    ) -> None:
        self._retriever = retriever or ProfileKeywordRetriever()
        self._search_tool = search_tool
        self._reasoner = reasoner
        self._breaker = circuit_breaker or SlowChannelCircuitBreaker()
        self._logger = logger or PrivacySafeLogger()
        self._sem = asyncio.Semaphore(max(1, max_concurrency))
        self._ttl_ms = evidence_ttl_ms
        self._retrieve_timeout_sec = retrieve_timeout_sec
        self._search_timeout_sec = search_timeout_sec
        self._reason_timeout_sec = reason_timeout_sec
        self._clock_ms = clock_ms or (lambda: int(time.time() * 1000))
        self._context_cache: list[Evidence] = []
        self._review_candidates: list[Evidence] = []
        self._tasks: set[asyncio.Task[Evidence]] = set()

    def active_context_evidence(
        self,
        *,
        context_version: int,
        profile_revision: int,
    ) -> list[Evidence]:
        now = self._clock_ms()
        valid = [
            ev
            for ev in self._context_cache
            if ev.disposition == "context_cache"
            and ev.context_version == context_version
            and ev.profile_revision == profile_revision
            and ev.valid_until_ms > now
        ]
        return valid[-4:]

    def review_candidates(self) -> list[Evidence]:
        return list(self._review_candidates)

    def submit_research(
        self,
        *,
        session_id: str,
        trigger_utterance_id: str,
        topic_key: str,
        query: str,
        profile: SellerProfile,
        context_version: int,
        current_context_version_fn: Callable[[], int],
        current_profile_revision_fn: Callable[[], int],
        allow_external_search: bool = False,
        on_complete: Callable[[Evidence], None] | None = None,
    ) -> asyncio.Task[Evidence]:
        task = asyncio.create_task(
            self._execute_task(
                session_id=session_id,
                trigger_utterance_id=trigger_utterance_id,
                topic_key=topic_key,
                query=query,
                profile=profile,
                context_version=context_version,
                current_context_version_fn=current_context_version_fn,
                current_profile_revision_fn=current_profile_revision_fn,
                allow_external_search=allow_external_search,
                on_complete=on_complete,
            )
        )
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    async def shutdown(self) -> None:
        for task in list(self._tasks):
            if not task.done():
                task.cancel()
        if self._tasks:
            await asyncio.gather(*list(self._tasks), return_exceptions=True)
        self._tasks.clear()

    async def _execute_task(
        self,
        *,
        session_id: str,
        trigger_utterance_id: str,
        topic_key: str,
        query: str,
        profile: SellerProfile,
        context_version: int,
        current_context_version_fn: Callable[[], int],
        current_profile_revision_fn: Callable[[], int],
        allow_external_search: bool,
        on_complete: Callable[[Evidence], None] | None,
    ) -> Evidence:
        async with self._sem:
            snippets: list[RetrievedSnippet] = []
            try:
                async with asyncio.timeout(self._retrieve_timeout_sec):
                    snippets.extend(await self._retriever.retrieve(query, profile, limit=3))
            except Exception as exc:
                self._logger.log("deep_retrieve_error", session_id=session_id, error_code=type(exc).__name__)

            # Bounded single read-only search tool call with hard enforced timeout (U6 / P1-09).
            if allow_external_search is True and self._search_tool is not None and not self._breaker.is_open:
                try:
                    async with asyncio.timeout(self._search_timeout_sec):
                        ext = await self._search_tool.search(
                            query.strip()[:160],
                            timeout_sec=self._search_timeout_sec,
                        )
                    for item in ext[:2]:
                        # External search results are NEVER promoted to approved_profile facts.
                        snippets.append(
                            RetrievedSnippet(
                                summary=item.summary[:200],
                                source_ref=item.source_ref,
                                trust_level="external_unverified",
                            )
                        )
                except Exception as exc:
                    self._breaker.record_failure()
                    self._logger.log("deep_search_error", session_id=session_id, error_code=type(exc).__name__)

            source_refs = [s.source_ref for s in snippets if s.source_ref.strip()]
            summary = ""
            if snippets:
                if self._reasoner is not None and not self._breaker.is_open:
                    try:
                        async with asyncio.timeout(self._reason_timeout_sec):
                            summary = (await self._reasoner.analyze(query, snippets)).strip()[:240]
                        self._breaker.record_success()
                    except Exception as exc:
                        self._breaker.record_failure()
                        self._logger.log("deep_reason_error", session_id=session_id, error_code=type(exc).__name__)
                        summary = "; ".join(s.summary for s in snippets[:2])[:240]
                else:
                    summary = "; ".join(s.summary for s in snippets[:2])[:240]

            now_ms = self._clock_ms()
            if not source_refs or not summary:
                disposition: EvidenceDisposition = "discarded"
            elif (
                context_version == current_context_version_fn()
                and profile.profile_revision == current_profile_revision_fn()
            ):
                disposition = "context_cache"
            else:
                disposition = "review_candidate"

            trust_level: TrustLevel = (
                "approved_profile"
                if snippets and all(s.trust_level == "approved_profile" for s in snippets)
                else "external_unverified"
            )
            ev = Evidence(
                evidence_id=f"ev_{uuid.uuid4().hex[:10]}",
                session_id=session_id,
                trigger_utterance_id=trigger_utterance_id,
                topic_key=topic_key,
                context_version=context_version,
                profile_revision=profile.profile_revision,
                summary=summary,
                source_refs=source_refs,
                verified_at_ms=now_ms,
                valid_until_ms=now_ms + self._ttl_ms,
                trust_level=trust_level,
                disposition=disposition,
            )

            if disposition == "context_cache":
                self._context_cache.append(ev)
                if len(self._context_cache) > 8:
                    del self._context_cache[:-8]
            elif disposition == "review_candidate":
                self._review_candidates.append(ev)
                if len(self._review_candidates) > 20:
                    del self._review_candidates[:-20]

            if on_complete is not None:
                on_complete(ev)
            return ev
