from __future__ import annotations

import hashlib
import json
import re
import time
from typing import Literal, Protocol

from pydantic import BaseModel, Field

from telecue_gateway.config import SlowChannelCircuitBreaker
from telecue_gateway.domain import CueEnvelope, SellerProfile, Utterance
from telecue_gateway.privacy import PrivacySafeLogger
from telecue_gateway.prompts import build_commercial_guardrail_block

CommitmentStatus = Literal["unconfirmed", "confirmed", "rejected"]


class CommitmentCandidate(BaseModel):
    commitment_id: str
    summary: str
    source_utterance_id: str
    source_quote: str
    confidence: float = Field(ge=0.0, le=1.0)
    status: CommitmentStatus = "unconfirmed"


class SellerReviewRequest(BaseModel):
    session_id: str = ""
    started_at_ms: int = Field(default=0, ge=0)
    ended_at_ms: int = Field(default=0, ge=0)
    utterances: list[Utterance] = Field(default_factory=list)
    cues: list[CueEnvelope] = Field(default_factory=list)
    seller_profile: SellerProfile = Field(default_factory=SellerProfile)


class SellerReviewResponse(BaseModel):
    session_id: str
    new_knowledge_and_blind_spots: list[str] = Field(default_factory=list)
    requirement_gaps_and_next_steps: list[str] = Field(default_factory=list)
    commitment_candidates: list[CommitmentCandidate] = Field(default_factory=list)
    seller_communication_upgrades: list[str] = Field(default_factory=list)
    used_fallback: bool = False
    channel: Literal["slow_llm", "deterministic_fallback"] = "deterministic_fallback"


class MarkdownExportRequest(BaseModel):
    review: SellerReviewResponse
    session_title: str = ""


class SlowSummaryProvider(Protocol):
    async def synthesize_review_json(self, messages: list[dict[str, str]]) -> str: ...


COMMITMENT_PATTERNS = re.compile(
    r"(发你|发给您|同步给你|周五|明天|下周|我来整理|我回去查|安排演示|给你报价|确认一下|补发|send you|follow up|by friday|tomorrow)",
    re.IGNORECASE,
)


def _normalize_quote(text: str) -> str:
    return re.sub(r"\s+", " ", text).strip().lower()


def verify_commitment_evidence(
    utterance_id: str,
    quote: str,
    utterances_by_id: dict[str, Utterance],
) -> bool:
    """Reject hallucinated or empty commitment quotes; require exact substring of referenced Utterance."""
    if not utterance_id or utterance_id not in utterances_by_id:
        return False
    src_utt = utterances_by_id[utterance_id]
    if src_utt.track == "playback" or src_utt.speaker == "media":
        return False
    norm_quote = _normalize_quote(quote)
    if len(norm_quote) < 2:
        return False
    norm_source = _normalize_quote(src_utt.text)
    return norm_quote in norm_source


def _normalize_whitespace(text: str) -> str:
    return re.sub(r"\s+", " ", text).strip()


def _stable_commitment_id(
    source_utterance_id: str,
    source_quote: str,
    summary: str = "",
) -> str:
    # Preserve case-sensitive commercial units (e.g., 100 Mb/s vs 100 MB/s) in commitment identity (P1-5).
    digest = hashlib.sha256(
        f"{source_utterance_id.strip()}::{_normalize_whitespace(source_quote)}::{_normalize_whitespace(summary)}".encode(
            "utf-8"
        )
    ).hexdigest()[:12]
    return f"cm_{digest}"


def build_seller_review_messages(request: SellerReviewRequest) -> list[dict[str, str]]:
    guardrails = build_commercial_guardrail_block(request.seller_profile)
    utt_block = "\n".join(
        f"- [{u.utterance_id}] ({u.speaker}, {u.start_ms}-{u.end_ms}ms): {u.text}"
        for u in request.utterances
    )
    cue_block = "\n".join(
        f"- [{c.cue_id}] ({c.category}, {c.topic_key}): {' / '.join(c.lines)}"
        for c in request.cues
    )
    system_prompt = (
        "You are Telecue's post-session Seller Review analyst.\n"
        "Return STRICT JSON with keys:\n"
        '{"new_knowledge_and_blind_spots": ["..."], '
        '"requirement_gaps_and_next_steps": ["..."], '
        '"commitment_candidates": [{"commitment_id": "cm_1", "summary": "...", '
        '"source_utterance_id": "utt_x", "source_quote": "verbatim quote", "confidence": 0.75}], '
        '"seller_communication_upgrades": ["..."]}\n'
        "Rules:\n"
        "- Every commitment candidate MUST reference an existing source_utterance_id and exact verbatim source_quote.\n"
        "- Respect commercial fact boundaries strictly.\n"
        f"{guardrails}"
    )
    user_prompt = (
        f"Session ID: {request.session_id}\n"
        f"Utterances:\n{utt_block or '(none)'}\n\n"
        f"Surfaced Cues:\n{cue_block or '(none)'}"
    )
    return [
        {"role": "system", "content": system_prompt},
        {"role": "user", "content": user_prompt},
    ]


def build_deterministic_review(request: SellerReviewRequest) -> SellerReviewResponse:
    """Deterministic local fallback when session is empty or slow LLM is unavailable."""
    if not request.utterances:
        return SellerReviewResponse(
            session_id=request.session_id,
            new_knowledge_and_blind_spots=["本次 Session 未采集到有效语音内容。"],
            requirement_gaps_and_next_steps=["下次沟通前先确认对方核心目标与决策时间线。"],
            commitment_candidates=[],
            seller_communication_upgrades=["保持主动追问对方真实约束，减少单向介绍。"],
            used_fallback=True,
            channel="deterministic_fallback",
        )

    blind_spots: list[str] = []
    req_gaps: list[str] = []
    commitments: list[CommitmentCandidate] = []
    upgrades: list[str] = []

    for cue in request.cues:
        summary_line = " ".join(cue.lines)
        if cue.category in ("blind_spot_rescue", "concept_decode"):
            blind_spots.append(f"[{cue.topic_key}] {summary_line}")
        elif cue.category == "requirement_probe":
            req_gaps.append(f"[{cue.topic_key}] {summary_line}")

    seen_ids: set[str] = set()
    for utt in request.utterances:
        if utt.track == "playback" or utt.speaker == "media":
            continue
        if COMMITMENT_PATTERNS.search(utt.text):
            summary = utt.text[:90]
            cid = _stable_commitment_id(utt.utterance_id, utt.text, summary)
            if cid in seen_ids:
                continue
            seen_ids.add(cid)
            confidence = 0.72 if utt.speaker == "owner" else 0.45
            commitments.append(
                CommitmentCandidate(
                    commitment_id=cid,
                    summary=summary,
                    source_utterance_id=utt.utterance_id,
                    source_quote=utt.text,
                    confidence=confidence,
                    status="unconfirmed",
                )
            )

    if not blind_spots:
        blind_spots.append("本次对话未触发显式盲区急救，可复查专业术语记录。")
    if not req_gaps:
        req_gaps.append("建议在下次跟进前补齐对方预算、验收标准与决策链信息。")
    upgrades.append("遇到超出已确认能力或报价边界的问题时，先用反问锁定约束再约定会后核实。")

    return SellerReviewResponse(
        session_id=request.session_id,
        new_knowledge_and_blind_spots=blind_spots,
        requirement_gaps_and_next_steps=req_gaps,
        commitment_candidates=commitments,
        seller_communication_upgrades=upgrades,
        used_fallback=True,
        channel="deterministic_fallback",
    )


def parse_review_json(
    raw_text: str,
    session_id: str,
    utterances: list[Utterance],
) -> SellerReviewResponse:
    stripped = raw_text.strip()
    if stripped.startswith("```"):
        lines = [line for line in stripped.splitlines() if not line.strip().startswith("```")]
        stripped = "\n".join(lines).strip()
    data = json.loads(stripped)
    if not isinstance(data, dict):
        raise ValueError("Review payload must be a JSON object")

    utterances_by_id = {u.utterance_id: u for u in utterances}
    raw_commitments = data.get("commitment_candidates") or []
    candidates: list[CommitmentCandidate] = []
    seen_ids: set[str] = set()
    for item in raw_commitments:
        if not isinstance(item, dict):
            continue
        source_utt_id = str(item.get("source_utterance_id") or "").strip()
        source_quote = str(item.get("source_quote") or "").strip()
        summary = str(item.get("summary") or "").strip()
        if not summary or not verify_commitment_evidence(source_utt_id, source_quote, utterances_by_id):
            # Drop fabricated, unreferenced, or empty commitment evidence at the boundary.
            continue
        # Enforce deterministic unique stable ID incorporating verified evidence AND distinct promise summary (P1-5).
        stable_id = _stable_commitment_id(source_utt_id, source_quote, summary)
        if stable_id in seen_ids:
            continue
        seen_ids.add(stable_id)
        candidates.append(
            CommitmentCandidate(
                commitment_id=stable_id,
                summary=summary,
                source_utterance_id=source_utt_id,
                source_quote=source_quote,
                confidence=max(0.0, min(1.0, float(item.get("confidence", 0.5)))),
                # Force unconfirmed at synthesis boundary per ADR-0002.
                status="unconfirmed",
            )
        )

    return SellerReviewResponse(
        session_id=session_id,
        new_knowledge_and_blind_spots=[
            str(x).strip() for x in (data.get("new_knowledge_and_blind_spots") or []) if str(x).strip()
        ],
        requirement_gaps_and_next_steps=[
            str(x).strip() for x in (data.get("requirement_gaps_and_next_steps") or []) if str(x).strip()
        ],
        commitment_candidates=candidates,
        seller_communication_upgrades=[
            str(x).strip() for x in (data.get("seller_communication_upgrades") or []) if str(x).strip()
        ],
        used_fallback=False,
        channel="slow_llm",
    )


async def generate_seller_review(
    request: SellerReviewRequest,
    *,
    slow_provider: SlowSummaryProvider | None,
    circuit_breaker: SlowChannelCircuitBreaker,
    logger: PrivacySafeLogger,
    slow_health_url: str | None = None,
    slow_health_path: str = "/models",
    slow_api_key: str = "",
) -> SellerReviewResponse:
    started = time.perf_counter()
    if not request.utterances or slow_provider is None or circuit_breaker.is_open:
        result = build_deterministic_review(request)
        logger.log(
            "seller_review_generated",
            session_id=request.session_id,
            utterance_count=len(request.utterances),
            cue_count=len(request.cues),
            channel=result.channel,
            elapsed_ms=round((time.perf_counter() - started) * 1000.0, 2),
        )
        return result

    if slow_health_url:
        healthy = await circuit_breaker.probe_health(
            base_url=slow_health_url,
            health_path=slow_health_path,
            api_key=slow_api_key,
        )
        if not healthy:
            result = build_deterministic_review(request)
            logger.log(
                "seller_review_generated",
                session_id=request.session_id,
                utterance_count=len(request.utterances),
                cue_count=len(request.cues),
                channel=result.channel,
                reason="slow_health_probe_failed",
                elapsed_ms=round((time.perf_counter() - started) * 1000.0, 2),
            )
            return result

    messages = build_seller_review_messages(request)
    try:
        raw_json = await slow_provider.synthesize_review_json(messages)
        result = parse_review_json(
            raw_json,
            session_id=request.session_id,
            utterances=request.utterances,
        )
        circuit_breaker.record_success()
    except Exception:
        circuit_breaker.record_failure()
        result = build_deterministic_review(request)

    logger.log(
        "seller_review_generated",
        session_id=request.session_id,
        utterance_count=len(request.utterances),
        cue_count=len(request.cues),
        channel=result.channel,
        elapsed_ms=round((time.perf_counter() - started) * 1000.0, 2),
    )
    return result


def render_review_markdown(review: SellerReviewResponse, session_title: str = "") -> str:
    """Render deterministic, copy-ready Markdown for a Seller Session Review."""
    heading = session_title.strip() or f"Session {review.session_id}"
    lines = [
        f"# Telecue Seller Review: {heading}",
        "",
        f"- Session ID: `{review.session_id}`",
        f"- Synthesis Channel: `{review.channel}`",
        "",
        "## New Knowledge & Blind Spots",
    ]
    if review.new_knowledge_and_blind_spots:
        lines.extend(f"- {item}" for item in review.new_knowledge_and_blind_spots)
    else:
        lines.append("- None recorded.")

    lines.extend(["", "## Requirement Gaps & Next Steps"])
    if review.requirement_gaps_and_next_steps:
        lines.extend(f"- {item}" for item in review.requirement_gaps_and_next_steps)
    else:
        lines.append("- None recorded.")

    lines.extend(["", "## Owner Commitments"])
    if review.commitment_candidates:
        badge_map = {
            "confirmed": "[x] Confirmed",
            "unconfirmed": "[ ] Unconfirmed",
            "rejected": "[-] Rejected",
        }
        for item in review.commitment_candidates:
            badge = badge_map.get(item.status, "[ ] Unconfirmed")
            pct = int(round(item.confidence * 100))
            lines.append(f"- {badge} ({pct}% confidence) {item.summary}")
            lines.append(f"  > Source (`{item.source_utterance_id}`): {item.source_quote}")
    else:
        lines.append("- No commitment candidates extracted.")

    lines.extend(["", "## Seller Communication Upgrades"])
    if review.seller_communication_upgrades:
        lines.extend(f"- {item}" for item in review.seller_communication_upgrades)
    else:
        lines.append("- None recorded.")

    return "\n".join(lines) + "\n"
