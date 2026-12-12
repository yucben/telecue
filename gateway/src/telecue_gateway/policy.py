from __future__ import annotations

import re
import time
from dataclasses import dataclass

from telecue_gateway.domain import CommercialFact, SellerProfile

# Patterns matching concrete commercial commitments (discounts, exact prices, hard delivery/SLA promises).
_DISCOUNT_RE = re.compile(
    r"(?:打\s*[1-9](?:\.\d)?\s*折|[1-9]\d?\s*%\s*(?:off|折扣|优惠)|免费赠送|全免|免单|半价)",
    re.IGNORECASE,
)
_PRICE_QUOTE_RE = re.compile(
    r"(?:[¥￥$]\s*\d+(?:[.,]\d+)?(?:\s*[万千kKwW])?|\d+(?:\.\d+)?\s*(?:万元|万块|块钱|元/年|元/月|美元))",
    re.IGNORECASE,
)
_DELIVERY_PROMISE_RE = re.compile(
    r"(?:(?:保证|承诺|一定|可以|绝对|包)\s*(?:今天|明天|后天|本周|下周|\d+\s*(?:天|小时|周)).{0,8}(?:交付|上线|完成|搞定|发版)|99\.9\d?%\s*(?:SLA|可用性))",
    re.IGNORECASE,
)

# Explicit hedging / clarification markers showing the cue is advising NOT to promise or asking a question.
_SAFE_GUARD_MARKERS = (
    "不口头承诺",
    "不要承诺",
    "切勿承诺",
    "先确认",
    "先核实",
    "会后核实",
    "核实后再",
    "请确认",
    "请问",
    "追问",
    "反问",
    "未核准",
    "未审批",
    "按正式",
    "按标准",
    "不特批",
    "不要口头",
    "仅确认",
    "不接受口头",
)

SAFE_COMMERCIAL_FALLBACK_LINE = "先确认对方核心约束与审批边界，不口头承诺未核准报价或交期。"


@dataclass(frozen=True)
class PolicyValidationResult:
    safe_lines: list[str]
    downgraded: bool
    reason: str = ""


def _approved_fact_corpus(profile: SellerProfile, now_ms: int) -> str:
    parts: list[str] = []
    parts.extend(profile.capabilities)
    parts.extend(profile.pricing_boundaries)
    parts.extend(profile.delivery_boundaries)
    for fact in profile.commercial_facts:
        if not fact.approved:
            continue
        if fact.valid_until_ms is not None and now_ms > fact.valid_until_ms:
            continue
        parts.append(fact.approved_value)
        if fact.conditions:
            parts.append(fact.conditions)
    return "\n".join(parts)


def _line_has_unverified_claim(line: str, approved_corpus: str) -> str | None:
    stripped = line.strip()
    if not stripped:
        return None
    # Clarifying questions and explicit boundary reminders are safe.
    if stripped.endswith(("?", "？")) or any(marker in stripped for marker in _SAFE_GUARD_MARKERS):
        return None

    for kind, pattern in (
        ("unverified_discount", _DISCOUNT_RE),
        ("unverified_price_quote", _PRICE_QUOTE_RE),
        ("unverified_delivery_promise", _DELIVERY_PROMISE_RE),
    ):
        for match in pattern.finditer(stripped):
            token = match.group(0).strip()
            if token and token not in approved_corpus:
                return kind
    return None


def contains_unverified_commercial_claim(
    text: str,
    profile: SellerProfile,
    now_ms: int | None = None,
) -> bool:
    ts = now_ms if now_ms is not None else int(time.time() * 1000)
    corpus = _approved_fact_corpus(profile, ts)
    for line in text.splitlines():
        if _line_has_unverified_claim(line, corpus) is not None:
            return True
    return False


def validate_cue_commercial_safety(
    lines: list[str],
    profile: SellerProfile,
    now_ms: int | None = None,
) -> PolicyValidationResult:
    """Deterministically block unapproved commercial commitments before display (U4)."""
    ts = now_ms if now_ms is not None else int(time.time() * 1000)
    corpus = _approved_fact_corpus(profile, ts)

    kept: list[str] = []
    violations: list[str] = []
    for line in lines:
        violation = _line_has_unverified_claim(line, corpus)
        if violation is not None:
            violations.append(violation)
        elif line.strip():
            kept.append(line.strip()[:48])

    if not violations:
        return PolicyValidationResult(
            safe_lines=kept[:2] if kept else [SAFE_COMMERCIAL_FALLBACK_LINE[:48]],
            downgraded=False,
        )

    safe = [SAFE_COMMERCIAL_FALLBACK_LINE[:48]]
    if kept:
        safe.append(kept[0])
    return PolicyValidationResult(
        safe_lines=safe[:2],
        downgraded=True,
        reason=",".join(sorted(set(violations))),
    )
