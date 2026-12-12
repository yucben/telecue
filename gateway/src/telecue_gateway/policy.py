from __future__ import annotations

import re
import time
from dataclasses import dataclass

from telecue_gateway.domain import SellerProfile

# Concrete commercial commitments: discounts, prices (including plain 元/块/万), hard delivery/SLA.
_DISCOUNT_RE = re.compile(
    r"(?:打\s*[1-9](?:\.\d)?\s*折|[1-9]\d?\s*%\s*(?:off|折扣|优惠)|免费赠送|全免|免单|半价)",
    re.IGNORECASE,
)
_PRICE_QUOTE_RE = re.compile(
    r"(?:[¥￥$]\s*\d+(?:[.,]\d+)?(?:\s*[万千kKwW])?(?:/[年月天周])?|\d+(?:\.\d+)?\s*(?:万元|万块|块钱|元(?:/[年月天周])?|美元|美金|USD|RMB|CNY))",
    re.IGNORECASE,
)
_DELIVERY_PROMISE_RE = re.compile(
    r"(?:(?:保证|承诺|一定|可以|绝对|包)\s*(?:今天|明天|后天|本周|下周|\d+\s*(?:天|小时|周)).{0,8}(?:交付|上线|完成|搞定|发版)|99\.9\d?%\s*(?:SLA|可用性))",
    re.IGNORECASE,
)

# Direct negation markers that ONLY exempt a claim when immediately preceding it in the same clause.
_DIRECT_NEGATION_RE = re.compile(
    r"(?:不口头承诺|不要口头承诺|不要承诺|切勿承诺|勿承诺|不承诺|不特批|不接受口头|不口头报|不要报|绝不|严禁|禁止|不得|避免承诺)[^，。；！？,;!?\n]{0,8}$"
)

SAFE_COMMERCIAL_FALLBACK_LINE = "先确认对方核心约束与审批边界，不口头承诺未核准报价或交期。"


@dataclass(frozen=True)
class PolicyValidationResult:
    safe_lines: list[str]
    downgraded: bool
    reason: str = ""


def _normalize_token(token: str) -> str:
    return re.sub(r"\s+", "", token).lower()


def _extract_approved_commercial_tokens(profile: SellerProfile, now_ms: int) -> set[str]:
    """Extract exact normalized commercial tokens from approved, non-expired profile facts (P0-01)."""
    entries: list[str] = []
    entries.extend(profile.capabilities)
    entries.extend(profile.pricing_boundaries)
    entries.extend(profile.delivery_boundaries)
    for fact in profile.commercial_facts:
        if not fact.approved:
            continue
        if fact.valid_until_ms is not None and now_ms > fact.valid_until_ms:
            continue
        entries.append(fact.approved_value)
        if fact.conditions:
            entries.append(fact.conditions)

    approved_tokens: set[str] = set()
    for entry in entries:
        for pattern in (_DISCOUNT_RE, _PRICE_QUOTE_RE, _DELIVERY_PROMISE_RE):
            for match in pattern.finditer(entry):
                approved_tokens.add(_normalize_token(match.group(0)))
    return approved_tokens


def _line_has_unverified_claim(line: str, approved_tokens: set[str]) -> str | None:
    stripped = line.strip()
    if not stripped:
        return None

    for kind, pattern in (
        ("unverified_discount", _DISCOUNT_RE),
        ("unverified_price_quote", _PRICE_QUOTE_RE),
        ("unverified_delivery_promise", _DELIVERY_PROMISE_RE),
    ):
        for match in pattern.finditer(stripped):
            token = _normalize_token(match.group(0))
            if not token:
                continue
            # Only exempt when the exact claim is directly negated in the same clause (no question/whole-line bypass).
            prefix = stripped[: match.start()]
            if _DIRECT_NEGATION_RE.search(prefix):
                continue
            if token not in approved_tokens:
                return kind
    return None


def contains_unverified_commercial_claim(
    text: str,
    profile: SellerProfile,
    now_ms: int | None = None,
) -> bool:
    ts = now_ms if now_ms is not None else int(time.time() * 1000)
    approved_tokens = _extract_approved_commercial_tokens(profile, ts)
    for line in text.splitlines():
        if _line_has_unverified_claim(line, approved_tokens) is not None:
            return True
    return False


def validate_cue_commercial_safety(
    lines: list[str],
    profile: SellerProfile,
    now_ms: int | None = None,
) -> PolicyValidationResult:
    """Deterministically block unapproved commercial commitments before display (U4 / P0-01)."""
    ts = now_ms if now_ms is not None else int(time.time() * 1000)
    approved_tokens = _extract_approved_commercial_tokens(profile, ts)

    kept: list[str] = []
    violations: list[str] = []
    for line in lines:
        violation = _line_has_unverified_claim(line, approved_tokens)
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
