from __future__ import annotations

import re
import time
from dataclasses import dataclass

from telecue_gateway.domain import SellerProfile

# Concrete commercial commitments: Arabic & Chinese discounts with strict boundaries across whitespace & decimals (B02/B19).
_DISCOUNT_RE = re.compile(
    r"(?:(?<![\d.一二三四五六七八九十零两半点])(?:打\s*)?(?:\d+(?:\s*\.\s*\d+)?(?:\s+\d+)*|(?<!一波)[一二三四五六七八九十零两半点]+(?:\s+[一二三四五六七八九十零两半点]+)*)\s*折"
    r"|(?<![\d.])\d+(?:\.\d+)?\s*%\s*(?:off|折扣|优惠)"
    r"|免费赠送|全免|免单|半价)",
    re.IGNORECASE,
)

_CN_DIGIT_MAP: dict[str, int] = {
    "零": 0,
    "一": 1,
    "二": 2,
    "两": 2,
    "三": 3,
    "四": 4,
    "五": 5,
    "六": 6,
    "七": 7,
    "八": 8,
    "九": 9,
}


def _canonical_discount_token(raw: str) -> str | None:
    """Normalize equivalent Chinese/Arabic discount expressions to exact 4-decimal folded value; return None if invalid/ambiguous (B19)."""
    s = re.sub(r"\s+", "", raw).lower()
    if s in ("半价", "打半折", "半折"):
        return "discount:5.0000"
    if s in ("免费赠送", "全免", "免单"):
        return f"discount:{s}"
    m_pct = re.fullmatch(r"(\d+(?:\.\d+)?)%(?:off|折扣|优惠)", s)
    if m_pct:
        pct_off = float(m_pct.group(1))
        if pct_off <= 0.0 or pct_off >= 100.0:
            return None
        fold = round((100.0 - pct_off) / 10.0, 4)
        return f"discount:{fold:.4f}"
    if not s.endswith("折"):
        return None
    core = s[:-1]
    if core.startswith("打"):
        core = core[1:]
    if not core:
        return None
    if core == "半":
        return "discount:5.0000"
    if re.fullmatch(r"[1-9]\.\d{1,4}", core):
        val = float(core)
        return f"discount:{val:.4f}" if 0.0 < val < 10.0 else None
    if re.fullmatch(r"[1-9]\d{0,3}", core):
        val = float(core) if len(core) == 1 else float(f"{core[0]}.{core[1:]}")
        return f"discount:{val:.4f}" if 0.0 < val < 10.0 else None
    if core.count("点") > 1 or core.startswith("点") or core.endswith("点"):
        return None
    cleaned_cn = core.replace("点", "")
    if not cleaned_cn or len(cleaned_cn) > 4:
        return None
    if all(ch in _CN_DIGIT_MAP for ch in cleaned_cn):
        digits = "".join(str(_CN_DIGIT_MAP[ch]) for ch in cleaned_cn)
        if digits[0] == "0":
            return None
        val = float(digits) if len(digits) == 1 else float(f"{digits[0]}.{digits[1:]}")
        return f"discount:{val:.4f}" if 0.0 < val < 10.0 else None
    return None
_PRICE_QUOTE_RE = re.compile(
    r"(?:[¥￥$]\s*\d+(?:[.,]\d+)?(?:\s*[万千kKwW])?(?:/[年月天周])?"
    r"|\d+(?:\.\d+)?\s*(?:万元|万块|块钱|块(?:/[年月天周])?|元(?:/[年月天周])?|美元|美金|USD|RMB|CNY))",
    re.IGNORECASE,
)
_DELIVERY_PROMISE_RE = re.compile(
    r"(?:(?:保证|承诺|一定|可以|绝对|包)\s*(?:今天|明天|后天|本周|下周|\d+\s*(?:天|小时|周)).{0,8}(?:交付|上线|完成|搞定|发版)"
    r"|99\.9\d?%\s*(?:SLA|可用性))",
    re.IGNORECASE,
)

# Prohibition markers that invert polarity — entries containing these NEVER authorize commercial values (P0-01).
_PROHIBITION_MARKERS = (
    "禁止",
    "严禁",
    "不得",
    "不能",
    "不可",
    "不接受",
    "不口头",
    "不要",
    "切勿",
    "勿",
    "绝不",
    "不承诺",
    "不特批",
    "不支持",
    "无审批",
    "未审批",
    "未核准",
)

# Direct negation must immediately precede the matched claim (0-2 neutral chars max, no conjunction/affirmation).
_DIRECT_NEGATION_RE = re.compile(
    r"(?:不口头承诺|不要口头承诺|不要承诺|切勿承诺|勿承诺|不承诺|不特批|不接受口头|不口头报|不要报|绝不|严禁|禁止|不得|避免承诺)[^\s，。；！？,;!?\n但可给按直接]{0,2}$"
)

SAFE_COMMERCIAL_FALLBACK_LINE = "先确认对方核心约束与审批边界，不口头承诺未核准报价或交期。"


@dataclass(frozen=True)
class PolicyValidationResult:
    safe_lines: list[str]
    downgraded: bool
    reason: str = ""


def _normalize_token(token: str) -> str:
    canon = _canonical_discount_token(token)
    if canon is not None:
        return canon
    return re.sub(r"\s+", "", token).lower()


def _is_prohibitive_clause(text: str, match_start: int) -> bool:
    """Return True if the clause containing the token expresses a prohibition rather than an approval."""
    clause_start = max(
        text.rfind("，", 0, match_start),
        text.rfind("。", 0, match_start),
        text.rfind("；", 0, match_start),
        text.rfind(",", 0, match_start),
        text.rfind(";", 0, match_start),
        text.rfind("\n", 0, match_start),
    )
    prefix_clause = text[clause_start + 1 : match_start]
    return any(marker in prefix_clause for marker in _PROHIBITION_MARKERS)


def _extract_approved_commercial_tokens(profile: SellerProfile, now_ms: int) -> set[str]:
    """Extract exact normalized positive commercial tokens; never treat prohibitions/conditions as approvals (P0-01)."""
    approved_tokens: set[str] = set()

    # 1. Explicit approved non-expired CommercialFacts (approved_value ONLY, never conditions).
    for fact in profile.commercial_facts:
        if not fact.approved:
            continue
        if fact.valid_until_ms is not None and now_ms > fact.valid_until_ms:
            continue
        val = fact.approved_value
        for pattern in (_DISCOUNT_RE, _PRICE_QUOTE_RE, _DELIVERY_PROMISE_RE):
            for match in pattern.finditer(val):
                if not _is_prohibitive_clause(val, match.start()):
                    if pattern is _DISCOUNT_RE:
                        canon = _canonical_discount_token(match.group(0))
                        if canon is not None:
                            approved_tokens.add(canon)
                    else:
                        approved_tokens.add(_normalize_token(match.group(0)))

    # 2. Positive clauses in SellerProfile boundary lists (prohibitive clauses explicitly excluded).
    for entry in (*profile.capabilities, *profile.pricing_boundaries, *profile.delivery_boundaries):
        for pattern in (_DISCOUNT_RE, _PRICE_QUOTE_RE, _DELIVERY_PROMISE_RE):
            for match in pattern.finditer(entry):
                if not _is_prohibitive_clause(entry, match.start()):
                    if pattern is _DISCOUNT_RE:
                        canon = _canonical_discount_token(match.group(0))
                        if canon is not None:
                            approved_tokens.add(canon)
                    else:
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
            prefix = stripped[: match.start()]
            if _DIRECT_NEGATION_RE.search(prefix):
                continue
            if pattern is _DISCOUNT_RE:
                # Fail closed on unsupported or ambiguous discount formats (B19).
                canon = _canonical_discount_token(match.group(0))
                if canon is None or canon not in approved_tokens:
                    return kind
                continue
            token = _normalize_token(match.group(0))
            if not token:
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
