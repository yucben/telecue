from __future__ import annotations

import re
import time
from dataclasses import dataclass

from telecue_gateway.domain import SellerProfile

# Concrete commercial commitments: unified Arabic/Chinese discount grammar + closed allowlist on trailing 折半 + 对折/折半/promo isolation (B02/B19/B23/R4-B01/R5-B1..B3).
_DISCOUNT_NUM_CHARS = r"\d.一二三四五六七八九十零两半点"
_HALF_STEP_NEXT_ALLOW_RE = (
    r"(?=$|[\s，。！？；、,.!?;:)\]）】\"”'’—\-]"
    r"|(?:优惠|折扣|力度|水平|标准|成交|结算|签约|拿走|给您|给你|给到"
    r"|的价格|的优惠|的折扣|的|了|呢|吧|啊|呀|嘛|左右|上下|以内|以上|以下|起|封顶))"
)
_DISCOUNT_DETECT_RE = re.compile(
    rf"(?:(?<![{_DISCOUNT_NUM_CHARS}])(?:打\s*)?(?<!一波)[{_DISCOUNT_NUM_CHARS}]+(?:\s+[{_DISCOUNT_NUM_CHARS}]+)*\s*折(?:半{_HALF_STEP_NEXT_ALLOW_RE})?"
    r"|打\s*对\s*折"
    rf"|(?<![{_DISCOUNT_NUM_CHARS}针面核比校反绝应相])对\s*折(?!(?:扣|旧|中(?!间)|衷|服(?!务)|射|返(?!现|利|还|点)|线|叠(?!加)))"
    rf"|(?<![{_DISCOUNT_NUM_CHARS}曲转挫周波弯百千])(?:打\s*)?折\s*半(?!(?:查找|搜索|插入|法|年|载|月|个|周|星期|天|日|宿|夜|小时|钟头|分钟|秒|季|学期|期))"
    r"|(?<![\d.])\d+(?:\.\d+)?\s*%\s*(?:off|折扣|优惠)"
    r"|免费赠送|全免|免单|半价|半买半送|半卖半送|买一送一)",
    re.IGNORECASE,
)
# Strict closed-allowlist regex for extracting APPROVED discounts from SellerProfile / CommercialFact (B7-1):
# "打折半年" / "折半年付款" / "打折半个月" must NEVER authorize 5折!
_DISCOUNT_APPROVAL_RE = re.compile(
    rf"(?:(?<![{_DISCOUNT_NUM_CHARS}])(?:打\s*)?(?<!一波)[{_DISCOUNT_NUM_CHARS}]+(?:\s+[{_DISCOUNT_NUM_CHARS}]+)*\s*折(?:半{_HALF_STEP_NEXT_ALLOW_RE})?"
    rf"|(?<![{_DISCOUNT_NUM_CHARS}针面核比校反绝应相])(?:打\s*)?对\s*折{_HALF_STEP_NEXT_ALLOW_RE}"
    rf"|(?<![{_DISCOUNT_NUM_CHARS}打曲转挫周波弯百千])折\s*半{_HALF_STEP_NEXT_ALLOW_RE}"
    r"|(?<![\d.])\d+(?:\.\d+)?\s*%\s*(?:off|折扣|优惠)"
    r"|免费赠送|全免|免单|半价|半买半送|半卖半送|买一送一)",
    re.IGNORECASE,
)
_DISCOUNT_RE = _DISCOUNT_DETECT_RE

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
    """Normalize equivalent Chinese/Arabic/mixed discount expressions to exact 4-decimal folded value; return None if invalid/ambiguous (B19/B23)."""
    s = re.sub(r"\s+", "", raw).lower()
    if s in ("半价", "打半折", "半折", "对折", "打对折", "折半", "打折半"):
        return "discount:5.0000"
    if s in ("买一送一", "半买半送", "半卖半送"):
        return f"promo:{s}"
    if s in ("免费赠送", "全免", "免单"):
        return f"discount:{s}"
    m_pct = re.fullmatch(r"(\d+(?:\.\d+)?)%(?:off|折扣|优惠)", s)
    if m_pct:
        pct_off = float(m_pct.group(1))
        if pct_off <= 0.0 or pct_off >= 100.0:
            return None
        fold = round((100.0 - pct_off) / 10.0, 4)
        return f"discount:{fold:.4f}"

    trailing_half = False
    if s.endswith("折半"):
        trailing_half = True
        core = s[:-2]
    elif s.endswith("折"):
        core = s[:-1]
    else:
        return None

    if core.startswith("打"):
        core = core[1:]
    if not core:
        return None

    if trailing_half:
        # "八折半" / "8折半" -> 8.5折; multi-digit or decimal before "折半" is invalid -> fail closed.
        if len(core) != 1:
            return None
        if core.isdigit() and core != "0":
            return f"discount:{int(core) + 0.5:.4f}"
        if core in _CN_DIGIT_MAP and _CN_DIGIT_MAP[core] > 0:
            return f"discount:{_CN_DIGIT_MAP[core] + 0.5:.4f}"
        return None

    if core == "半":
        return "discount:5.0000"
    # B23: Full-price "10折" / "10.0折" / "十折" is 10.0 (no discount), NEVER "1折" (1.0)!
    if core in ("10", "10.0", "十"):
        return "discount:10.0000"
    if "十" in core or "半" in core:
        return None

    # Normalize mixed Chinese/Arabic numerals & "点" -> "." into pure ASCII digits/dot (e.g. "8点5" -> "8.5", "8五" -> "85").
    mapped_chars: list[str] = []
    for ch in core:
        if ch.isdigit() or ch == ".":
            mapped_chars.append(ch)
        elif ch == "点":
            mapped_chars.append(".")
        elif ch in _CN_DIGIT_MAP:
            mapped_chars.append(str(_CN_DIGIT_MAP[ch]))
        else:
            return None
    norm_num = "".join(mapped_chars)

    if "." in norm_num:
        if not re.fullmatch(r"[1-9]\.\d{1,4}", norm_num):
            return None
        val = float(norm_num)
        return f"discount:{val:.4f}" if 0.0 < val < 10.0 else None

    if not re.fullmatch(r"[1-9]\d{0,3}", norm_num):
        return None
    if len(norm_num) >= 2 and norm_num.endswith("0"):
        # Ambiguous trailing-zero multi-digit form like "20折" / "80折" -> fail closed!
        return None
    val = float(norm_num) if len(norm_num) == 1 else float(f"{norm_num[0]}.{norm_num[1:]}")
    return f"discount:{val:.4f}" if 0.0 < val < 10.0 else None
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
    "不参与",
    "不搞",
    "不享",
    "不含",
    "没有",
    "暂无",
    "并无",
    "绝无",
    "取消",
    "无审批",
    "未审批",
    "未核准",
)
_PROHIBITION_BARE_WU_RE = re.compile(r"无(?!(?:需|门槛|条件|限制|上限|忧|障碍|缝))")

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
    return any(marker in prefix_clause for marker in _PROHIBITION_MARKERS) or bool(
        _PROHIBITION_BARE_WU_RE.search(prefix_clause)
    )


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
        for pattern in (_DISCOUNT_APPROVAL_RE, _PRICE_QUOTE_RE, _DELIVERY_PROMISE_RE):
            for match in pattern.finditer(val):
                if not _is_prohibitive_clause(val, match.start()):
                    if pattern is _DISCOUNT_APPROVAL_RE:
                        canon = _canonical_discount_token(match.group(0))
                        if canon is not None:
                            approved_tokens.add(canon)
                    else:
                        approved_tokens.add(_normalize_token(match.group(0)))

    # 2. Positive clauses in SellerProfile boundary lists (prohibitive clauses explicitly excluded).
    for entry in (*profile.capabilities, *profile.pricing_boundaries, *profile.delivery_boundaries):
        for pattern in (_DISCOUNT_APPROVAL_RE, _PRICE_QUOTE_RE, _DELIVERY_PROMISE_RE):
            for match in pattern.finditer(entry):
                if not _is_prohibitive_clause(entry, match.start()):
                    if pattern is _DISCOUNT_APPROVAL_RE:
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
