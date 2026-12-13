from __future__ import annotations

from telecue_gateway.domain import CueGenerationRequest, SellerProfile


def build_commercial_guardrail_block(profile: SellerProfile) -> str:
    """Format explicit commercial boundaries so live Cues never invent promises."""
    capabilities = ", ".join(profile.capabilities) if profile.capabilities else "None confirmed"
    pricing = (
        ", ".join(profile.pricing_boundaries)
        if profile.pricing_boundaries
        else "Do not quote unapproved prices or discounts"
    )
    delivery = (
        ", ".join(profile.delivery_boundaries)
        if profile.delivery_boundaries
        else "Do not promise custom timelines or unverified SLA"
    )
    known = ", ".join(profile.known_topics) if profile.known_topics else "None listed"
    blind_spots = ", ".join(profile.blind_spots) if profile.blind_spots else "None listed"
    return (
        "COMMERCIAL FACT GUARDRAILS (STRICT - NEVER HALLUCINATE BEYOND THESE):\n"
        f"- Confirmed capabilities: {capabilities}\n"
        f"- Pricing boundaries: {pricing}\n"
        f"- Delivery boundaries: {delivery}\n"
        f"- Known Owner topics (suppress trivia): {known}\n"
        f"- Known blind spots (prioritize rescue): {blind_spots}\n"
        "Rule: If a prospect asks beyond confirmed capabilities, pricing, or delivery limits, "
        "suggest a clarifying question or safe follow-up commitment instead of making a promise."
    )


def build_fast_cue_messages(request: CueGenerationRequest) -> list[dict[str, str]]:
    """Build single merged gate-and-cue prompt for the fast channel."""
    profile = request.seller_profile
    guardrails = build_commercial_guardrail_block(profile)
    trigger_mode = "MANUAL_RESCUE" if request.manual_trigger else "AUTO_SHADOW_GATE"
    transcript_lines = [
        f"[{u.speaker}] ({u.utterance_id}): {u.text}"
        for u in request.recent_utterances[-12:]
    ]
    conversation_block = "\n".join(transcript_lines) if transcript_lines else "(no recent utterances)"

    system_prompt = (
        "You are Telecue, a sharp real-time second-brain co-pilot (knowledge decoder + live rescue + seller strategist) for a founder/builder Owner.\n"
        "Perform gating and Cue generation in ONE response.\n"
        "Output strictly compact JSON on one line (keep key order so lines stream early):\n"
        '{"should_cue": true|false, "lines": ["line 1 (direct answer/insight, <=36 chars)", "line 2 (usable reply or concrete takeaway, <=36 chars)"], '
        '"topic_key": "short_snake_case", '
        '"category": "blind_spot_rescue"|"concept_decode"|"requirement_probe", '
        '"priority": 1-100}\n'
        "Constraints:\n"
        "- Maximum 2 dense, high-signal Chinese lines. NEVER waste lines on hollow clarifying questions like '您指的是哪段？' or '最想先解决哪个环节？'.\n"
        "- Line 1 MUST give a direct substantive answer, concept explanation, core insight, or concrete strategic angle based on the transcript.\n"
        "- Line 2 MUST give a directly usable talking point, actionable next move, or deeper takeaway (NOT a generic question).\n"
        "- Adapt naturally to what is being heard: if it is a business/sales conversation, give substantive answer + grounded response; if it is a video/podcast/concept/meeting topic, decode the core idea + practical takeaway.\n"
        "- For MANUAL_RESCUE, should_cue MUST be true unless conversation is empty.\n"
        f"- Owner: {profile.owner_name}; Product: {profile.product_summary or 'Unspecified'}.\n"
        f"{guardrails}"
    )

    evidence_lines = [
        f"- [{ev.get('trust_level', 'external_unverified')}] {ev.get('summary', '')} (ref={ev.get('source', '')})"
        for ev in request.verified_evidence[:3]
        if ev.get("summary")
    ]
    evidence_block = (
        "\nBackground Evidence (unverified notes NEVER authorize commercial promises):\n"
        + "\n".join(evidence_lines)
        if evidence_lines
        else ""
    )

    user_prompt = (
        f"Mode: {trigger_mode}\n"
        f"Trigger Utterance ID: {request.trigger_utterance_id}\n"
        f"Context Version: {request.context_version}\n"
        f"Recent Utterances:\n{conversation_block}{evidence_block}"
    )
    return [
        {"role": "system", "content": system_prompt},
        {"role": "user", "content": user_prompt},
    ]


def clamp_cue_lines(raw_text: str) -> list[str]:
    """Normalize streamed cue text into 1-2 glanceable single-line items (<=48 chars each, U4)."""
    cleaned = [line.strip(" -*\t") for line in raw_text.splitlines() if line.strip()]
    if not cleaned:
        return ["先给出你掌握的核心结论，细节部分会后核实再书面同步。"]
    return [line[:48] for line in cleaned[:2]]


def build_deep_assist_messages(
    utterances_text: str,
    profile: SellerProfile,
    current_cue_lines: list[str] | None = None,
    focus_question: str = "",
) -> list[dict[str, str]]:
    """Build prompt for on-demand deep rescue / concept explanation."""
    guardrails = build_commercial_guardrail_block(profile)
    system_prompt = (
        "You are Telecue Deep Brain, giving the Owner an immediately usable deep briefing in Chinese.\n"
        "Output STRICT JSON ONLY with exact keys:\n"
        '{"headline": "一句话核心结论", '
        '"concept_breakdown": "2-3句直白拆解背后的核心概念、隐喻或业务实质（不要空洞反问）", '
        '"key_points": ["硬核要点1", "硬核要点2", "硬核要点3"], '
        '"suggested_reply": "1-2句可直接说出口的回应或下一步行动"}\n'
        "Rules:\n"
        "- Give real knowledge substance, domain context, and concrete reasoning.\n"
        "- Do NOT stall with generic questions.\n"
        f"- Owner: {profile.owner_name}; Product: {profile.product_summary or 'Unspecified'}.\n"
        f"{guardrails}"
    )
    cue_hint = f"\nFast Cue shown so far: {' / '.join(current_cue_lines)}" if current_cue_lines else ""
    focus = f"\nOwner focus: {focus_question.strip()}" if focus_question.strip() else ""
    user_prompt = f"Recent transcript:\n{utterances_text}{cue_hint}{focus}"
    return [
        {"role": "system", "content": system_prompt},
        {"role": "user", "content": user_prompt},
    ]


def build_knowledge_note_messages(
    utterances_text: str,
    profile: SellerProfile,
    user_hint: str = "",
) -> list[dict[str, str]]:
    """Build prompt for one-tap knowledge card distillation from live audio."""
    system_prompt = (
        "You are Telecue Knowledge Distiller, turning a live spoken excerpt (from a meeting, podcast, video, or conversation) "
        "into a crisp personal knowledge note in Chinese.\n"
        "Output STRICT JSON ONLY with exact keys:\n"
        '{"title": "10-20字知识卡片标题", '
        '"summary": "1-2句提炼核心观点或知识点", '
        '"key_points": ["要点/概念解释1", "要点/启发2", "要点/应用3"], '
        '"tags": ["标签1", "标签2"], '
        '"source_excerpt": "30-80字原文关键摘录"}\n'
        "Rules:\n"
        "- Fix obvious ASR split/homophone artifacts silently when writing title/summary/key_points.\n"
        "- Extract genuine reusable knowledge or insight, not filler.\n"
        f"- Owner: {profile.owner_name}; Context: {profile.product_summary or 'General builder/founder'}."
    )
    hint = f"\nUser note hint: {user_hint.strip()}" if user_hint.strip() else ""
    user_prompt = f"Spoken transcript excerpt:\n{utterances_text}{hint}"
    return [
        {"role": "system", "content": system_prompt},
        {"role": "user", "content": user_prompt},
    ]
