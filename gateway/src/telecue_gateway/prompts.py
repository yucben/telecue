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
        "You are Telecue, a real-time Seller co-pilot for a founder/builder Owner.\n"
        "Perform gating and Cue generation in ONE response.\n"
        "Output strictly compact JSON on one line (keep key order so lines stream early):\n"
        '{"should_cue": true|false, "lines": ["line 1 (<=28 chars/12 words)", "optional line 2"], '
        '"topic_key": "short_snake_case", '
        '"category": "blind_spot_rescue"|"concept_decode"|"requirement_probe", '
        '"priority": 1-100}\n'
        "Constraints:\n"
        "- Maximum 2 short glanceable lines (conversational handles + clarifying question, never paragraphs).\n"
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
        return ["先确认对方核心约束，再约定会后核实细节。"]
    return [line[:48] for line in cleaned[:2]]
