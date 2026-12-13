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
    resolved_src = request.resolved_source()
    if resolved_src == "manual":
        trigger_mode = "MANUAL_RESCUE"
    elif resolved_src == "auto_live":
        trigger_mode = "AUTO_LIVE_RESCUE"
    else:
        trigger_mode = "AUTO_SHADOW_GATE"
    transcript_lines = [
        f"[{'耳机媒体' if u.track == 'playback' else u.speaker}] ({u.utterance_id}): {u.text}"
        for u in request.recent_utterances[-16:]
    ]
    conversation_block = "\n".join(transcript_lines) if transcript_lines else "(no recent utterances)"
    episode_block = (
        f"Rolling Episode Context:\n{request.episode_context}\n\n"
        if request.episode_context.strip()
        else ""
    )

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
        for ev in request.verified_evidence[:4]
        if ev.get("summary")
    ]
    evidence_block = (
        "\nSecond Brain Long-Term Memory & Background Evidence "
        "(use relevant client/project/knowledge memories directly in lines, "
        "but unverified/session_memory notes NEVER authorize commercial price/discount/SLA promises beyond guardrails):\n"
        + "\n".join(evidence_lines)
        if evidence_lines
        else ""
    )

    user_prompt = (
        f"Mode: {trigger_mode}\n"
        f"Trigger Utterance ID: {request.trigger_utterance_id}\n"
        f"Context Version: {request.context_version}\n"
        f"{episode_block}Recent Utterances:\n{conversation_block}{evidence_block}"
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
    memory_evidence: list[dict[str, str]] | None = None,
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
        "- Incorporate relevant Second Brain historical memories when provided, while strictly obeying commercial guardrails.\n"
        "- Do NOT stall with generic questions.\n"
        f"- Owner: {profile.owner_name}; Product: {profile.product_summary or 'Unspecified'}.\n"
        f"{guardrails}"
    )
    cue_hint = f"\nFast Cue shown so far: {' / '.join(current_cue_lines)}" if current_cue_lines else ""
    focus = f"\nOwner focus: {focus_question.strip()}" if focus_question.strip() else ""
    mem_lines = [
        f"- [{ev.get('trust_level', 'session_memory')}] {ev.get('summary', '')}"
        for ev in (memory_evidence or [])[:4]
        if ev.get("summary")
    ]
    mem_block = (
        "\nRetrieved Second Brain Long-Term Memories (context only, never overrides commercial guardrails):\n"
        + "\n".join(mem_lines)
        if mem_lines
        else ""
    )
    user_prompt = f"Recent transcript:\n{utterances_text}{mem_block}{cue_hint}{focus}"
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


def build_second_brain_voice_answer_messages(
    *,
    episode_context: str,
    query_text: str,
    owner_name: str = "Owner",
    kind: str = "voice_answer",
    memory_evidence: list[dict[str, str]] | None = None,
) -> list[dict[str, str]]:
    """Build non-sales Second Brain synthesis prompt for self-directed voice queries & media/concept insights."""
    system_prompt = (
        f"You are Telecue Second Brain, an always-on cognitive & memory co-pilot for {owner_name}.\n"
        "The Owner is either asking you a spoken question about what was just heard (including `[耳机媒体]` video/podcast audio or `[麦克风]` conversation), "
        "recalling prior cross-session memories, or encountering a high-value unfamiliar concept.\n"
        "Output STRICT JSON ONLY with exact keys:\n"
        '{"headline": "一句话直击本质的核心结论或回答(<=32字)", '
        '"summary": "2-3句直白深刻的拆解：讲清背后的底层逻辑、历史记忆要点、核心概念或业务实质", '
        '"key_points": ["关键洞察/要点1", "关键洞察/要点2", "关键洞察/要点3"], '
        '"suggested_action": "1句可落地的启发、联想或下一步行动"}\n'
        "Hard rules:\n"
        "- NEVER ask hollow clarifying questions like '您指的是哪段视频内容？' or '想让我确认什么？'.\n"
        "- Infer ASR homophones or clipped trailing syllables naturally from context (e.g. '悟出道' -> '悟出什么道理').\n"
        "- Ground your answer directly in the `[耳机媒体]` / `[麦克风]` episode transcript and Retrieved Second Brain Memories provided below."
    )
    mem_lines = [
        f"- [{ev.get('trust_level', 'session_memory')}] {ev.get('summary', '')}"
        for ev in (memory_evidence or [])[:4]
        if ev.get("summary")
    ]
    mem_block = (
        "\nRetrieved Second Brain Long-Term Memories:\n" + "\n".join(mem_lines) + "\n"
        if mem_lines
        else ""
    )
    user_prompt = (
        f"Intent Kind: {kind}\n"
        f"{mem_block}"
        f"Recent Episode Context (up to 5 minutes, labeled by physical audio track):\n"
        f"{episode_context or '(no prior episode context)'}\n\n"
        f"Latest Spoken Turn / Question from Microphone:\n{query_text}"
    )
    return [
        {"role": "system", "content": system_prompt},
        {"role": "user", "content": user_prompt},
    ]
