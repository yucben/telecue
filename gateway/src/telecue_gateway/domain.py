from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, Field

SpeakerRole = Literal["owner", "interlocutor", "uncertain", "media"]
AudioTrack = Literal["mic", "playback"]
CueCategory = Literal["blind_spot_rescue", "concept_decode", "requirement_probe"]
CueSource = Literal["manual", "auto_shadow", "auto_live"]
InsightKind = Literal["voice_answer", "proactive_insight"]
LatencyStageName = Literal[
    "audio_received",
    "asr_final",
    "llm_first_token",
    "llm_complete",
    "cue_aborted",
]


CommercialFactKind = Literal["pricing", "delivery", "capability", "sla"]


class CommercialFact(BaseModel):
    fact_id: str
    kind: CommercialFactKind = "capability"
    approved_value: str
    conditions: str = ""
    valid_until_ms: int | None = None
    approved: bool = True


class SellerProfile(BaseModel):
    owner_name: str = "Owner"
    product_summary: str = ""
    profile_revision: int = Field(default=1, ge=1)
    capabilities: list[str] = Field(default_factory=list)
    pricing_boundaries: list[str] = Field(default_factory=list)
    delivery_boundaries: list[str] = Field(default_factory=list)
    known_topics: list[str] = Field(default_factory=list)
    blind_spots: list[str] = Field(default_factory=list)
    commercial_facts: list[CommercialFact] = Field(default_factory=list)


class Utterance(BaseModel):
    utterance_id: str
    session_id: str
    text: str
    speaker: SpeakerRole = "uncertain"
    speaker_confidence: float = Field(default=0.0, ge=0.0, le=1.0)
    track: AudioTrack = "mic"
    capture_start_wall_ms: int = Field(default=0, ge=0)
    capture_wall_ms: int = Field(default=0, ge=0)
    topic_epoch: int = Field(default=1, ge=1)
    start_ms: int = Field(ge=0)
    end_ms: int = Field(ge=0)
    is_final: bool = True
    is_backfill: bool = False
    revision: int = Field(default=1, ge=1)
    stability: float = Field(default=1.0, ge=0.0, le=1.0)


class InsightCardEnvelope(BaseModel):
    card_id: str
    vault_id: str = ""
    cursor_seq: int = 0
    trace_id: str
    session_id: str
    trigger_turn_id: str
    kind: InsightKind = "voice_answer"
    headline: str
    summary: str
    key_points: list[str] = Field(default_factory=list)
    suggested_action: str = ""
    context_version: int = Field(ge=0)
    created_at_ms: int = Field(ge=0)
    channel: str = "slow"
    source_memory_revisions: dict[str, int] = Field(default_factory=dict, exclude=True)
    turn_context_text: str = Field(default="", exclude=True)


class CueEnvelope(BaseModel):
    trace_id: str
    cue_id: str
    trigger_utterance_id: str
    topic_key: str
    category: CueCategory
    priority: int = Field(ge=1, le=100)
    context_version: int = Field(ge=0)
    expires_at_ms: int = Field(ge=0)
    lines: list[str] = Field(min_length=1, max_length=2)
    source: CueSource = "manual"
    profile_revision: int = Field(default=1, ge=1)
    policy_downgraded: bool = False


class LatencyTelemetry(BaseModel):
    trace_id: str
    session_id: str
    stage: LatencyStageName
    ts_ms: int = Field(ge=0)
    elapsed_ms: float | None = None


class CueGenerationRequest(BaseModel):
    trace_id: str
    session_id: str
    trigger_utterance_id: str
    recent_utterances: list[Utterance] = Field(default_factory=list)
    seller_profile: SellerProfile = Field(default_factory=SellerProfile)
    context_version: int = Field(ge=0)
    manual_trigger: bool = True
    cue_source: CueSource | None = None
    episode_context: str = ""
    verified_evidence: list[dict[str, str]] = Field(default_factory=list)

    def resolved_source(self) -> CueSource:
        if self.cue_source is not None:
            return self.cue_source
        return "manual" if self.manual_trigger else "auto_shadow"


class DeepAssistRequest(BaseModel):
    session_id: str = ""
    recent_utterances: list[Utterance] = Field(default_factory=list)
    seller_profile: SellerProfile = Field(default_factory=SellerProfile)
    current_cue_lines: list[str] = Field(default_factory=list)
    focus_question: str = ""


class DeepAssistResponse(BaseModel):
    session_id: str
    headline: str
    concept_breakdown: str
    key_points: list[str] = Field(default_factory=list)
    suggested_reply: str = ""
    channel: str = "slow"


class KnowledgeNoteRequest(BaseModel):
    session_id: str = ""
    recent_utterances: list[Utterance] = Field(default_factory=list)
    seller_profile: SellerProfile = Field(default_factory=SellerProfile)
    user_hint: str = ""


class KnowledgeNoteResponse(BaseModel):
    session_id: str
    vault_id: str = ""
    memory_id: str = ""
    cursor_seq: int = 0
    category: str = "knowledge_insight"
    trust_level: str = "session_memory"
    source_track: str = "mic"
    title: str
    summary: str
    key_points: list[str] = Field(default_factory=list)
    tags: list[str] = Field(default_factory=list)
    source_excerpt: str = ""
    channel: str = "slow"
