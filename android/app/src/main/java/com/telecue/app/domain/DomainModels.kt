package com.telecue.app.domain

import kotlinx.serialization.Serializable

enum class SessionStatus {
    IDLE,
    ACTIVE,
    PAUSED,
    ENDED,
}

enum class PauseReason {
    NONE,
    OWNER_MANUAL,
    SYSTEM_INTERRUPTED,
}

enum class CapturePipelineState {
    STOPPED,
    STARTING,
    CAPTURING,
    SILENCED,
}

enum class TransportLinkState {
    OFFLINE,
    CONNECTING,
    ASR_READY,
    DEGRADED,
}

enum class PowerMode {
    ACTIVE_SPEECH,
    QUIET,
    LONG_IDLE,
}

enum class SpeakerRole {
    OWNER,
    INTERLOCUTOR,
    UNCERTAIN,
}

enum class CueCategory {
    BLIND_SPOT_RESCUE,
    CONCEPT_DECODE,
    REQUIREMENT_PROBE,
}

enum class CueSource {
    MANUAL,
    AUTO_SHADOW,
    AUTO_LIVE,
}

enum class AutoGateMode {
    SHADOW,
    ASSISTED,
    AUTO_LIVE,
}

data class SpeakerObservation(
    val utteranceId: String,
    val predictedRole: SpeakerRole,
    val similarity: Float,
    val voicedDurationMs: Long,
    val modelVersion: String = "spectral-v1",
    val reason: String,
)

data class SpeakerDecision(
    val utteranceId: String,
    val effectiveRole: SpeakerRole,
    val decisionSource: String = "acoustic_auto",
    val confirmedByOwner: Boolean = false,
)

data class AssistedSuggestion(
    val utteranceId: String,
    val topicKey: String,
    val reason: String,
    val detectedAtMs: Long,
)

enum class CueFeedback {
    NONE,
    UP,
    DOWN,
}

enum class CommitmentStatus {
    UNCONFIRMED,
    CONFIRMED,
    REJECTED,
}

enum class CommitmentLifecycle {
    OPEN,
    DONE,
    CANCELLED,
    OVERDUE,
}

@Serializable
data class CommercialFact(
    val factId: String,
    val kind: String = "capability",
    val approvedValue: String,
    val conditions: String = "",
    val validUntilMs: Long? = null,
    val approved: Boolean = true,
)

@Serializable
data class SellerProfile(
    val ownerName: String = "Owner",
    val productSummary: String = "",
    val profileRevision: Int = 1,
    val capabilities: List<String> = emptyList(),
    val pricingBoundaries: List<String> = emptyList(),
    val deliveryBoundaries: List<String> = emptyList(),
    val knownTopics: List<String> = emptyList(),
    val blindSpots: List<String> = emptyList(),
    val commercialFacts: List<CommercialFact> = emptyList(),
)

@Serializable
data class CommitmentCandidate(
    val commitmentId: String,
    val summary: String,
    val sourceUtteranceId: String,
    val sourceQuote: String,
    val confidence: Float,
    val status: CommitmentStatus = CommitmentStatus.UNCONFIRMED,
)

data class SessionState(
    val sessionId: String? = null,
    val status: SessionStatus = SessionStatus.IDLE,
    val pauseReason: PauseReason = PauseReason.NONE,
    val contextVersion: Int = 0,
    val startedAtMs: Long = 0L,
)

object SessionLifecycleReducer {
    fun start(sessionId: String, nowMs: Long): SessionState =
        SessionState(
            sessionId = sessionId,
            status = SessionStatus.ACTIVE,
            pauseReason = PauseReason.NONE,
            contextVersion = 1,
            startedAtMs = nowMs,
        )

    fun pauseManual(state: SessionState): SessionState =
        if (state.status == SessionStatus.ACTIVE ||
            (state.status == SessionStatus.PAUSED && state.pauseReason == PauseReason.SYSTEM_INTERRUPTED)
        ) {
            state.copy(status = SessionStatus.PAUSED, pauseReason = PauseReason.OWNER_MANUAL)
        } else {
            state
        }

    fun pauseSystemInterrupted(state: SessionState): SessionState =
        if (state.status == SessionStatus.ACTIVE) {
            state.copy(status = SessionStatus.PAUSED, pauseReason = PauseReason.SYSTEM_INTERRUPTED)
        } else {
            state
        }

    fun resumeManual(state: SessionState): SessionState =
        if (state.status == SessionStatus.PAUSED) {
            state.copy(status = SessionStatus.ACTIVE, pauseReason = PauseReason.NONE)
        } else {
            state
        }

    fun end(state: SessionState): SessionState =
        if (state.status == SessionStatus.ACTIVE || state.status == SessionStatus.PAUSED) {
            state.copy(status = SessionStatus.ENDED, pauseReason = PauseReason.NONE)
        } else {
            state
        }
}
