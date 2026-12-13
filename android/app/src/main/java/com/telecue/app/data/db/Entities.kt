package com.telecue.app.data.db

import androidx.room.Entity
import androidx.room.Index
import androidx.room.PrimaryKey

@Entity(tableName = "sessions")
data class SessionEntity(
    @PrimaryKey val sessionId: String,
    val title: String,
    val status: String,
    val pauseReason: String,
    val startedAtMs: Long,
    val endedAtMs: Long? = null,
    val contextVersion: Int = 1,
    val deliveryStatus: String = "COMPLETE",
    val lastCapturedSeq: Long = 0L,
    val lastAckedSeq: Long = 0L,
    val missingAudioMs: Long = 0L,
    val finalizationReason: String = "",
    val topicEpoch: Int = 1,
)

@Entity(
    tableName = "utterances",
    indices = [Index(value = ["sessionId"])],
)
data class UtteranceEntity(
    @PrimaryKey val utteranceId: String,
    val sessionId: String,
    val text: String,
    val speakerRole: String,
    val voiceprintConfidence: Float? = null,
    val startMs: Long,
    val endMs: Long,
    val isFinal: Boolean = true,
    val track: String = "mic",
    val captureWallMs: Long = 0L,
    val topicEpoch: Int = 1,
)

@Entity(
    tableName = "cues",
    indices = [Index(value = ["sessionId"])],
)
data class CueEntity(
    @PrimaryKey val cueId: String,
    val sessionId: String,
    val traceId: String,
    val triggerUtteranceId: String,
    val topicKey: String,
    val category: String,
    val priority: Int,
    val contextVersion: Int,
    val expiresAtMs: Long,
    val line1: String,
    val line2: String = "",
    val source: String = "MANUAL",
    val bookmarked: Boolean = false,
    val feedback: String = "NONE",
    val dismissed: Boolean = false,
    val dismissReason: String = "",
    val dismissedReviewed: Boolean = false,
    val utteranceEndMs: Long? = null,
    val asrFinalMs: Long? = null,
    val llmFirstTokenMs: Long? = null,
    val uiRenderedMs: Long? = null,
    val createdAtMs: Long = 0L,
)

@Entity(tableName = "seller_profiles")
data class SellerProfileEntity(
    @PrimaryKey val profileId: String = "default",
    val ownerName: String,
    val productSummary: String,
    val profileRevision: Int = 1,
    val capabilitiesJson: String,
    val pricingBoundariesJson: String,
    val deliveryBoundariesJson: String,
    val knownTopicsJson: String,
    val blindSpotsJson: String,
    val commercialFactsJson: String = "[]",
    val voiceprintEmbeddingJson: String? = null,
    val updatedAtMs: Long,
)

@Entity(
    tableName = "shadow_logs",
    indices = [Index(value = ["sessionId"])],
)
data class ShadowLogEntity(
    @PrimaryKey(autoGenerate = true) val logId: Long = 0L,
    val sessionId: String,
    val utteranceId: String,
    val kind: String,
    val wouldTrigger: Boolean = false,
    val topicKey: String = "",
    val predictedSpeaker: String = "UNCERTAIN",
    val confidence: Float = 0f,
    val reason: String = "",
    val createdAtMs: Long = 0L,
)

@Entity(tableName = "session_reviews")
data class SessionReviewEntity(
    @PrimaryKey val sessionId: String,
    val newKnowledgeJson: String,
    val requirementGapsJson: String,
    val commitmentsJson: String,
    val upgradesJson: String,
    val channel: String,
    val updatedAtMs: Long,
)

@Entity(
    tableName = "review_jobs",
    indices = [Index(value = ["sessionId"]), Index(value = ["status"])],
)
data class ReviewJobEntity(
    @PrimaryKey val jobId: String,
    val sessionId: String,
    val inputRevision: Int = 1,
    val status: String = "PENDING",
    val retryCount: Int = 0,
    val updatedAtMs: Long = 0L,
)

@Entity(
    tableName = "commitments_ledger",
    indices = [Index(value = ["sessionId"]), Index(value = ["approvalStatus"]), Index(value = ["scopeId"])],
)
data class CommitmentLedgerEntity(
    @PrimaryKey val commitmentId: String,
    val sessionId: String,
    val scopeId: String = "default",
    val sourceUtteranceId: String,
    val sourceQuote: String,
    val summary: String,
    val approvalStatus: String = "UNCONFIRMED",
    val lifecycleStatus: String = "OPEN",
    val dueAtMs: Long? = null,
    val updatedAtMs: Long = 0L,
)

@Entity(
    tableName = "memory_facts",
    indices = [Index(value = ["sessionId"]), Index(value = ["scopeId"])],
)
data class MemoryFactEntity(
    @PrimaryKey val factId: String,
    val sessionId: String,
    val scopeId: String = "default",
    val summary: String,
    val trustLevel: String = "session_memory",
    val sourceRefsJson: String = "[]",
    val validUntilMs: Long? = null,
    val ownerApproved: Boolean = false,
    val createdAtMs: Long = 0L,
)

@Entity(tableName = "daily_reviews")
data class DailyReviewEntity(
    @PrimaryKey val localDate: String,
    val zoneId: String,
    val inputHash: String,
    val revision: Int = 1,
    val sessionIdsJson: String = "[]",
    val newKnowledgeJson: String = "[]",
    val requirementGapsJson: String = "[]",
    val commitmentsJson: String = "[]",
    val upgradesJson: String = "[]",
    val updatedAtMs: Long = 0L,
)
