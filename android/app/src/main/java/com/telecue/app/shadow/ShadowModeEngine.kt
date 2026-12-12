package com.telecue.app.shadow

import com.telecue.app.audio.SpeechSegment
import com.telecue.app.data.SellerProfileRepository
import com.telecue.app.data.db.ShadowLogDao
import com.telecue.app.data.db.ShadowLogEntity
import com.telecue.app.data.db.UtteranceDao
import com.telecue.app.data.db.UtteranceEntity
import com.telecue.app.domain.SellerProfile
import kotlin.math.max
import kotlin.math.min

data class ShadowGateDecision(
    val wouldTrigger: Boolean,
    val topicKey: String,
    val reason: String,
)

/**
 * Pure shadow-mode automatic Cue gate evaluator for Slice 1 calibration.
 * Never pushes Cues into CueArbiter; only logs candidate decisions for offline evaluation.
 */
object ShadowAutoGateEvaluator {
    private val objectionKeywords = listOf("太贵", "打折", "私有化", "竞品", "合规", "SOC2", "SLA", "交期", "加急", "报价")

    fun evaluate(utteranceText: String, profile: SellerProfile): ShadowGateDecision {
        val normalized = utteranceText.trim()
        if (normalized.length < 4) {
            return ShadowGateDecision(false, "short_noise", "too_short")
        }
        val matchedBlindSpot = profile.blindSpots.firstOrNull { spot ->
            spot.isNotBlank() && normalized.contains(spot, ignoreCase = true)
        }
        if (matchedBlindSpot != null) {
            return ShadowGateDecision(
                wouldTrigger = true,
                topicKey = "blind_spot_${matchedBlindSpot.lowercase().take(24)}",
                reason = "matched_profile_blind_spot",
            )
        }
        val matchedKeyword = objectionKeywords.firstOrNull { normalized.contains(it, ignoreCase = true) }
        if (matchedKeyword != null) {
            return ShadowGateDecision(
                wouldTrigger = true,
                topicKey = "objection_$matchedKeyword",
                reason = "commercial_objection_signal",
            )
        }
        return ShadowGateDecision(false, "none", "no_trigger_signal")
    }
}

/**
 * Aligns VAD speech segments to Utterance timestamps and writes shadow-mode voiceprint and
 * auto-gating records to Room without ever driving live Cue rendering or auto-confirming commitments.
 */
class ShadowModeCoordinator(
    private val shadowLogDao: ShadowLogDao,
    private val utteranceDao: UtteranceDao,
    private val sellerProfileRepository: SellerProfileRepository,
    private val voiceprintConfig: VoiceprintConfig = VoiceprintConfig(),
    private val clockMs: () -> Long = { System.currentTimeMillis() },
) {
    private val recentSegments = ArrayDeque<SpeechSegment>()

    fun recordSpeechSegment(segment: SpeechSegment) {
        recentSegments.addLast(segment)
        while (recentSegments.size > 40) {
            recentSegments.removeFirst()
        }
    }

    suspend fun processUtteranceInShadow(utterance: UtteranceEntity) {
        val nowMs = clockMs()
        val profile = sellerProfileRepository.loadOrDefault()
        val enrolled = sellerProfileRepository.loadVoiceprintEmbedding()

        // 1. Align VAD segment by maximum temporal overlap
        val aligned = findBestOverlappingSegment(utterance.startMs, utterance.endMs)
        val durationMs = max(0L, utterance.endMs - utterance.startMs)
        val match = if (aligned != null) {
            OnDeviceVoiceprintExtractor.classify(
                pcm16 = aligned.pcm16,
                durationMs = durationMs,
                enrolledEmbedding = enrolled,
                config = voiceprintConfig,
            )
        } else {
            VoiceprintMatchResult(
                role = com.telecue.app.domain.SpeakerRole.UNCERTAIN,
                confidence = 0f,
                reason = "no_aligned_segment",
            )
        }

        utteranceDao.updateAttribution(
            utteranceId = utterance.utteranceId,
            speakerRole = match.role.name,
            confidence = match.confidence,
        )
        shadowLogDao.insert(
            ShadowLogEntity(
                sessionId = utterance.sessionId,
                utteranceId = utterance.utteranceId,
                kind = "VOICEPRINT",
                wouldTrigger = false,
                topicKey = "",
                predictedSpeaker = match.role.name,
                confidence = match.confidence,
                reason = match.reason,
                createdAtMs = nowMs,
            ),
        )

        // 2. Shadow auto-gate evaluation (logged ONLY; never offered to CueArbiter)
        val gate = ShadowAutoGateEvaluator.evaluate(utterance.text, profile)
        shadowLogDao.insert(
            ShadowLogEntity(
                sessionId = utterance.sessionId,
                utteranceId = utterance.utteranceId,
                kind = "AUTO_GATE",
                wouldTrigger = gate.wouldTrigger,
                topicKey = gate.topicKey,
                predictedSpeaker = match.role.name,
                confidence = match.confidence,
                reason = gate.reason,
                createdAtMs = nowMs,
            ),
        )
    }

    private fun findBestOverlappingSegment(startMs: Long, endMs: Long): SpeechSegment? {
        var best: SpeechSegment? = null
        var bestOverlap = 0L
        for (seg in recentSegments) {
            val overlap = min(seg.endMs, endMs) - max(seg.startMs, startMs)
            if (overlap > bestOverlap) {
                bestOverlap = overlap
                best = seg
            }
        }
        return best
    }
}
