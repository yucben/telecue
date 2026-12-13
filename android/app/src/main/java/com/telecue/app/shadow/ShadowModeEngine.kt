package com.telecue.app.shadow

import com.telecue.app.audio.SpeechSegment
import com.telecue.app.data.SellerProfileRepository
import com.telecue.app.data.db.ShadowLogDao
import com.telecue.app.data.db.ShadowLogEntity
import com.telecue.app.data.db.UtteranceDao
import com.telecue.app.data.db.UtteranceEntity
import com.telecue.app.domain.SellerProfile
import com.telecue.app.domain.SpeakerDecision
import com.telecue.app.domain.SpeakerObservation
import com.telecue.app.domain.SpeakerRole
import java.io.ByteArrayOutputStream
import kotlin.math.max
import kotlin.math.min

data class ShadowProcessingOutcome(
    val utteranceId: String,
    val observation: SpeakerObservation,
    val decision: SpeakerDecision,
    val gate: ShadowGateDecision,
)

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
 * Aligns VAD speech segments (using stream-relative transmitted PCM offsets matching ASR timestamps)
 * and writes shadow-mode voiceprint and auto-gating records to Room without ever driving live Cues.
 */
class ShadowModeCoordinator(
    private val shadowLogDao: ShadowLogDao,
    private val utteranceDao: UtteranceDao,
    private val sellerProfileRepository: SellerProfileRepository,
    private val voiceprintConfig: VoiceprintConfig = VoiceprintConfig(),
    private val clockMs: () -> Long = { System.currentTimeMillis() },
) {
    private val segmentsLock = Any()
    private val recentSegments = ArrayDeque<SpeechSegment>()

    fun resetForNewSession() {
        synchronized(segmentsLock) {
            recentSegments.clear()
        }
    }

    fun recordSpeechSegment(segment: SpeechSegment) {
        synchronized(segmentsLock) {
            // Retain up to 200 incremental chunks (~12-20s of active speech) for live attribution (P0-11/P1-06).
            recentSegments.addLast(segment)
            while (recentSegments.size > 200) {
                recentSegments.removeFirst()
            }
        }
    }

    /**
     * Reconciles Gateway-reported dropped audio sequences (P1-06): removes dropped chunks and
     * shifts subsequent streamStartMs..streamEndMs offsets back so speaker alignment stays locked
     * to the actual ASR-received audio timeline.
     */
    fun reconcileAudioGap(fromSeq: Long, toSeq: Long) {
        if (fromSeq <= 0L || toSeq < fromSeq) return
        synchronized(segmentsLock) {
            if (recentSegments.isEmpty()) return
            var removedDurationMs = 0L
            val rebuilt = ArrayDeque<SpeechSegment>(recentSegments.size)
            for (seg in recentSegments) {
                if (seg.audioSeq in fromSeq..toSeq) {
                    removedDurationMs += (seg.streamEndMs - seg.streamStartMs).coerceAtLeast(0L)
                } else if (removedDurationMs > 0L && seg.audioSeq > toSeq) {
                    rebuilt.addLast(
                        seg.copy(
                            streamStartMs = (seg.streamStartMs - removedDurationMs).coerceAtLeast(0L),
                            streamEndMs = (seg.streamEndMs - removedDurationMs).coerceAtLeast(0L),
                        ),
                    )
                } else {
                    rebuilt.addLast(seg)
                }
            }
            recentSegments.clear()
            recentSegments.addAll(rebuilt)
        }
    }

    suspend fun processUtteranceInShadow(utterance: UtteranceEntity): ShadowProcessingOutcome {
        val nowMs = clockMs()
        val profile = sellerProfileRepository.loadOrDefault()
        val durationMs = max(0L, utterance.endMs - utterance.startMs)
        val serverRole = when (utterance.speakerRole.uppercase()) {
            SpeakerRole.OWNER.name -> SpeakerRole.OWNER
            SpeakerRole.INTERLOCUTOR.name -> SpeakerRole.INTERLOCUTOR
            else -> null
        }

        val observation: SpeakerObservation
        val decision: SpeakerDecision
        if (serverRole != null) {
            val serverConf = (utterance.voiceprintConfidence ?: 0.85f).coerceIn(0f, 1f)
            observation = SpeakerObservation(
                utteranceId = utterance.utteranceId,
                predictedRole = serverRole,
                similarity = serverConf,
                voicedDurationMs = durationMs,
                modelVersion = "gateway-speaker-v3",
                reason = "gateway_server_diarization",
            )
            decision = SpeakerDecision(
                utteranceId = utterance.utteranceId,
                effectiveRole = serverRole,
                decisionSource = "gateway_speaker_v3",
                confirmedByOwner = false,
            )
        } else {
            val enrolled = sellerProfileRepository.loadVoiceprintEmbedding()
            // U5: Slice exact Utterance PCM range across overlapping transmitted VAD segments
            // so multi-speaker VAD spans do not contaminate a single utterance's acoustic embedding.
            val exactPcm = extractExactUtterancePcm(utterance.startMs, utterance.endMs)
            val match = if (exactPcm != null && exactPcm.isNotEmpty()) {
                OnDeviceVoiceprintExtractor.classify(
                    pcm16 = exactPcm,
                    durationMs = durationMs,
                    enrolledEmbedding = enrolled,
                    config = voiceprintConfig,
                )
            } else {
                VoiceprintMatchResult(
                    role = SpeakerRole.UNCERTAIN,
                    confidence = 0f,
                    reason = "no_aligned_segment",
                )
            }
            val modelVer = if (enrolled?.size == 40) {
                OnDeviceVoiceprintExtractor.MODEL_LOGMEL_PROSODY_V3
            } else {
                OnDeviceVoiceprintExtractor.MODEL_SPECTRAL_V1
            }
            observation = SpeakerObservation(
                utteranceId = utterance.utteranceId,
                predictedRole = match.role,
                similarity = match.confidence,
                voicedDurationMs = durationMs,
                modelVersion = modelVer,
                reason = match.reason,
            )
            decision = SpeakerDecision(
                utteranceId = utterance.utteranceId,
                effectiveRole = match.role,
                decisionSource = if (match.role == SpeakerRole.UNCERTAIN) "guarded_uncertain" else "acoustic_auto",
                confirmedByOwner = false,
            )
            utteranceDao.updateAttribution(
                utteranceId = utterance.utteranceId,
                speakerRole = decision.effectiveRole.name,
                confidence = observation.similarity,
            )
        }
        shadowLogDao.insert(
            ShadowLogEntity(
                sessionId = utterance.sessionId,
                utteranceId = utterance.utteranceId,
                kind = "VOICEPRINT",
                wouldTrigger = false,
                topicKey = "",
                predictedSpeaker = observation.predictedRole.name,
                confidence = observation.similarity,
                reason = observation.reason,
                createdAtMs = nowMs,
            ),
        )

        val gate = ShadowAutoGateEvaluator.evaluate(utterance.text, profile)
        shadowLogDao.insert(
            ShadowLogEntity(
                sessionId = utterance.sessionId,
                utteranceId = utterance.utteranceId,
                kind = "AUTO_GATE",
                wouldTrigger = gate.wouldTrigger,
                topicKey = gate.topicKey,
                predictedSpeaker = observation.predictedRole.name,
                confidence = observation.similarity,
                reason = gate.reason,
                createdAtMs = nowMs,
            ),
        )
        return ShadowProcessingOutcome(
            utteranceId = utterance.utteranceId,
            observation = observation,
            decision = decision,
            gate = gate,
        )
    }

    internal fun extractExactUtterancePcm(asrStartMs: Long, asrEndMs: Long): ByteArray? {
        if (asrEndMs <= asrStartMs) return null
        val snapshot = synchronized(segmentsLock) { recentSegments.toList() }
        if (snapshot.isEmpty()) return null
        val stitched = ByteArrayOutputStream()
        for (seg in snapshot) {
            val useStream = seg.streamEndMs > seg.streamStartMs &&
                min(seg.streamEndMs, asrEndMs) > max(seg.streamStartMs, asrStartMs)
            val segStart = if (useStream) seg.streamStartMs else seg.startMs
            val segEnd = if (useStream) seg.streamEndMs else seg.endMs
            val overlapStart = max(segStart, asrStartMs)
            val overlapEnd = min(segEnd, asrEndMs)
            if (overlapEnd <= overlapStart) continue

            val bytesPerMs = maxOf((seg.sampleRateHz * 2L) / 1000L, 1L)
            val startByte = (((overlapStart - segStart) * bytesPerMs).toInt() and 0x7FFFFFFE)
                .coerceIn(0, seg.pcm16.size)
            val endByte = (((overlapEnd - segStart) * bytesPerMs).toInt() and 0x7FFFFFFE)
                .coerceIn(startByte, seg.pcm16.size)
            if (endByte > startByte) {
                stitched.write(seg.pcm16, startByte, endByte - startByte)
            }
        }
        if (stitched.size() > 0) {
            return stitched.toByteArray()
        }
        return findBestOverlappingSegment(snapshot, asrStartMs, asrEndMs)?.pcm16
    }

    private fun findBestOverlappingSegment(
        snapshot: List<SpeechSegment>,
        asrStartMs: Long,
        asrEndMs: Long,
    ): SpeechSegment? {
        var best: SpeechSegment? = null
        var bestOverlap = 0L
        for (seg in snapshot) {
            // Prefer stream-relative overlap (compatible with DashScope & Mock ASR begin_time/end_time).
            val streamOverlap = min(seg.streamEndMs, asrEndMs) - max(seg.streamStartMs, asrStartMs)
            val wallOverlap = min(seg.endMs, asrEndMs) - max(seg.startMs, asrStartMs)
            val overlap = max(streamOverlap, wallOverlap)
            if (overlap > bestOverlap) {
                bestOverlap = overlap
                best = seg
            }
        }
        return best
    }
}
