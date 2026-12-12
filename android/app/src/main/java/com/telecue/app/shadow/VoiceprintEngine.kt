package com.telecue.app.shadow

import com.telecue.app.domain.SpeakerRole
import java.io.ByteArrayOutputStream
import kotlin.math.PI
import kotlin.math.abs
import kotlin.math.cos
import kotlin.math.sin
import kotlin.math.sqrt

data class VoiceprintConfig(
    val minEnrollmentDurationMs: Long = 30_000L,
    val minUtteranceDurationMs: Long = 1_500L,
    val minSignalRms: Float = 0.005f,
    val ownerThreshold: Float = 0.85f,
    val interlocutorThreshold: Float = 0.55f,
    val sampleRateHz: Int = 16_000,
)

data class VoiceprintMatchResult(
    val role: SpeakerRole,
    val confidence: Float,
    val reason: String,
)

/**
 * Deterministic on-device spectral-band acoustic embedding extractor.
 * Averages spectral magnitudes across multiple windows over the full PCM buffer and guards
 * against near-silent enrollment clips.
 */
object OnDeviceVoiceprintExtractor {
    private val probeFrequenciesHz = floatArrayOf(
        120f, 180f, 250f, 350f, 500f, 700f, 950f, 1250f,
        1600f, 2000f, 2500f, 3100f, 3800f, 4600f, 5600f,
    )

    fun extractEmbedding(
        pcm16: ByteArray,
        sampleRateHz: Int = 16_000,
        minSignalRms: Float = 0.005f,
    ): List<Float>? {
        val sampleCount = pcm16.size / 2
        if (sampleCount < 16) return null

        val samples = FloatArray(sampleCount)
        var sumSq = 0.0
        var zcr = 0
        for (i in 0 until sampleCount) {
            val lo = pcm16[i * 2].toInt() and 0xFF
            val hi = pcm16[i * 2 + 1].toInt()
            val v = ((hi shl 8) or lo) / 32768f
            samples[i] = v
            sumSq += v.toDouble() * v.toDouble()
            if (i > 0 && ((samples[i - 1] >= 0f && v < 0f) || (samples[i - 1] < 0f && v >= 0f))) {
                zcr += 1
            }
        }
        val rms = sqrt(sumSq / sampleCount).toFloat()
        if (rms < minSignalRms) return null

        // Sample up to 12 evenly distributed 1024-sample windows across the entire recording.
        val windowLen = minOf(sampleCount, 1024)
        val maxWindows = 12
        val windowCount = minOf(maxWindows, maxOf(1, sampleCount / windowLen))
        val stride = if (windowCount > 1) (sampleCount - windowLen) / (windowCount - 1) else 0

        val raw = FloatArray(16)
        for (w in 0 until windowCount) {
            val offset = w * stride
            for (b in probeFrequenciesHz.indices) {
                val freq = probeFrequenciesHz[b]
                val omega = (2.0 * PI * freq) / sampleRateHz.toDouble()
                var real = 0.0
                var imag = 0.0
                for (n in 0 until windowLen) {
                    val s = samples[offset + n].toDouble()
                    real += s * cos(omega * n)
                    imag += s * sin(omega * n)
                }
                raw[b] += (sqrt(real * real + imag * imag) / windowLen).toFloat() / windowCount
            }
        }
        raw[15] = (zcr.toFloat() / sampleCount.toFloat()).coerceIn(0f, 1f)

        var normSq = 0.0
        for (x in raw) normSq += x.toDouble() * x.toDouble()
        val norm = sqrt(normSq).toFloat()
        if (norm <= 1e-6f) return null
        return raw.map { abs(it) / norm }
    }

    fun cosineSimilarity(a: List<Float>, b: List<Float>): Float {
        if (a.size != b.size || a.isEmpty()) return 0f
        var dot = 0.0
        var normA = 0.0
        var normB = 0.0
        for (i in a.indices) {
            dot += a[i] * b[i]
            normA += a[i] * a[i]
            normB += b[i] * b[i]
        }
        val denom = sqrt(normA) * sqrt(normB)
        if (denom <= 1e-6) return 0f
        return (dot / denom).toFloat().coerceIn(0f, 1f)
    }

    fun classify(
        pcm16: ByteArray,
        durationMs: Long,
        enrolledEmbedding: List<Float>?,
        config: VoiceprintConfig = VoiceprintConfig(),
    ): VoiceprintMatchResult {
        if (enrolledEmbedding == null || enrolledEmbedding.all { it == 0f }) {
            return VoiceprintMatchResult(SpeakerRole.UNCERTAIN, 0f, "not_enrolled")
        }
        // ADR-0002: short utterances (0.5-1.5s like "周五发你") have high far-field error rates.
        if (durationMs < config.minUtteranceDurationMs) {
            return VoiceprintMatchResult(SpeakerRole.UNCERTAIN, 0f, "short_utterance_guard")
        }
        val candidate = extractEmbedding(pcm16, config.sampleRateHz, config.minSignalRms)
            ?: return VoiceprintMatchResult(SpeakerRole.UNCERTAIN, 0f, "low_signal_energy")
        val sim = cosineSimilarity(candidate, enrolledEmbedding)
        return when {
            sim >= config.ownerThreshold -> VoiceprintMatchResult(SpeakerRole.OWNER, sim, "similarity_high")
            sim <= config.interlocutorThreshold -> VoiceprintMatchResult(SpeakerRole.INTERLOCUTOR, 1f - sim, "similarity_low")
            else -> VoiceprintMatchResult(SpeakerRole.UNCERTAIN, sim, "similarity_ambiguous")
        }
    }
}

/**
 * 30-second local Owner voiceprint enrollment accumulator.
 * Computes a compact embedding on-device and clears raw PCM immediately upon completion.
 */
class OwnerVoiceprintEnroller(
    private val config: VoiceprintConfig = VoiceprintConfig(),
) {
    private val buffer = ByteArrayOutputStream()
    var accumulatedDurationMs: Long = 0L
        private set

    val isReady: Boolean
        get() = accumulatedDurationMs >= config.minEnrollmentDurationMs

    val progressFraction: Float
        get() = (accumulatedDurationMs.toFloat() / config.minEnrollmentDurationMs.toFloat()).coerceIn(0f, 1f)

    fun appendPcm(pcm16: ByteArray) {
        if (pcm16.isEmpty()) return
        buffer.write(pcm16)
        val bytesPerMs = (config.sampleRateHz * 2L) / 1000L
        accumulatedDurationMs += pcm16.size / maxOf(bytesPerMs, 1L)
    }

    fun finalizeEmbedding(): List<Float>? {
        if (!isReady) return null
        val raw = buffer.toByteArray()
        buffer.reset()
        accumulatedDurationMs = 0L
        return OnDeviceVoiceprintExtractor.extractEmbedding(raw, config.sampleRateHz, config.minSignalRms)
    }

    fun reset() {
        buffer.reset()
        accumulatedDurationMs = 0L
    }
}
