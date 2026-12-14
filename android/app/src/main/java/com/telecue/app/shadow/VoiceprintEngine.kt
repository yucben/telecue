package com.telecue.app.shadow

import com.telecue.app.domain.SpeakerRole
import java.io.ByteArrayOutputStream
import kotlin.math.PI
import kotlin.math.abs
import kotlin.math.ceil
import kotlin.math.cos
import kotlin.math.floor
import kotlin.math.ln
import kotlin.math.log10
import kotlin.math.max
import kotlin.math.min
import kotlin.math.pow
import kotlin.math.roundToInt
import kotlin.math.sin
import kotlin.math.sqrt

data class VoiceprintConfig(
    val minEnrollmentDurationMs: Long = 30_000L,
    val minUtteranceDurationMs: Long = 1_500L,
    val minSignalRms: Float = 0.005f,
    val ownerThreshold: Float = 0.85f,
    val interlocutorThreshold: Float = 0.55f,
    val logMelOwnerThreshold: Float = 0.72f,
    val logMelInterlocutorThreshold: Float = 0.42f,
    val sampleRateHz: Int = 16_000,
)

data class VoiceprintMatchResult(
    val role: SpeakerRole,
    val confidence: Float,
    val reason: String,
)

/**
 * Deterministic on-device acoustic speaker embedding extractor.
 * Supports:
 * 1. `logmel-prosody-v3` (40-dim channel-invariant CMN Log-Mel + F0/Harmonic signed unit vector,
 *    mathematically aligned with Gateway's `AcousticLogMelSpeakerExtractor`).
 * 2. `spectral-v1` (legacy 16-dim positive spectral-band embedding preserved for backward compatibility).
 */
object OnDeviceVoiceprintExtractor {
    const val MODEL_LOGMEL_PROSODY_V3 = "logmel-prosody-v3"
    const val MODEL_SPECTRAL_V1 = "spectral-v1"

    private val probeFrequenciesHz = floatArrayOf(
        120f, 180f, 250f, 350f, 500f, 700f, 950f, 1250f,
        1600f, 2000f, 2500f, 3100f, 3800f, 4600f, 5600f,
    )

    private val hann512: DoubleArray = DoubleArray(512) { n ->
        0.5 - 0.5 * cos((2.0 * PI * n.toDouble()) / 512.0)
    }

    private val mel24Fb16k: Array<DoubleArray> by lazy {
        buildMelFilterbank(numBands = 24, fftSize = 512, sampleRateHz = 16_000)
    }

    private fun hzToMel(hz: Double): Double = 2595.0 * log10(1.0 + hz / 700.0)
    private fun melToHz(mel: Double): Double = 700.0 * (10.0.pow(mel / 2595.0) - 1.0)

    private fun buildMelFilterbank(
        numBands: Int = 24,
        fftSize: Int = 512,
        sampleRateHz: Int = 16_000,
        fMinHz: Double = 80.0,
        fMaxHz: Double = 7600.0,
    ): Array<DoubleArray> {
        val numBins = fftSize / 2 + 1
        val nyquist = sampleRateHz / 2.0
        val melMin = hzToMel(fMinHz)
        val melMax = hzToMel(min(fMaxHz, nyquist))
        val totalPts = numBands + 2
        val hzPoints = DoubleArray(totalPts) { idx ->
            val mel = melMin + (melMax - melMin) * (idx.toDouble() / (totalPts - 1).toDouble())
            melToHz(mel)
        }
        val binFreqs = DoubleArray(numBins) { b ->
            nyquist * (b.toDouble() / (numBins - 1).toDouble())
        }
        return Array(numBands) { m ->
            val left = hzPoints[m]
            val center = hzPoints[m + 1]
            val right = hzPoints[m + 2]
            val upDen = max(center - left, 1e-6)
            val downDen = max(right - center, 1e-6)
            DoubleArray(numBins) { b ->
                val f = binFreqs[b]
                val up = (f - left) / upDen
                val down = (right - f) / downDen
                max(0.0, min(up, down))
            }
        }
    }

    private fun fftInPlace(re: DoubleArray, im: DoubleArray, invert: Boolean) {
        val n = re.size
        var j = 0
        for (i in 1 until n) {
            var bit = n shr 1
            while ((j and bit) != 0) {
                j = j xor bit
                bit = bit shr 1
            }
            j = j xor bit
            if (i < j) {
                val tr = re[i]
                re[i] = re[j]
                re[j] = tr
                val ti = im[i]
                im[i] = im[j]
                im[j] = ti
            }
        }
        var len = 2
        while (len <= n) {
            val ang = 2.0 * PI / len.toDouble() * if (invert) 1.0 else -1.0
            val wlenRe = cos(ang)
            val wlenIm = sin(ang)
            var i = 0
            while (i < n) {
                var wRe = 1.0
                var wIm = 0.0
                val half = len shr 1
                for (k in 0 until half) {
                    val uRe = re[i + k]
                    val uIm = im[i + k]
                    val vRe = re[i + k + half] * wRe - im[i + k + half] * wIm
                    val vIm = re[i + k + half] * wIm + im[i + k + half] * wRe
                    re[i + k] = uRe + vRe
                    im[i + k] = uIm + vIm
                    re[i + k + half] = uRe - vRe
                    im[i + k + half] = uIm - vIm
                    val nextWRe = wRe * wlenRe - wIm * wlenIm
                    wIm = wRe * wlenIm + wIm * wlenRe
                    wRe = nextWRe
                }
                i += len
            }
            len = len shl 1
        }
        if (invert) {
            val invN = 1.0 / n.toDouble()
            for (i in 0 until n) {
                re[i] *= invN
                im[i] *= invN
            }
        }
    }

    /**
     * Extracts the 40-dim channel-invariant CMN Log-Mel + F0/Harmonic speaker embedding (`logmel-prosody-v3`)
     * aligned with Gateway's `AcousticLogMelSpeakerExtractor`.
     */
    fun extractLogMelProsodyEmbedding(
        pcm16: ByteArray,
        sampleRateHz: Int = 16_000,
        minSignalRms: Float = 0.005f,
    ): List<Float>? {
        val sampleCount = pcm16.size / 2
        if (sampleCount < 512) return null

        val rawSamples = DoubleArray(sampleCount)
        var sumSq = 0.0
        for (i in 0 until sampleCount) {
            val lo = pcm16[i * 2].toInt() and 0xFF
            val hi = pcm16[i * 2 + 1].toInt()
            val v = ((hi shl 8) or lo).toDouble() / 32768.0
            rawSamples[i] = v
            sumSq += v * v
        }
        val overallRms = sqrt(sumSq / sampleCount.toDouble())
        if (overallRms < minSignalRms.toDouble()) return null

        val pre = DoubleArray(sampleCount)
        pre[0] = rawSamples[0]
        for (i in 1 until sampleCount) {
            pre[i] = rawSamples[i] - 0.97 * rawSamples[i - 1]
        }

        val frameLen = 512
        val baseHop = max(1, (sampleRateHz * 0.010).roundToInt())
        val maxFrames = 160
        val totalSpan = sampleCount - frameLen
        val starts: IntArray = if (totalSpan <= 0) {
            intArrayOf(0)
        } else {
            val estCount = totalSpan / baseHop + 1
            if (estCount <= maxFrames) {
                IntArray(estCount) { idx -> idx * baseHop }
            } else {
                IntArray(maxFrames) { idx -> ((idx.toLong() * totalSpan.toLong()) / (maxFrames - 1)).toInt() }
            }
        }

        val frameRms = DoubleArray(starts.size)
        var maxRms = 0.0
        for (idx in starts.indices) {
            val s = starts[idx]
            var fSq = 0.0
            for (n in 0 until frameLen) {
                val x = rawSamples[s + n]
                fSq += x * x
            }
            val r = sqrt(fSq / frameLen.toDouble())
            frameRms[idx] = r
            if (r > maxRms) maxRms = r
        }

        val activeThresh = max(minSignalRms.toDouble(), 0.18 * maxRms)
        val activeIndices = ArrayList<Int>(starts.size)
        for (idx in starts.indices) {
            if (frameRms[idx] >= activeThresh) {
                activeIndices.add(idx)
            }
        }
        if (activeIndices.size < 3) return null

        val fb = if (sampleRateHz == 16_000) {
            mel24Fb16k
        } else {
            buildMelFilterbank(numBands = 24, fftSize = frameLen, sampleRateHz = sampleRateHz)
        }
        val numBins = frameLen / 2 + 1
        val nyquist = sampleRateHz / 2.0
        val binFreqs = DoubleArray(numBins) { b -> nyquist * (b.toDouble() / (numBins - 1).toDouble()) }

        val activeCount = activeIndices.size
        val logMelFrames = Array(activeCount) { DoubleArray(24) }
        val bandMean = DoubleArray(24)
        var centroidSum = 0.0
        var rolloffSum = 0.0

        val fftRe = DoubleArray(frameLen)
        val fftIm = DoubleArray(frameLen)
        val power = DoubleArray(numBins)

        for (aIdx in 0 until activeCount) {
            val s = starts[activeIndices[aIdx]]
            for (n in 0 until frameLen) {
                fftRe[n] = pre[s + n] * hann512[n]
                fftIm[n] = 0.0
            }
            fftInPlace(fftRe, fftIm, invert = false)

            var pSum = 1e-10
            var weightedFreq = 0.0
            for (b in 0 until numBins) {
                val p = (fftRe[b] * fftRe[b] + fftIm[b] * fftIm[b]) / frameLen.toDouble()
                power[b] = p
                pSum += p
                weightedFreq += p * binFreqs[b]
            }
            centroidSum += weightedFreq / pSum

            val rolloffTarget = 0.85 * pSum
            var cumP = 0.0
            var rollBin = numBins - 1
            for (b in 0 until numBins) {
                cumP += power[b]
                if (cumP >= rolloffTarget) {
                    rollBin = b
                    break
                }
            }
            rolloffSum += binFreqs[rollBin]

            for (m in 0 until 24) {
                val weights = fb[m]
                var melE = 0.0
                for (b in 0 until numBins) {
                    melE += power[b] * weights[b]
                }
                val lm = ln(melE + 1e-10)
                logMelFrames[aIdx][m] = lm
                bandMean[m] += lm
            }
        }

        var globalBandMean = 0.0
        for (m in 0 until 24) {
            bandMean[m] /= activeCount.toDouble()
            globalBandMean += bandMean[m]
        }
        globalBandMean /= 24.0

        val cmn = DoubleArray(24) { m -> (bandMean[m] - globalBandMean) * 0.5 }
        val bandStd = DoubleArray(24)
        for (m in 0 until 24) {
            var varSum = 0.0
            val mu = bandMean[m]
            for (aIdx in 0 until activeCount) {
                val d = logMelFrames[aIdx][m] - mu
                varSum += d * d
            }
            bandStd[m] = sqrt(varSum / activeCount.toDouble())
        }
        val groupedStd = DoubleArray(8) { g ->
            ((bandStd[g * 3] + bandStd[g * 3 + 1] + bandStd[g * 3 + 2]) / 3.0) * 0.35
        }

        val minLag = max(8, floor(sampleRateHz.toDouble() / 400.0).toInt())
        val maxLag = min(frameLen - 16, ceil(sampleRateHz.toDouble() / 75.0).toInt())
        val pitchThresh = max(minSignalRms.toDouble() * 1.5, 0.25 * maxRms)
        val voicedIndices = ArrayList<Int>(activeCount)
        for (idx in activeIndices) {
            if (frameRms[idx] >= pitchThresh) {
                voicedIndices.add(idx)
            }
        }
        val pitchCandidates = if (voicedIndices.isNotEmpty()) voicedIndices else activeIndices
        val candidateLimit = min(64, pitchCandidates.size)

        val acfRe = DoubleArray(frameLen * 2)
        val acfIm = DoubleArray(frameLen * 2)
        val energyPrefix = DoubleArray(frameLen)
        val f0Values = ArrayList<Double>(candidateLimit)
        val rmaxValues = ArrayList<Double>(candidateLimit)

        for (cIdx in 0 until candidateLimit) {
            val s = starts[pitchCandidates[cIdx]]
            var runningE = 0.0
            for (n in 0 until frameLen) {
                val xw = rawSamples[s + n] * hann512[n]
                acfRe[n] = xw
                acfIm[n] = 0.0
                runningE += xw * xw
                energyPrefix[n] = runningE
            }
            for (n in frameLen until frameLen * 2) {
                acfRe[n] = 0.0
                acfIm[n] = 0.0
            }
            val totalE = energyPrefix[frameLen - 1]
            if (totalE <= 1e-9) continue

            fftInPlace(acfRe, acfIm, invert = false)
            for (k in acfRe.indices) {
                acfRe[k] = acfRe[k] * acfRe[k] + acfIm[k] * acfIm[k]
                acfIm[k] = 0.0
            }
            fftInPlace(acfRe, acfIm, invert = true)

            var bestR = -1.0
            var bestLag = 0
            for (lag in minLag..maxLag) {
                val e0 = energyPrefix[frameLen - 1 - lag]
                val e1 = totalE - energyPrefix[lag - 1]
                val denom = sqrt(max(0.0, e0 * e1)) + 1e-8
                val r = acfRe[lag] / denom
                if (r > bestR) {
                    bestR = r
                    bestLag = lag
                }
            }
            rmaxValues.add(bestR.coerceIn(0.0, 1.0))
            if (bestR >= 0.32 && bestLag > 0) {
                f0Values.add(sampleRateHz.toDouble() / bestLag.toDouble())
            }
        }

        val logF0Norm: Double
        val f0Cv: Double
        if (f0Values.isNotEmpty()) {
            val meanF0 = f0Values.sum() / f0Values.size.toDouble()
            var f0Var = 0.0
            for (v in f0Values) {
                val d = v - meanF0
                f0Var += d * d
            }
            val stdF0 = sqrt(f0Var / f0Values.size.toDouble())
            logF0Norm = (ln(meanF0.coerceIn(65.0, 420.0) / 65.0) / ln(420.0 / 65.0)) * 1.6 - 0.8
            f0Cv = min(0.8, stdF0 / max(meanF0, 1.0))
        } else {
            logF0Norm = 0.0
            f0Cv = 0.0
        }

        val meanHarm = if (rmaxValues.isNotEmpty()) (rmaxValues.sum() / rmaxValues.size.toDouble()) - 0.5 else -0.2
        val voicedRatio = (f0Values.size.toDouble() / max(1, candidateLimit).toDouble()) - 0.5
        val meanCentroidNorm = ((centroidSum / activeCount.toDouble()) - 1800.0) / 1800.0
        val meanRolloffNorm = ((rolloffSum / activeCount.toDouble()) - 3400.0) / 2500.0

        var lowMean = 0.0
        var midMean = 0.0
        var highMean = 0.0
        for (i in 0 until 8) {
            lowMean += bandMean[i]
            midMean += bandMean[i + 8]
            highMean += bandMean[i + 16]
        }
        val spectralTilt = ((lowMean - highMean) / 8.0) * 0.25
        val formantBalance = ((midMean - lowMean) / 8.0) * 0.25

        val vec = DoubleArray(40)
        for (i in 0 until 24) vec[i] = cmn[i]
        for (i in 0 until 8) vec[24 + i] = groupedStd[i]
        vec[32] = logF0Norm
        vec[33] = f0Cv
        vec[34] = meanHarm
        vec[35] = voicedRatio
        vec[36] = meanCentroidNorm.coerceIn(-1.2, 1.2) * 0.45
        vec[37] = meanRolloffNorm.coerceIn(-1.2, 1.2) * 0.45
        vec[38] = spectralTilt.coerceIn(-1.2, 1.2)
        vec[39] = formantBalance.coerceIn(-1.2, 1.2)

        var normSq = 0.0
        for (x in vec) normSq += x * x
        val norm = sqrt(normSq)
        if (norm <= 1e-8 || !norm.isFinite()) return null
        return vec.map { (it / norm).toFloat() }
    }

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

    fun cosineSimilaritySigned(a: List<Float>, b: List<Float>): Float {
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
        return (dot / denom).toFloat().coerceIn(-1f, 1f)
    }

    fun cosineSimilarity(a: List<Float>, b: List<Float>): Float =
        cosineSimilaritySigned(a, b).coerceIn(0f, 1f)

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
        if (enrolledEmbedding.size == 40) {
            val candidate = extractLogMelProsodyEmbedding(pcm16, config.sampleRateHz, config.minSignalRms)
                ?: return VoiceprintMatchResult(SpeakerRole.UNCERTAIN, 0f, "low_signal_energy")
            val sim = cosineSimilaritySigned(candidate, enrolledEmbedding)
            return when {
                sim >= config.logMelOwnerThreshold ->
                    VoiceprintMatchResult(SpeakerRole.OWNER, sim.coerceIn(0f, 1f), "logmel_similarity_high")
                sim <= config.logMelInterlocutorThreshold ->
                    VoiceprintMatchResult(
                        SpeakerRole.INTERLOCUTOR,
                        ((1f - sim) * 0.5f).coerceIn(0.55f, 0.99f),
                        "logmel_similarity_low",
                    )
                else ->
                    VoiceprintMatchResult(SpeakerRole.UNCERTAIN, max(0f, sim), "logmel_similarity_ambiguous")
            }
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
    private val modelVersion: String = OnDeviceVoiceprintExtractor.MODEL_SPECTRAL_V1,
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
        return if (modelVersion == OnDeviceVoiceprintExtractor.MODEL_LOGMEL_PROSODY_V3) {
            OnDeviceVoiceprintExtractor.extractLogMelProsodyEmbedding(raw, config.sampleRateHz, config.minSignalRms)
        } else {
            OnDeviceVoiceprintExtractor.extractEmbedding(raw, config.sampleRateHz, config.minSignalRms)
        }
    }

    fun reset() {
        buffer.reset()
        accumulatedDurationMs = 0L
    }
}
