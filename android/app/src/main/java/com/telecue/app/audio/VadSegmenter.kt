package com.telecue.app.audio

import java.io.ByteArrayOutputStream
import kotlin.math.sqrt

data class SpeechSegment(
    val segmentId: String,
    val pcm16: ByteArray,
    val startMs: Long,
    val endMs: Long,
    val streamStartMs: Long = 0L,
    val streamEndMs: Long = 0L,
    val sampleRateHz: Int = 16000,
) {
    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is SpeechSegment) return false
        return segmentId == other.segmentId &&
            startMs == other.startMs &&
            endMs == other.endMs &&
            streamStartMs == other.streamStartMs &&
            streamEndMs == other.streamEndMs &&
            sampleRateHz == other.sampleRateHz &&
            pcm16.contentEquals(other.pcm16)
    }

    override fun hashCode(): Int {
        var result = segmentId.hashCode()
        result = 31 * result + pcm16.contentHashCode()
        result = 31 * result + startMs.hashCode()
        result = 31 * result + endMs.hashCode()
        result = 31 * result + streamStartMs.hashCode()
        result = 31 * result + streamEndMs.hashCode()
        return result
    }
}

/**
 * Pluggable speech-probability detector (Silero VAD ONNX runtime or deterministic energy detector).
 */
fun interface SpeechProbabilityDetector {
    fun speechProbability(pcm16: ByteArray): Float
}

/**
 * Lightweight on-device RMS energy speech detector (zero external native dependency fallback).
 */
class RmsEnergySpeechDetector(
    private val normalizationFloor: Float = 2000f,
) : SpeechProbabilityDetector {
    override fun speechProbability(pcm16: ByteArray): Float {
        if (pcm16.size < 2) return 0f
        var sumSq = 0.0
        val sampleCount = pcm16.size / 2
        for (i in 0 until sampleCount) {
            val lo = pcm16[i * 2].toInt() and 0xFF
            val hi = pcm16[i * 2 + 1].toInt()
            val sample = (hi shl 8) or lo
            sumSq += sample.toDouble() * sample.toDouble()
        }
        val rms = sqrt(sumSq / sampleCount)
        return (rms / normalizationFloor).toFloat().coerceIn(0f, 1f)
    }
}

data class VadConfig(
    val speechThreshold: Float = 0.5f,
    val preSpeechFrames: Int = 3,
    val postSpeechFrames: Int = 4,
    val frameDurationMs: Long = 32L,
    val maxSegmentDurationMs: Long = 10_000L,
)

/**
 * On-device VAD framer preserving pre-speech and post-speech buffers with bounded max segment
 * duration, wall-clock timestamps, and stream-relative PCM offsets for ASR alignment.
 */
class VadSegmenter(
    private val detector: SpeechProbabilityDetector = RmsEnergySpeechDetector(),
    private val config: VadConfig = VadConfig(),
) {
    private val preBuffer = ArrayDeque<AudioFrame>()
    private val activeBuffer = ByteArrayOutputStream()
    private var inSpeech = false
    private var silenceStreak = 0
    private var segmentStartMs = 0L
    private var lastFrameEndMs = 0L
    private var cumulativeStreamMs = 0L
    private var seq = 0

    /** Clears pending audio buffers on pause without resetting the active ASR stream timeline. */
    fun clearPendingBuffers() {
        preBuffer.clear()
        activeBuffer.reset()
        inSpeech = false
        silenceStreak = 0
        segmentStartMs = 0L
        lastFrameEndMs = 0L
    }

    /** Full reset for a new Session or a freshly reconnected ASR stream timeline. */
    fun reset() {
        clearPendingBuffers()
        cumulativeStreamMs = 0L
    }

    fun feed(frame: AudioFrame): SpeechSegment? {
        val prob = detector.speechProbability(frame.pcm16)
        val isSpeech = prob >= config.speechThreshold
        val frameEndMs = frame.timestampMs + config.frameDurationMs

        if (!inSpeech) {
            if (isSpeech) {
                inSpeech = true
                silenceStreak = 0
                activeBuffer.reset()
                segmentStartMs = preBuffer.firstOrNull()?.timestampMs ?: frame.timestampMs
                while (preBuffer.isNotEmpty()) {
                    activeBuffer.write(preBuffer.removeFirst().pcm16)
                }
                activeBuffer.write(frame.pcm16)
                lastFrameEndMs = frameEndMs
                if (activeDurationMs(frame.sampleRateHz) >= config.maxSegmentDurationMs) {
                    return emitActiveSegment(frame.sampleRateHz)
                }
            } else {
                preBuffer.addLast(frame)
                while (preBuffer.size > config.preSpeechFrames) {
                    preBuffer.removeFirst()
                }
            }
            return null
        }

        // Currently in speech: append frame and enforce bounded max segment length.
        activeBuffer.write(frame.pcm16)
        lastFrameEndMs = frameEndMs

        if (activeDurationMs(frame.sampleRateHz) >= config.maxSegmentDurationMs) {
            return emitActiveSegment(frame.sampleRateHz)
        }

        if (isSpeech) {
            silenceStreak = 0
            return null
        }

        silenceStreak += 1
        if (silenceStreak >= config.postSpeechFrames) {
            return emitActiveSegment(frame.sampleRateHz)
        }
        return null
    }

    fun flush(sampleRateHz: Int = 16000): SpeechSegment? {
        if (!inSpeech || activeBuffer.size() == 0) return null
        return emitActiveSegment(sampleRateHz)
    }

    private fun activeDurationMs(sampleRateHz: Int): Long {
        val bytesPerMs = maxOf((sampleRateHz * 2L) / 1000L, 1L)
        return activeBuffer.size().toLong() / bytesPerMs
    }

    private fun emitActiveSegment(sampleRateHz: Int): SpeechSegment {
        seq += 1
        val pcm = activeBuffer.toByteArray()
        val bytesPerMs = maxOf((sampleRateHz * 2L) / 1000L, 1L)
        val durationMs = pcm.size.toLong() / bytesPerMs
        val streamStart = cumulativeStreamMs
        val streamEnd = streamStart + durationMs
        cumulativeStreamMs = streamEnd

        val segment = SpeechSegment(
            segmentId = "seg_$seq",
            pcm16 = pcm,
            startMs = segmentStartMs,
            endMs = lastFrameEndMs,
            streamStartMs = streamStart,
            streamEndMs = streamEnd,
            sampleRateHz = sampleRateHz,
        )
        inSpeech = false
        silenceStreak = 0
        activeBuffer.reset()
        preBuffer.clear()
        return segment
    }
}
