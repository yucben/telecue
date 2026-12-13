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
    val audioSeq: Long = 0L,
    val track: AudioTrackKind = AudioTrackKind.MIC,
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
    val streamEmitChunkFrames: Int = 2,
)

/**
 * Incremental speech events for low-latency streaming upload (U1).
 */
sealed interface SpeechEvent {
    val spanId: Long

    data class Started(
        override val spanId: Long,
        val startMs: Long,
    ) : SpeechEvent

    data class Audio(
        override val spanId: Long,
        val firstSample: Long,
        val pcm16: ByteArray,
        val startMs: Long,
        val endMs: Long,
        val sampleRateHz: Int = 16000,
        val track: AudioTrackKind = AudioTrackKind.MIC,
    ) : SpeechEvent {
        override fun equals(other: Any?): Boolean {
            if (this === other) return true
            if (other !is Audio) return false
            return spanId == other.spanId &&
                firstSample == other.firstSample &&
                startMs == other.startMs &&
                endMs == other.endMs &&
                sampleRateHz == other.sampleRateHz &&
                pcm16.contentEquals(other.pcm16)
        }

        override fun hashCode(): Int {
            var result = spanId.hashCode()
            result = 31 * result + firstSample.hashCode()
            result = 31 * result + pcm16.contentHashCode()
            result = 31 * result + startMs.hashCode()
            result = 31 * result + endMs.hashCode()
            return result
        }
    }

    data class Ended(
        override val spanId: Long,
        val segment: SpeechSegment,
    ) : SpeechEvent
}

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
    private val pendingStreamChunk = ByteArrayOutputStream()
    private var pendingChunkFrames = 0
    private var pendingChunkStartMs = 0L
    private var inSpeech = false
    private var silenceStreak = 0
    private var segmentStartMs = 0L
    private var lastFrameEndMs = 0L
    private var cumulativeStreamMs = 0L
    private var totalEmittedSamples = 0L
    private var activeSpanId = 0L
    private var activeTrack: AudioTrackKind = AudioTrackKind.MIC
    private var seq = 0

    /** Clears pending audio buffers on pause without resetting the active ASR stream timeline. */
    fun clearPendingBuffers() {
        preBuffer.clear()
        activeBuffer.reset()
        pendingStreamChunk.reset()
        pendingChunkFrames = 0
        pendingChunkStartMs = 0L
        inSpeech = false
        silenceStreak = 0
        segmentStartMs = 0L
        lastFrameEndMs = 0L
    }

    /** Full reset for a new Session or a freshly reconnected ASR stream timeline. */
    fun reset() {
        clearPendingBuffers()
        cumulativeStreamMs = 0L
        totalEmittedSamples = 0L
        activeSpanId = 0L
    }

    /**
     * Streaming VAD entry point (U1): emits Started + pre-buffered Audio immediately on speech onset,
     * incremental Audio chunks every [VadConfig.streamEmitChunkFrames] frames (default 64ms),
     * and Ended(segment) when post-silence or maxSegmentDurationMs closes the span.
     */
    fun feedStreaming(frame: AudioFrame): List<SpeechEvent> {
        val prob = detector.speechProbability(frame.pcm16)
        val isSpeech = prob >= config.speechThreshold
        val frameEndMs = frame.timestampMs + config.frameDurationMs
        val events = mutableListOf<SpeechEvent>()

        if (!inSpeech) {
            if (isSpeech) {
                inSpeech = true
                silenceStreak = 0
                activeSpanId += 1L
                activeTrack = frame.track
                activeBuffer.reset()
                pendingStreamChunk.reset()
                pendingChunkFrames = 0
                segmentStartMs = preBuffer.firstOrNull()?.timestampMs ?: frame.timestampMs
                pendingChunkStartMs = segmentStartMs
                events.add(SpeechEvent.Started(spanId = activeSpanId, startMs = segmentStartMs))

                while (preBuffer.isNotEmpty()) {
                    val pre = preBuffer.removeFirst()
                    activeBuffer.write(pre.pcm16)
                    pendingStreamChunk.write(pre.pcm16)
                }
                activeBuffer.write(frame.pcm16)
                pendingStreamChunk.write(frame.pcm16)
                lastFrameEndMs = frameEndMs

                // Emit pre-speech + onset audio immediately so ASR starts receiving right away.
                drainPendingStreamChunk(frame.sampleRateHz, lastFrameEndMs)?.let { events.add(it) }

                if (activeDurationMs(frame.sampleRateHz) >= config.maxSegmentDurationMs) {
                    events.add(SpeechEvent.Ended(activeSpanId, emitActiveSegment(frame.sampleRateHz)))
                }
            } else {
                preBuffer.addLast(frame)
                while (preBuffer.size > config.preSpeechFrames) {
                    preBuffer.removeFirst()
                }
            }
            return events
        }

        // Currently in speech: accumulate both full-segment archive and incremental stream chunk.
        if (pendingStreamChunk.size() == 0) {
            pendingChunkStartMs = frame.timestampMs
        }
        activeBuffer.write(frame.pcm16)
        pendingStreamChunk.write(frame.pcm16)
        pendingChunkFrames += 1
        lastFrameEndMs = frameEndMs

        val reachedMax = activeDurationMs(frame.sampleRateHz) >= config.maxSegmentDurationMs
        val reachedChunk = pendingChunkFrames >= maxOf(1, config.streamEmitChunkFrames)
        val reachedSilenceEnd = if (isSpeech) {
            silenceStreak = 0
            false
        } else {
            silenceStreak += 1
            silenceStreak >= config.postSpeechFrames
        }

        if (reachedChunk || reachedMax || reachedSilenceEnd) {
            drainPendingStreamChunk(frame.sampleRateHz, lastFrameEndMs)?.let { events.add(it) }
        }
        if (reachedMax || reachedSilenceEnd) {
            events.add(SpeechEvent.Ended(activeSpanId, emitActiveSegment(frame.sampleRateHz)))
        }
        return events
    }

    fun flushStreaming(sampleRateHz: Int = 16000): List<SpeechEvent> {
        if (!inSpeech || activeBuffer.size() == 0) return emptyList()
        val events = mutableListOf<SpeechEvent>()
        drainPendingStreamChunk(sampleRateHz, lastFrameEndMs)?.let { events.add(it) }
        events.add(SpeechEvent.Ended(activeSpanId, emitActiveSegment(sampleRateHz)))
        return events
    }

    private fun drainPendingStreamChunk(sampleRateHz: Int, endMs: Long): SpeechEvent.Audio? {
        if (pendingStreamChunk.size() == 0) return null
        val pcm = pendingStreamChunk.toByteArray()
        pendingStreamChunk.reset()
        pendingChunkFrames = 0
        val firstSample = totalEmittedSamples
        totalEmittedSamples += (pcm.size / 2).toLong()
        return SpeechEvent.Audio(
            spanId = activeSpanId,
            firstSample = firstSample,
            pcm16 = pcm,
            startMs = pendingChunkStartMs,
            endMs = endMs,
            sampleRateHz = sampleRateHz,
            track = activeTrack,
        )
    }

    fun feed(frame: AudioFrame): SpeechSegment? {
        val events = feedStreaming(frame)
        return events.filterIsInstance<SpeechEvent.Ended>().lastOrNull()?.segment
    }

    fun flush(sampleRateHz: Int = 16000): SpeechSegment? {
        val events = flushStreaming(sampleRateHz)
        return events.filterIsInstance<SpeechEvent.Ended>().lastOrNull()?.segment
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
            track = activeTrack,
        )
        inSpeech = false
        silenceStreak = 0
        activeBuffer.reset()
        preBuffer.clear()
        return segment
    }
}
