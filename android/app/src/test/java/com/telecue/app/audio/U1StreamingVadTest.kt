package com.telecue.app.audio

import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Test

class U1StreamingVadTest {

    private fun frame(loud: Boolean, ts: Long): AudioFrame {
        val bytes = ByteArray(1024)
        if (loud) {
            for (i in 0 until 512) {
                bytes[i * 2] = 0x00
                bytes[i * 2 + 1] = 0x40
            }
        }
        return AudioFrame(pcm16 = bytes, timestampMs = ts, sampleRateHz = 16000)
    }

    @Test
    fun `streaming VAD emits pre-buffered onset and incremental 64ms audio chunks before speech ends`() {
        val vad = VadSegmenter(
            config = VadConfig(
                speechThreshold = 0.5f,
                preSpeechFrames = 2,
                postSpeechFrames = 3,
                frameDurationMs = 32L,
                streamEmitChunkFrames = 2,
            ),
        )

        // 2 silent pre-buffer frames
        assertTrue(vad.feedStreaming(frame(false, 0L)).isEmpty())
        assertTrue(vad.feedStreaming(frame(false, 32L)).isEmpty())

        // Onset frame -> emits Started + Audio (pre-buffer 2 frames + onset frame = 3 frames)
        val onsetEvents = vad.feedStreaming(frame(true, 64L))
        assertEquals(2, onsetEvents.size)
        assertTrue(onsetEvents[0] is SpeechEvent.Started)
        val firstAudio = onsetEvents[1] as SpeechEvent.Audio
        assertEquals(3 * 1024, firstAudio.pcm16.size)
        assertEquals(0L, firstAudio.firstSample)

        // 1st speech continuation frame -> buffered until chunk size = 2
        assertTrue(vad.feedStreaming(frame(true, 96L)).isEmpty())

        // 2nd speech continuation frame -> emits incremental 64ms Audio chunk BEFORE speech ends!
        val midEvents = vad.feedStreaming(frame(true, 128L))
        assertEquals(1, midEvents.size)
        val midAudio = midEvents[0] as SpeechEvent.Audio
        assertEquals(2 * 1024, midAudio.pcm16.size)
        assertEquals((3 * 512).toLong(), midAudio.firstSample)

        // 3 trailing silence frames close the span and emit Ended(segment)
        vad.feedStreaming(frame(false, 160L))
        vad.feedStreaming(frame(false, 192L))
        val endEvents = vad.feedStreaming(frame(false, 224L))
        val ended = endEvents.filterIsInstance<SpeechEvent.Ended>().single()
        assertEquals(8 * 1024, ended.segment.pcm16.size)
    }
}
