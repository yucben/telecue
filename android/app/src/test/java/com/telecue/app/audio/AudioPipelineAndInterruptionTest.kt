package com.telecue.app.audio

import android.media.AudioManager
import com.telecue.app.domain.PauseReason
import com.telecue.app.domain.SessionLifecycleReducer
import com.telecue.app.domain.SessionStatus
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test

class AudioPipelineAndInterruptionTest {

    private fun pcmFrame(value: Short, timestampMs: Long, samples: Int = 512): AudioFrame {
        val bytes = ByteArray(samples * 2)
        for (i in 0 until samples) {
            bytes[i * 2] = (value.toInt() and 0xFF).toByte()
            bytes[i * 2 + 1] = ((value.toInt() shr 8) and 0xFF).toByte()
        }
        return AudioFrame(pcm16 = bytes, timestampMs = timestampMs, sampleRateHz = 16000)
    }

    @Test
    fun vadPreservesPreSpeechAndPostSpeechBuffersWithExactTimestamps() {
        val vad = VadSegmenter(
            detector = RmsEnergySpeechDetector(normalizationFloor = 1000f),
            config = VadConfig(
                speechThreshold = 0.5f,
                preSpeechFrames = 2,
                postSpeechFrames = 2,
                frameDurationMs = 32L,
            ),
        )

        // 3 quiet frames (only last 2 retained in pre-speech buffer: ts=32, 64)
        assertNull(vad.feed(pcmFrame(10, timestampMs = 0L)))
        assertNull(vad.feed(pcmFrame(10, timestampMs = 32L)))
        assertNull(vad.feed(pcmFrame(10, timestampMs = 64L)))

        // 2 speech frames (ts=96, 128)
        assertNull(vad.feed(pcmFrame(4000, timestampMs = 96L)))
        assertNull(vad.feed(pcmFrame(4000, timestampMs = 128L)))

        // 2 trailing quiet hangover frames (ts=160, 192 -> triggers emit)
        assertNull(vad.feed(pcmFrame(10, timestampMs = 160L)))
        val segment = vad.feed(pcmFrame(10, timestampMs = 192L))

        assertNotNull(segment)
        // Total frames included = 2 pre + 2 speech + 2 post = 6 frames * 1024 bytes
        assertEquals(6 * 1024, segment!!.pcm16.size)
        assertEquals(32L, segment.startMs)
        assertEquals(224L, segment.endMs)
    }

    @Test
    fun micSilencedAndVoipModePauseAsSystemInterruptedWithoutAutoResume() {
        val active = SessionLifecycleReducer.start("sess_call", nowMs = 1000L)
        val initial = InterruptionSnapshot(sessionState = active)

        // Android 10+ WeChat VoIP / call zeroes AudioRecord and triggers isClientSilenced()
        val silenced = AudioInterruptionStateMachine.reduce(
            initial,
            AudioInterruptionSignal.MicSilenced(true),
        )
        assertEquals(SessionStatus.PAUSED, silenced.sessionState.status)
        assertEquals(PauseReason.SYSTEM_INTERRUPTED, silenced.sessionState.pauseReason)
        assertFalse(silenced.canManuallyResume)

        // Hang up clears silencing: MUST stay PAUSED(SYSTEM_INTERRUPTED) until explicit manual resume!
        val cleared = AudioInterruptionStateMachine.reduce(
            silenced,
            AudioInterruptionSignal.MicSilenced(false),
        )
        assertEquals(SessionStatus.PAUSED, cleared.sessionState.status)
        assertEquals(PauseReason.SYSTEM_INTERRUPTED, cleared.sessionState.pauseReason)
        assertTrue(cleared.canManuallyResume)

        // Manual resume brings Session back to ACTIVE
        val resumed = SessionLifecycleReducer.resumeManual(cleared.sessionState)
        assertEquals(SessionStatus.ACTIVE, resumed.status)
        assertEquals(PauseReason.NONE, resumed.pauseReason)

        // AudioManager.MODE_IN_COMMUNICATION also triggers SYSTEM_INTERRUPTED
        val voip = AudioInterruptionStateMachine.reduce(
            InterruptionSnapshot(sessionState = resumed),
            AudioInterruptionSignal.AudioModeChanged(AudioManager.MODE_IN_COMMUNICATION),
        )
        assertEquals(SessionStatus.PAUSED, voip.sessionState.status)
        assertEquals(PauseReason.SYSTEM_INTERRUPTED, voip.sessionState.pauseReason)
    }

    @Test
    fun builtInMicDefaultPreservesA2dpWithoutForcingHfp() {
        val cfg = AudioCaptureConfig()
        assertTrue(cfg.preferBuiltInMicPreservingA2dp)
        assertEquals(16000, cfg.sampleRateHz)
        assertEquals(1024, cfg.frameByteSize)
    }
}
