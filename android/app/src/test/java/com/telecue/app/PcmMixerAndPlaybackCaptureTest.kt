package com.telecue.app

import com.telecue.app.audio.mixPcm16Clamped
import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Test

class PcmMixerAndPlaybackCaptureTest {

    private fun pcmOf(vararg samples: Short): ByteArray {
        val out = ByteArray(samples.size * 2)
        samples.forEachIndexed { idx, s ->
            val v = s.toInt()
            out[idx * 2] = (v and 0xFF).toByte()
            out[idx * 2 + 1] = ((v ushr 8) and 0xFF).toByte()
        }
        return out
    }

    private fun readSample(bytes: ByteArray, index: Int): Short {
        val lo = bytes[index * 2].toInt() and 0xFF
        val hi = bytes[index * 2 + 1].toInt()
        return ((hi shl 8) or lo).toShort()
    }

    @Test
    fun mixPcm16Clamped_mixesAndSaturatesWithoutWrapAround() {
        val mic = pcmOf(1000, 30000, -30000, 0)
        val playback = pcmOf(500, 10000, -10000, 1234)
        val mixed = mixPcm16Clamped(mic, playback)
        assertEquals(8, mixed.size)
        assertEquals(1500.toShort(), readSample(mixed, 0))
        assertEquals(Short.MAX_VALUE, readSample(mixed, 1))
        assertEquals(Short.MIN_VALUE, readSample(mixed, 2))
        assertEquals(1234.toShort(), readSample(mixed, 3))
    }

    @Test
    fun mixPcm16Clamped_handlesEmptyOrUnequalBuffersCleanly() {
        val mic = pcmOf(200, -200)
        assertArrayEquals(mic, mixPcm16Clamped(mic, ByteArray(0)))
        val longerPlayback = pcmOf(100, 200, 300)
        val mixed = mixPcm16Clamped(mic, longerPlayback)
        assertEquals(6, mixed.size)
        assertEquals(300.toShort(), readSample(mixed, 0))
        assertEquals(0.toShort(), readSample(mixed, 1))
        assertEquals(300.toShort(), readSample(mixed, 2))
    }
}
