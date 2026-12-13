package com.telecue.app.audio

import android.media.projection.MediaProjection
import android.os.Handler
import android.os.Looper
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow

/**
 * Pure PCM16 little-endian mono mixer with saturation clamping.
 * Mixes built-in microphone PCM with internal Android AudioPlaybackCapture PCM so earbuds users
 * can transcribe both ambient speech and in-phone media (Douyin/podcasts/meetings).
 */
fun mixPcm16Clamped(mic: ByteArray, playback: ByteArray): ByteArray {
    if (playback.isEmpty()) return mic
    if (mic.isEmpty()) return playback
    val outSize = maxOf(mic.size, playback.size) and 0x7FFFFFFE
    val out = ByteArray(outSize)
    var i = 0
    while (i + 1 < outSize) {
        val mSample = if (i + 1 < mic.size) {
            ((mic[i + 1].toInt() shl 8) or (mic[i].toInt() and 0xFF))
        } else {
            0
        }
        val pSample = if (i + 1 < playback.size) {
            ((playback[i + 1].toInt() shl 8) or (playback[i].toInt() and 0xFF))
        } else {
            0
        }
        val summed = (mSample + pSample).coerceIn(Short.MIN_VALUE.toInt(), Short.MAX_VALUE.toInt())
        out[i] = (summed and 0xFF).toByte()
        out[i + 1] = ((summed ushr 8) and 0xFF).toByte()
        i += 2
    }
    return out
}

/**
 * Process-scoped holder bridging TelecueListeningService's Android 14+ foreground MediaProjection
 * to BuiltInMicAudioStreamSource for hot-attach/detach internal audio playback capture.
 */
object InternalAudioProjectionBridge {
    private val _projectionFlow = MutableStateFlow<MediaProjection?>(null)
    val projectionFlow: StateFlow<MediaProjection?> = _projectionFlow.asStateFlow()

    private val _isActiveFlow = MutableStateFlow(false)
    val isActiveFlow: StateFlow<Boolean> = _isActiveFlow.asStateFlow()

    val isActive: Boolean
        get() = _projectionFlow.value != null

    private var activeCallback: MediaProjection.Callback? = null

    @Synchronized
    fun attachProjection(projection: MediaProjection) {
        detachLocked(stopProjection = true)
        val callback = object : MediaProjection.Callback() {
            override fun onStop() {
                onSystemProjectionStopped(projection)
            }
        }
        // Android 14+ strictly requires registering a callback BEFORE starting AudioPlaybackCapture.
        projection.registerCallback(callback, Handler(Looper.getMainLooper()))
        activeCallback = callback
        _projectionFlow.value = projection
        _isActiveFlow.value = true
    }

    @Synchronized
    fun stopAndClear() {
        detachLocked(stopProjection = true)
    }

    @Synchronized
    private fun onSystemProjectionStopped(stopped: MediaProjection) {
        if (_projectionFlow.value === stopped) {
            detachLocked(stopProjection = false)
        }
    }

    private fun detachLocked(stopProjection: Boolean) {
        val prev = _projectionFlow.value
        val cb = activeCallback
        _projectionFlow.value = null
        _isActiveFlow.value = false
        activeCallback = null
        if (prev != null) {
            if (cb != null) {
                runCatching { prev.unregisterCallback(cb) }
            }
            if (stopProjection) {
                runCatching { prev.stop() }
            }
        }
    }
}
