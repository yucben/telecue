package com.telecue.app.audio

import android.annotation.SuppressLint
import android.content.Context
import android.media.AudioDeviceInfo
import android.media.AudioFormat
import android.media.AudioManager
import android.media.AudioRecord
import android.media.MediaRecorder
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.channels.awaitClose
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.buffer
import kotlinx.coroutines.flow.callbackFlow
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import java.util.concurrent.atomic.AtomicLong

data class AudioFrame(
    val pcm16: ByteArray,
    val timestampMs: Long,
    val sampleRateHz: Int = 16000,
) {
    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is AudioFrame) return false
        return timestampMs == other.timestampMs &&
            sampleRateHz == other.sampleRateHz &&
            pcm16.contentEquals(other.pcm16)
    }

    override fun hashCode(): Int {
        var result = pcm16.contentHashCode()
        result = 31 * result + timestampMs.hashCode()
        result = 31 * result + sampleRateHz
        return result
    }
}

data class AudioCaptureConfig(
    val sampleRateHz: Int = 16000,
    val frameDurationMs: Int = 32,
    val preferBuiltInMicPreservingA2dp: Boolean = true,
) {
    val frameByteSize: Int
        get() = ((sampleRateHz * 2) * frameDurationMs) / 1000
}

/**
 * Thin audio input port (ADR-0001).
 * Defaults to phone's built-in microphone while allowing future BLE pendants or test fakes.
 */
interface AudioStreamSource {
    val sourceName: String
    val activeAudioSessionId: Int?
        get() = null
    val droppedFrameCount: Long
        get() = 0L

    fun capture(config: AudioCaptureConfig = AudioCaptureConfig()): Flow<AudioFrame>
    fun stop()
}

/**
 * Captures 16 kHz mono 16-bit PCM from the phone's built-in microphone.
 * Explicitly selects built-in mic when available and avoids Bluetooth SCO/HFP so A2DP remains stereo.
 */
class BuiltInMicAudioStreamSource(
    private val context: Context? = null,
) : AudioStreamSource {
    override val sourceName: String = "android_built_in_mic_a2dp_safe"

    @Volatile
    private var activeRecord: AudioRecord? = null

    private val droppedFrames = AtomicLong(0L)

    override val activeAudioSessionId: Int?
        get() = activeRecord?.audioSessionId

    override val droppedFrameCount: Long
        get() = droppedFrames.get()

    @SuppressLint("MissingPermission")
    override fun capture(config: AudioCaptureConfig): Flow<AudioFrame> = callbackFlow {
        val minBuf = AudioRecord.getMinBufferSize(
            config.sampleRateHz,
            AudioFormat.CHANNEL_IN_MONO,
            AudioFormat.ENCODING_PCM_16BIT,
        )
        val bufferSize = maxOf(minBuf * 2, config.frameByteSize * 4)
        val record = AudioRecord(
            MediaRecorder.AudioSource.VOICE_RECOGNITION,
            config.sampleRateHz,
            AudioFormat.CHANNEL_IN_MONO,
            AudioFormat.ENCODING_PCM_16BIT,
            bufferSize,
        )
        if (config.preferBuiltInMicPreservingA2dp && context != null) {
            val audioManager = context.getSystemService(Context.AUDIO_SERVICE) as? AudioManager
            val builtInMic = audioManager
                ?.getDevices(AudioManager.GET_DEVICES_INPUTS)
                ?.firstOrNull { it.type == AudioDeviceInfo.TYPE_BUILTIN_MIC }
            if (builtInMic != null) {
                record.setPreferredDevice(builtInMic)
            }
        }
        activeRecord = record
        record.startRecording()

        val readerJob = launch(Dispatchers.IO) {
            val readBuf = ByteArray(config.frameByteSize)
            while (isActive && record.recordingState == AudioRecord.RECORDSTATE_RECORDING) {
                val read = record.read(readBuf, 0, readBuf.size)
                if (read > 0) {
                    val copy = readBuf.copyOf(read)
                    val result = trySend(
                        AudioFrame(
                            pcm16 = copy,
                            timestampMs = System.currentTimeMillis(),
                            sampleRateHz = config.sampleRateHz,
                        ),
                    )
                    if (result.isFailure) {
                        droppedFrames.incrementAndGet()
                    }
                }
            }
        }

        awaitClose {
            readerJob.cancel()
            releaseRecord(record)
        }
    }

    override fun stop() {
        val record = activeRecord
        if (record != null) {
            releaseRecord(record)
        }
    }

    @Synchronized
    private fun releaseRecord(record: AudioRecord) {
        if (activeRecord === record) {
            activeRecord = null
        }
        runCatching {
            if (record.recordingState == AudioRecord.RECORDSTATE_RECORDING) {
                record.stop()
            }
            record.release()
        }
    }
}
