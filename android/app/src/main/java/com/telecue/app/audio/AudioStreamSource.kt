package com.telecue.app.audio

import android.annotation.SuppressLint
import android.content.Context
import android.media.AudioAttributes
import android.media.AudioDeviceInfo
import android.media.AudioFormat
import android.media.AudioManager
import android.media.AudioPlaybackCaptureConfiguration
import android.media.AudioRecord
import android.media.MediaRecorder
import android.media.projection.MediaProjection
import android.os.Build
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.channels.awaitClose
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.callbackFlow
import kotlinx.coroutines.flow.collectLatest
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import java.util.concurrent.atomic.AtomicLong

enum class AudioTrackKind(val wireId: Byte) {
    MIC(1),
    PLAYBACK(2),
}

data class AudioFrame(
    val pcm16: ByteArray,
    val timestampMs: Long,
    val sampleRateHz: Int = 16000,
    val track: AudioTrackKind = AudioTrackKind.MIC,
) {
    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is AudioFrame) return false
        return timestampMs == other.timestampMs &&
            sampleRateHz == other.sampleRateHz &&
            track == other.track &&
            pcm16.contentEquals(other.pcm16)
    }

    override fun hashCode(): Int {
        var result = pcm16.contentHashCode()
        result = 31 * result + timestampMs.hashCode()
        result = 31 * result + sampleRateHz
        result = 31 * result + track.hashCode()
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
 * Captures 16 kHz mono 16-bit PCM from the phone's built-in microphone AND optional earbuds
 * internal playback as TWO independent tagged tracks (MIC vs PLAYBACK) without destructive mixing.
 */
class BuiltInMicAudioStreamSource(
    private val context: Context? = null,
) : AudioStreamSource {
    override val sourceName: String = "android_dual_track_mic_and_playback"

    @Volatile
    private var activeRecord: AudioRecord? = null

    @Volatile
    private var activePlaybackRecord: AudioRecord? = null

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

        val playbackWatcherJob = launch(Dispatchers.IO) {
            InternalAudioProjectionBridge.projectionFlow.collectLatest { projection ->
                releasePlaybackRecord()
                if (projection != null && Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
                    val pbRecord = createPlaybackCaptureRecord(projection, config, bufferSize)
                    if (pbRecord != null) {
                        activePlaybackRecord = pbRecord
                        runCatching { pbRecord.startRecording() }
                        try {
                            val pbBuf = ByteArray(config.frameByteSize)
                            while (isActive && pbRecord.recordingState == AudioRecord.RECORDSTATE_RECORDING) {
                                val n = pbRecord.read(pbBuf, 0, pbBuf.size)
                                if (n > 0) {
                                    val chunk = pbBuf.copyOf(n)
                                    val pbResult = trySend(
                                        AudioFrame(
                                            pcm16 = chunk,
                                            timestampMs = System.currentTimeMillis(),
                                            sampleRateHz = config.sampleRateHz,
                                            track = AudioTrackKind.PLAYBACK,
                                        ),
                                    )
                                    if (pbResult.isFailure) {
                                        droppedFrames.incrementAndGet()
                                    }
                                }
                            }
                        } finally {
                            releasePlaybackRecord(pbRecord)
                        }
                    }
                }
            }
        }

        val readerJob = launch(Dispatchers.IO) {
            val readBuf = ByteArray(config.frameByteSize)
            while (isActive && record.recordingState == AudioRecord.RECORDSTATE_RECORDING) {
                val read = record.read(readBuf, 0, readBuf.size)
                if (read > 0) {
                    val micCopy = readBuf.copyOf(read)
                    val result = trySend(
                        AudioFrame(
                            pcm16 = micCopy,
                            timestampMs = System.currentTimeMillis(),
                            sampleRateHz = config.sampleRateHz,
                            track = AudioTrackKind.MIC,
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
            playbackWatcherJob.cancel()
            releaseRecord(record)
            releasePlaybackRecord()
        }
    }

    @SuppressLint("MissingPermission")
    private fun createPlaybackCaptureRecord(
        projection: MediaProjection,
        config: AudioCaptureConfig,
        bufferSize: Int,
    ): AudioRecord? {
        if (Build.VERSION.SDK_INT < Build.VERSION_CODES.Q) return null
        return runCatching {
            val captureConfig = AudioPlaybackCaptureConfiguration.Builder(projection)
                .addMatchingUsage(AudioAttributes.USAGE_MEDIA)
                .addMatchingUsage(AudioAttributes.USAGE_UNKNOWN)
                .addMatchingUsage(AudioAttributes.USAGE_GAME)
                .build()
            val format = AudioFormat.Builder()
                .setEncoding(AudioFormat.ENCODING_PCM_16BIT)
                .setSampleRate(config.sampleRateHz)
                .setChannelMask(AudioFormat.CHANNEL_IN_MONO)
                .build()
            val rec = AudioRecord.Builder()
                .setAudioFormat(format)
                .setBufferSizeInBytes(bufferSize)
                .setAudioPlaybackCaptureConfig(captureConfig)
                .build()
            if (rec.state == AudioRecord.STATE_INITIALIZED) {
                rec
            } else {
                rec.release()
                null
            }
        }.getOrNull()
    }

    override fun stop() {
        val record = activeRecord
        if (record != null) {
            releaseRecord(record)
        }
        releasePlaybackRecord()
    }

    @Synchronized
    private fun releasePlaybackRecord(target: AudioRecord? = activePlaybackRecord) {
        val rec = target ?: return
        if (activePlaybackRecord === rec) {
            activePlaybackRecord = null
        }
        runCatching {
            if (rec.recordingState == AudioRecord.RECORDSTATE_RECORDING) {
                rec.stop()
            }
            rec.release()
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
