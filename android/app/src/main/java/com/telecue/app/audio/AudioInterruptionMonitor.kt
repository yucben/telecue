package com.telecue.app.audio

import android.Manifest
import android.content.Context
import android.content.pm.PackageManager
import android.media.AudioManager
import android.media.AudioRecordingConfiguration
import android.os.Build
import android.telephony.TelephonyCallback
import android.telephony.TelephonyManager
import androidx.core.content.ContextCompat
import com.telecue.app.domain.PauseReason
import com.telecue.app.domain.SessionLifecycleReducer
import com.telecue.app.domain.SessionState
import com.telecue.app.domain.SessionStatus

sealed interface AudioInterruptionSignal {
    data class MicSilenced(val silenced: Boolean) : AudioInterruptionSignal
    data class AudioModeChanged(val mode: Int) : AudioInterruptionSignal
    data class TelephonyCallActive(val active: Boolean) : AudioInterruptionSignal
}

data class InterruptionSnapshot(
    val sessionState: SessionState,
    val micSilenced: Boolean = false,
    val inCallAudioMode: Boolean = false,
    val telephonyActive: Boolean = false,
) {
    val isSystemPreempted: Boolean
        get() = micSilenced || inCallAudioMode || telephonyActive

    val canManuallyResume: Boolean
        get() = sessionState.status == SessionStatus.PAUSED && !isSystemPreempted
}

/**
 * Pure state machine implementing ADR-0001 call/WeChat VoIP preemption detection.
 * Transitions Active -> Paused(SYSTEM_INTERRUPTED) on silencing/VoIP/call and NEVER auto-resumes in V1.
 */
object AudioInterruptionStateMachine {
    fun reduce(snapshot: InterruptionSnapshot, signal: AudioInterruptionSignal): InterruptionSnapshot {
        val next = when (signal) {
            is AudioInterruptionSignal.MicSilenced -> snapshot.copy(micSilenced = signal.silenced)
            is AudioInterruptionSignal.AudioModeChanged -> snapshot.copy(
                inCallAudioMode = signal.mode == AudioManager.MODE_IN_CALL ||
                    signal.mode == AudioManager.MODE_IN_COMMUNICATION ||
                    signal.mode == AudioManager.MODE_RINGTONE,
            )
            is AudioInterruptionSignal.TelephonyCallActive -> snapshot.copy(telephonyActive = signal.active)
        }

        val updatedSession = if (next.isSystemPreempted && next.sessionState.status == SessionStatus.ACTIVE) {
            SessionLifecycleReducer.pauseSystemInterrupted(next.sessionState)
        } else {
            // Deliberately keep PAUSED(SYSTEM_INTERRUPTED) when preemption clears; V1 requires manual resume.
            next.sessionState
        }
        return next.copy(sessionState = updatedSession)
    }
}

/**
 * Android system bridge watching AudioRecordingConfiguration.isClientSilenced() (scoped to our
 * active audio session when known), AudioManager.getMode(), and TelephonyCallback (API 31+).
 */
class AndroidAudioInterruptionObserver(
    private val context: Context,
    private val ownAudioSessionIdProvider: () -> Int? = { null },
    private val onSignal: (AudioInterruptionSignal) -> Unit,
) {
    private val audioManager = context.getSystemService(Context.AUDIO_SERVICE) as AudioManager
    private val telephonyManager = context.getSystemService(Context.TELEPHONY_SERVICE) as? TelephonyManager

    var telephonyCallbackRegistered: Boolean = false
        private set

    private val recordingCallback = object : AudioManager.AudioRecordingCallback() {
        override fun onRecordingConfigChanged(configs: MutableList<AudioRecordingConfiguration>) {
            val ownId = ownAudioSessionIdProvider()
            val relevant = if (ownId != null) {
                configs.filter { it.clientAudioSessionId == ownId }
            } else {
                configs
            }
            val silenced = relevant.any { it.isClientSilenced }
            onSignal(AudioInterruptionSignal.MicSilenced(silenced))
            onSignal(AudioInterruptionSignal.AudioModeChanged(audioManager.mode))
        }
    }

    private var telephonyCallback: TelephonyCallback? = null
    private var modeChangedListener: AudioManager.OnModeChangedListener? = null
    private var recordingRegistered: Boolean = false
    var modeListenerRegistered: Boolean = false
        private set

    fun start() {
        if (!recordingRegistered) {
            audioManager.registerAudioRecordingCallback(recordingCallback, null)
            recordingRegistered = true
        }
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S && !modeListenerRegistered) {
            val listener = AudioManager.OnModeChangedListener { mode ->
                onSignal(AudioInterruptionSignal.AudioModeChanged(mode))
            }
            modeListenerRegistered = runCatching {
                audioManager.addOnModeChangedListener(context.mainExecutor, listener)
                modeChangedListener = listener
                true
            }.getOrDefault(false)
        }
        onSignal(AudioInterruptionSignal.AudioModeChanged(audioManager.mode))
        refreshTelephonyRegistration()
    }

    /**
     * Explicitly samples AudioManager.mode so VoIP call teardown is detected even on pre-API-31 devices
     * or OEM ROMs where AudioRecordingCallback does not fire after Telecue releases its own AudioRecord (R1-P1-4 / R2-P2-03).
     * Callers (SessionRuntime) dispatch the returned mode to avoid duplicate state processing.
     */
    fun pollCurrentAudioMode(): Int = audioManager.mode

    /**
     * Re-attempts TelephonyCallback registration after runtime READ_PHONE_STATE approval.
     */
    fun refreshTelephonyRegistration() {
        if (telephonyCallbackRegistered) return
        val tm = telephonyManager
        val hasPhonePerm = ContextCompat.checkSelfPermission(
            context,
            Manifest.permission.READ_PHONE_STATE,
        ) == PackageManager.PERMISSION_GRANTED
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S && tm != null && hasPhonePerm) {
            val cb = object : TelephonyCallback(), TelephonyCallback.CallStateListener {
                override fun onCallStateChanged(state: Int) {
                    val active = state != TelephonyManager.CALL_STATE_IDLE
                    onSignal(AudioInterruptionSignal.TelephonyCallActive(active))
                    onSignal(AudioInterruptionSignal.AudioModeChanged(audioManager.mode))
                }
            }
            telephonyCallbackRegistered = runCatching {
                tm.registerTelephonyCallback(context.mainExecutor, cb)
                telephonyCallback = cb
                true
            }.getOrDefault(false)
        }
    }

    fun stop() {
        if (recordingRegistered) {
            runCatching { audioManager.unregisterAudioRecordingCallback(recordingCallback) }
            recordingRegistered = false
        }
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S && modeListenerRegistered) {
            modeChangedListener?.let { listener ->
                runCatching { audioManager.removeOnModeChangedListener(listener) }
            }
            modeChangedListener = null
            modeListenerRegistered = false
        }
        val tm = telephonyManager
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S && tm != null) {
            telephonyCallback?.let { cb ->
                runCatching { tm.unregisterTelephonyCallback(cb) }
            }
            telephonyCallback = null
        }
        telephonyCallbackRegistered = false
    }
}
