package com.telecue.app.audio

import android.content.Context
import android.media.AudioManager
import android.media.AudioRecordingConfiguration
import android.os.Build
import android.telephony.TelephonyCallback
import android.telephony.TelephonyManager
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
        get() = sessionState.status == SessionStatus.PAUSED &&
            sessionState.pauseReason == PauseReason.SYSTEM_INTERRUPTED &&
            !isSystemPreempted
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
 * Android system bridge watching AudioRecordingConfiguration.isClientSilenced(),
 * AudioManager.getMode(), and TelephonyCallback (API 31+).
 */
class AndroidAudioInterruptionObserver(
    private val context: Context,
    private val onSignal: (AudioInterruptionSignal) -> Unit,
) {
    private val audioManager = context.getSystemService(Context.AUDIO_SERVICE) as AudioManager
    private val telephonyManager = context.getSystemService(Context.TELEPHONY_SERVICE) as? TelephonyManager

    private val recordingCallback = object : AudioManager.AudioRecordingCallback() {
        override fun onRecordingConfigChanged(configs: MutableList<AudioRecordingConfiguration>) {
            val silenced = configs.any { it.isClientSilenced }
            onSignal(AudioInterruptionSignal.MicSilenced(silenced))
            onSignal(AudioInterruptionSignal.AudioModeChanged(audioManager.mode))
        }
    }

    private var telephonyCallback: TelephonyCallback? = null

    fun start() {
        audioManager.registerAudioRecordingCallback(recordingCallback, null)
        onSignal(AudioInterruptionSignal.AudioModeChanged(audioManager.mode))

        val tm = telephonyManager
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S && tm != null) {
            val cb = object : TelephonyCallback(), TelephonyCallback.CallStateListener {
                override fun onCallStateChanged(state: Int) {
                    val active = state != TelephonyManager.CALL_STATE_IDLE
                    onSignal(AudioInterruptionSignal.TelephonyCallActive(active))
                }
            }
            runCatching {
                tm.registerTelephonyCallback(context.mainExecutor, cb)
                telephonyCallback = cb
            }
        }
    }

    fun stop() {
        runCatching { audioManager.unregisterAudioRecordingCallback(recordingCallback) }
        val tm = telephonyManager
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S && tm != null) {
            telephonyCallback?.let { cb ->
                runCatching { tm.unregisterTelephonyCallback(cb) }
            }
            telephonyCallback = null
        }
    }
}
