package com.telecue.app.session

import com.telecue.app.MicOwner
import com.telecue.app.audio.AudioInterruptionSignal
import com.telecue.app.audio.ListeningServiceController
import com.telecue.app.domain.PauseReason
import com.telecue.app.domain.SessionStatus
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock

/**
 * Unified SessionRuntime (U2): single source of truth coordinating microphone exclusivity,
 * SessionController lifecycle, system preemption, crash recovery, and foreground-service sync.
 */
class SessionRuntime(
    val sessionController: SessionController,
    private val serviceController: ListeningServiceController,
    private val runtimeScope: CoroutineScope,
    private val stopEnrollmentLocked: suspend () -> Unit = {},
    private val onBeforeCaptureStart: () -> Unit = {},
) {
    private val micMutex = Mutex()

    @Volatile
    var micOwner: MicOwner = MicOwner.NONE
        private set

    val uiState: StateFlow<LiveSessionUiState>
        get() = sessionController.uiState

    suspend fun recoverAfterProcessRestart(): String? = micMutex.withLock {
        val recoveredId = sessionController.recoverOrphanedActiveSessions()
        if (recoveredId != null) {
            micOwner = MicOwner.NONE
            serviceController.stopListeningForeground()
        }
        recoveredId
    }

    suspend fun startSession(sessionId: String? = null): Boolean = micMutex.withLock {
        stopEnrollmentLocked()
        micOwner = MicOwner.SESSION
        onBeforeCaptureStart()
        if (sessionId != null) {
            sessionController.startSession(runtimeScope, sessionId)
        } else {
            sessionController.startSession(runtimeScope)
        }
        val active = sessionController.uiState.value.session.status == SessionStatus.ACTIVE
        if (active) {
            serviceController.startListeningForeground()
        } else {
            micOwner = MicOwner.NONE
            serviceController.stopListeningForeground()
        }
        active
    }

    suspend fun resumeSession(): Boolean = micMutex.withLock {
        stopEnrollmentLocked()
        onBeforeCaptureStart()
        val resumed = sessionController.resumeManual(runtimeScope)
        if (resumed) {
            micOwner = MicOwner.SESSION
            serviceController.startListeningForeground()
        } else {
            micOwner = MicOwner.NONE
        }
        resumed
    }

    suspend fun pauseSession() = micMutex.withLock {
        sessionController.pauseManual()
        if (micOwner == MicOwner.SESSION) {
            micOwner = MicOwner.NONE
        }
        serviceController.stopListeningForeground()
    }

    suspend fun endSession() = micMutex.withLock {
        sessionController.endSession()
        if (micOwner == MicOwner.SESSION) {
            micOwner = MicOwner.NONE
        }
        serviceController.stopListeningForeground()
    }

    suspend fun handleInterruptionSignal(signal: AudioInterruptionSignal) = micMutex.withLock {
        sessionController.onInterruptionSignal(signal)
        val snap = sessionController.uiState.value.session
        if (snap.status == SessionStatus.PAUSED && snap.pauseReason == PauseReason.SYSTEM_INTERRUPTED) {
            if (micOwner == MicOwner.SESSION) {
                micOwner = MicOwner.NONE
            }
            serviceController.updateStatus("通话/语音抢占已暂停 · 结束后请返回手动恢复")
        }
    }

    suspend fun <T> withMicLock(block: suspend () -> T): T = micMutex.withLock { block() }

    fun setMicOwnerInternal(owner: MicOwner) {
        micOwner = owner
    }
}
