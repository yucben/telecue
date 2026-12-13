package com.telecue.app.session

import com.telecue.app.MicOwner
import com.telecue.app.audio.AudioInterruptionSignal
import com.telecue.app.audio.ListeningServiceController
import com.telecue.app.domain.PauseReason
import com.telecue.app.domain.SessionStatus
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock

/**
 * Unified SessionRuntime (U2 / V2 Slice 3): single source of truth coordinating microphone exclusivity,
 * SessionController lifecycle, system preemption + 2-second post-call auto-resume, crash recovery,
 * and foreground-service notification sync.
 */
class SessionRuntime(
    val sessionController: SessionController,
    private val serviceController: ListeningServiceController,
    private val runtimeScope: CoroutineScope,
    private val stopEnrollmentLocked: suspend () -> Unit = {},
    private val onBeforeCaptureStart: () -> Unit = {},
    private val autoResumeOnPreemptionClear: Boolean = true,
    private val autoResumeDelayMs: Long = 2_000L,
    private val pollAudioModeOnPaused: (() -> Int?)? = null,
    private val modePollIntervalMs: Long = 1_000L,
) {
    private val micMutex = Mutex()
    private var autoResumeJob: Job? = null
    private var modePollJob: Job? = null
    private var interruptedFromLiveActive: Boolean = false

    @Volatile
    var micOwner: MicOwner = MicOwner.NONE
        private set

    val isAutoResumePending: Boolean
        get() = autoResumeJob?.isActive == true

    val uiState: StateFlow<LiveSessionUiState>
        get() = sessionController.uiState

    private fun cancelAutoResumeLocked() {
        autoResumeJob?.cancel()
        autoResumeJob = null
    }

    private fun cancelModePollLocked() {
        modePollJob?.cancel()
        modePollJob = null
    }

    private fun syncAutoResumeEligibilityLocked() {
        sessionController.setAutoResumeEligible(interruptedFromLiveActive && autoResumeOnPreemptionClear)
    }

    private fun ensureModePollLocked() {
        val poller = pollAudioModeOnPaused ?: return
        if (modePollJob?.isActive == true) return
        modePollJob = runtimeScope.launch {
            while (true) {
                delay(modePollIntervalMs.coerceAtLeast(100L))
                val ui = sessionController.uiState.value
                // R2-P2-03: Keep polling unresolved preemption even after manual pause on pre-Android-S devices
                // so inCallAudioMode clears cleanly and re-enables manual resume!
                if (ui.session.status != SessionStatus.PAUSED || ui.canManuallyResume) {
                    break
                }
                val sampledMode = runCatching { poller() }.getOrNull()
                if (sampledMode != null) {
                    handleInterruptionSignal(AudioInterruptionSignal.AudioModeChanged(sampledMode))
                }
            }
        }
    }

    suspend fun recoverAfterProcessRestart(): String? = micMutex.withLock {
        cancelAutoResumeLocked()
        cancelModePollLocked()
        interruptedFromLiveActive = false
        syncAutoResumeEligibilityLocked()
        val recoveredId = sessionController.recoverOrphanedActiveSessions()
        if (recoveredId != null) {
            micOwner = MicOwner.NONE
            serviceController.stopListeningForeground()
        }
        recoveredId
    }

    suspend fun startSession(sessionId: String? = null): Boolean = micMutex.withLock {
        cancelAutoResumeLocked()
        cancelModePollLocked()
        interruptedFromLiveActive = false
        syncAutoResumeEligibilityLocked()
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
        cancelAutoResumeLocked()
        cancelModePollLocked()
        stopEnrollmentLocked()
        onBeforeCaptureStart()
        val resumed = sessionController.resumeManual(runtimeScope)
        if (resumed) {
            interruptedFromLiveActive = false
            syncAutoResumeEligibilityLocked()
            micOwner = MicOwner.SESSION
            serviceController.startListeningForeground()
        } else {
            micOwner = MicOwner.NONE
        }
        resumed
    }

    suspend fun pauseSession() = micMutex.withLock {
        cancelAutoResumeLocked()
        interruptedFromLiveActive = false
        syncAutoResumeEligibilityLocked()
        sessionController.pauseManual()
        if (sessionController.uiState.value.canManuallyResume) {
            cancelModePollLocked()
        } else {
            ensureModePollLocked()
        }
        if (micOwner == MicOwner.SESSION) {
            micOwner = MicOwner.NONE
        }
        serviceController.stopListeningForeground()
    }

    suspend fun endSession() = micMutex.withLock {
        cancelAutoResumeLocked()
        cancelModePollLocked()
        interruptedFromLiveActive = false
        syncAutoResumeEligibilityLocked()
        sessionController.endSession()
        if (micOwner == MicOwner.SESSION) {
            micOwner = MicOwner.NONE
        }
        serviceController.stopListeningForeground()
    }

    suspend fun handleInterruptionSignal(signal: AudioInterruptionSignal) = micMutex.withLock {
        val wasLiveActive = sessionController.uiState.value.session.status == SessionStatus.ACTIVE
        sessionController.onInterruptionSignal(signal)
        val ui = sessionController.uiState.value
        val snap = ui.session
        if (wasLiveActive &&
            snap.status == SessionStatus.PAUSED &&
            snap.pauseReason == PauseReason.SYSTEM_INTERRUPTED
        ) {
            interruptedFromLiveActive = true
        }
        syncAutoResumeEligibilityLocked()
        if (snap.status == SessionStatus.PAUSED && snap.pauseReason == PauseReason.SYSTEM_INTERRUPTED) {
            if (micOwner == MicOwner.SESSION) {
                micOwner = MicOwner.NONE
            }
            if (!ui.canManuallyResume) {
                // Preemption is active (or re-preempted during 2s countdown): cancel any pending auto-resume.
                cancelAutoResumeLocked()
                ensureModePollLocked()
                if (interruptedFromLiveActive) {
                    serviceController.syncNotificationState(
                        statusText = "通话/语音占用已暂停 · 结束后 2 秒自动恢复监听",
                        ambientMuted = !ui.ambientAutoEnabled,
                    )
                }
            } else if (interruptedFromLiveActive) {
                cancelModePollLocked()
                // Preemption cleared on a live foreground session: schedule 2-second quiet auto-resume.
                if (autoResumeOnPreemptionClear) {
                    if (autoResumeJob?.isActive != true) {
                        serviceController.syncNotificationState(
                            statusText = "通话已结束 · 2 秒后自动恢复监听（可点暂停取消）",
                            ambientMuted = !ui.ambientAutoEnabled,
                        )
                        val expectedSid = snap.sessionId
                        autoResumeJob = runtimeScope.launch {
                            delay(autoResumeDelayMs.coerceAtLeast(0L))
                            micMutex.withLock {
                                autoResumeJob = null
                                // Re-sample OS AudioManager.mode immediately before opening microphone (R1-P1-4).
                                val liveMode = runCatching { pollAudioModeOnPaused?.invoke() }.getOrNull()
                                if (liveMode != null) {
                                    sessionController.onInterruptionSignal(AudioInterruptionSignal.AudioModeChanged(liveMode))
                                }
                                val curUi = sessionController.uiState.value
                                val curSnap = curUi.session
                                if (!interruptedFromLiveActive ||
                                    curSnap.sessionId != expectedSid ||
                                    curSnap.status != SessionStatus.PAUSED ||
                                    curSnap.pauseReason != PauseReason.SYSTEM_INTERRUPTED ||
                                    !curUi.canManuallyResume ||
                                    micOwner == MicOwner.ENROLLMENT
                                ) {
                                    if (!curUi.canManuallyResume &&
                                        curSnap.status == SessionStatus.PAUSED &&
                                        curSnap.pauseReason == PauseReason.SYSTEM_INTERRUPTED
                                    ) {
                                        ensureModePollLocked()
                                    }
                                    return@withLock
                                }
                                val resumed = sessionController.resumeManual(runtimeScope)
                                if (resumed) {
                                    interruptedFromLiveActive = false
                                    syncAutoResumeEligibilityLocked()
                                    micOwner = MicOwner.SESSION
                                    val muted = !sessionController.uiState.value.ambientAutoEnabled
                                    val resumedText = if (muted) {
                                        "通话结束已自动恢复监听 · 常驻思考已静音"
                                    } else {
                                        "通话结束已自动恢复监听 · 常驻思考开启中"
                                    }
                                    // Update already-running foreground service notification without calling
                                    // startForegroundService() from background (Android 14+ FGS restriction).
                                    serviceController.syncNotificationState(
                                        statusText = resumedText,
                                        ambientMuted = muted,
                                    )
                                }
                            }
                        }
                    }
                } else {
                    serviceController.syncNotificationState(
                        statusText = "通话/语音抢占已暂停 · 结束后请返回手动恢复",
                        ambientMuted = !ui.ambientAutoEnabled,
                    )
                }
            } else {
                cancelModePollLocked()
            }
        } else {
            cancelAutoResumeLocked()
            cancelModePollLocked()
            if (snap.status != SessionStatus.PAUSED) {
                interruptedFromLiveActive = false
                syncAutoResumeEligibilityLocked()
            }
        }
    }

    suspend fun <T> withMicLock(block: suspend () -> T): T = micMutex.withLock { block() }

    fun setMicOwnerInternal(owner: MicOwner) {
        micOwner = owner
    }
}
