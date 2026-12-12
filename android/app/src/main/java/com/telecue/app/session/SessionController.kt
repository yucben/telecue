package com.telecue.app.session

import com.telecue.app.audio.AudioCaptureConfig
import com.telecue.app.audio.AudioInterruptionSignal
import com.telecue.app.audio.AudioInterruptionStateMachine
import com.telecue.app.audio.AudioStreamSource
import com.telecue.app.audio.InterruptionSnapshot
import com.telecue.app.audio.SpeechSegment
import com.telecue.app.audio.VadSegmenter
import com.telecue.app.cue.ArbiterDecision
import com.telecue.app.cue.CueArbiter
import com.telecue.app.cue.CueSlotState
import com.telecue.app.data.SellerProfileRepository
import com.telecue.app.data.db.CueDao
import com.telecue.app.data.db.CueEntity
import com.telecue.app.data.db.SessionDao
import com.telecue.app.data.db.SessionEntity
import com.telecue.app.data.db.UtteranceDao
import com.telecue.app.data.db.UtteranceEntity
import com.telecue.app.domain.CueFeedback
import com.telecue.app.domain.PauseReason
import com.telecue.app.domain.SellerProfile
import com.telecue.app.domain.SessionLifecycleReducer
import com.telecue.app.domain.SessionState
import com.telecue.app.domain.SessionStatus
import com.telecue.app.network.BoundedPcmRingBuffer
import com.telecue.app.network.ExponentialBackoffPolicy
import com.telecue.app.network.GatewayClient
import com.telecue.app.network.GatewayEvent
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeoutOrNull
import java.util.UUID

data class TelemetryScratch(
    var utteranceEndMs: Long? = null,
    var asrFinalMs: Long? = null,
    var llmFirstTokenMs: Long? = null,
    var uiRenderedMs: Long? = null,
)

data class LiveSessionUiState(
    val session: SessionState = SessionState(),
    val cueSlot: CueSlotState = CueSlotState.Idle,
    val connected: Boolean = false,
    val reconnecting: Boolean = false,
    val bufferedAudioBytes: Int = 0,
    val lastUtteranceId: String? = null,
    val canManuallyResume: Boolean = true,
    val lastError: String? = null,
)

/**
 * High-level Android testing seam coordinating audio capture, VAD, Gateway WebSocket streaming,
 * CueArbiter rendering decisions, weak-network buffering/reconnect, and Room persistence.
 */
class SessionController(
    private val audioSource: AudioStreamSource,
    private val gatewayClient: GatewayClient,
    private val sessionDao: SessionDao,
    private val utteranceDao: UtteranceDao,
    private val cueDao: CueDao,
    private val sellerProfileRepository: SellerProfileRepository,
    private val vadSegmenter: VadSegmenter = VadSegmenter(),
    val cueArbiter: CueArbiter = CueArbiter(),
    val pcmBuffer: BoundedPcmRingBuffer = BoundedPcmRingBuffer(),
    private val backoffPolicy: ExponentialBackoffPolicy = ExponentialBackoffPolicy(),
    private val clockMs: () -> Long = { System.currentTimeMillis() },
    private val endSessionFlushTimeoutMs: Long = 1_500L,
    private val tickIntervalMs: Long = 250L,
    private val onSessionReset: (() -> Unit)? = null,
    private val onSpeechSegmentCaptured: (suspend (String, SpeechSegment) -> Unit)? = null,
    private val onUtterancePersisted: (suspend (UtteranceEntity) -> Unit)? = null,
) {
    private val _uiState = MutableStateFlow(LiveSessionUiState())
    val uiState: StateFlow<LiveSessionUiState> = _uiState.asStateFlow()

    private var interruptionSnapshot = InterruptionSnapshot(SessionState())
    private var activeSellerProfile: SellerProfile = SellerProfile()
    private val telemetryByTrace = mutableMapOf<String, TelemetryScratch>()
    private var lastAsrFinalTsMs: Long? = null
    private var lastUtteranceEndMs: Long? = null
    private var needsReconnectOnResume: Boolean = false
    private var sessionEndedSignal: CompletableDeferred<Unit>? = null

    private var eventsJob: Job? = null
    private var audioJob: Job? = null
    private var reconnectJob: Job? = null
    private var tickJob: Job? = null

    suspend fun startSession(
        scope: CoroutineScope,
        sessionId: String = "sess_${UUID.randomUUID().toString().take(8)}",
    ) {
        // Explicitly clear all session-scoped transient state before starting a new Session (P0-2).
        resetTransientSessionState()

        val nowMs = clockMs()
        val active = SessionLifecycleReducer.start(sessionId, nowMs)
        interruptionSnapshot = InterruptionSnapshot(active)
        cueArbiter.advanceContextVersion(active.contextVersion)

        sessionDao.upsert(
            SessionEntity(
                sessionId = sessionId,
                title = "Seller Session $sessionId",
                status = active.status.name,
                pauseReason = active.pauseReason.name,
                startedAtMs = nowMs,
                contextVersion = active.contextVersion,
            ),
        )
        _uiState.value = LiveSessionUiState(
            session = active,
            cueSlot = cueArbiter.slotState,
            connected = false,
            reconnecting = false,
            bufferedAudioBytes = 0,
            lastUtteranceId = null,
            canManuallyResume = true,
            lastError = null,
        )

        val profile = sellerProfileRepository.loadOrDefault()
        activeSellerProfile = profile
        eventsJob = scope.launch(start = CoroutineStart.UNDISPATCHED) {
            gatewayClient.events.collect { event ->
                handleGatewayEvent(scope, event)
            }
        }
        startArbiterTickLoop(scope)
        gatewayClient.connect(sessionId, profile, active.contextVersion)
        startAudioPump(scope, sessionId)
    }

    suspend fun triggerManualRescue(traceId: String = "tr_${UUID.randomUUID().toString().take(8)}") {
        val current = _uiState.value.session
        if (current.status != SessionStatus.ACTIVE) return
        val nowMs = clockMs()
        val scratch = telemetryByTrace.getOrPut(traceId) { TelemetryScratch() }
        if (scratch.utteranceEndMs == null) scratch.utteranceEndMs = lastUtteranceEndMs
        if (scratch.asrFinalMs == null) scratch.asrFinalMs = lastAsrFinalTsMs
        cueArbiter.startLoading(traceId, current.contextVersion, nowMs)
        _uiState.value = _uiState.value.copy(cueSlot = cueArbiter.slotState)
        gatewayClient.triggerManualCue(
            traceId = traceId,
            triggerUtteranceId = _uiState.value.lastUtteranceId,
            contextVersion = current.contextVersion,
        )
    }

    suspend fun advanceTopicContext() {
        val current = _uiState.value.session
        if (current.status != SessionStatus.ACTIVE) return
        val nextVer = current.contextVersion + 1
        val updated = current.copy(contextVersion = nextVer)
        interruptionSnapshot = interruptionSnapshot.copy(sessionState = updated)
        cueArbiter.advanceContextVersion(nextVer)
        _uiState.value = _uiState.value.copy(session = updated, cueSlot = cueArbiter.slotState)
        gatewayClient.updateContextVersion(nextVer)
        current.sessionId?.let { id ->
            sessionDao.getById(id)?.let { entity ->
                sessionDao.upsert(entity.copy(contextVersion = nextVer))
            }
        }
    }

    suspend fun pauseManual() {
        val updated = SessionLifecycleReducer.pauseManual(_uiState.value.session)
        interruptionSnapshot = interruptionSnapshot.copy(sessionState = updated)
        audioJob?.cancel()
        audioSource.stop()
        vadSegmenter.reset()
        persistSessionState(updated)
    }

    suspend fun onInterruptionSignal(signal: AudioInterruptionSignal) {
        val nextSnap = AudioInterruptionStateMachine.reduce(interruptionSnapshot, signal)
        interruptionSnapshot = nextSnap
        if (nextSnap.sessionState.status == SessionStatus.PAUSED &&
            nextSnap.sessionState.pauseReason == PauseReason.SYSTEM_INTERRUPTED
        ) {
            audioJob?.cancel()
            audioSource.stop()
            vadSegmenter.reset()
        }
        persistSessionState(nextSnap.sessionState)
    }

    suspend fun resumeManual(scope: CoroutineScope): Boolean {
        // Respect ADR-0001 / P1-3: refuse resuming while system preemption is still active.
        if (!interruptionSnapshot.canManuallyResume) {
            _uiState.value = _uiState.value.copy(canManuallyResume = false)
            return false
        }
        val updated = SessionLifecycleReducer.resumeManual(_uiState.value.session)
        interruptionSnapshot = interruptionSnapshot.copy(sessionState = updated)
        persistSessionState(updated)
        val sid = updated.sessionId ?: return false
        if (updated.status == SessionStatus.ACTIVE) {
            if (needsReconnectOnResume || !_uiState.value.connected) {
                needsReconnectOnResume = false
                gatewayClient.connect(sid, activeSellerProfile, updated.contextVersion)
            }
            startAudioPump(scope, sid)
            return true
        }
        return false
    }

    suspend fun endSession() {
        reconnectJob?.cancel()
        reconnectJob = null
        audioJob?.cancel()
        audioJob = null
        audioSource.stop()

        val sid = _uiState.value.session.sessionId
        // Flush any remaining in-progress speech segment before signalling session_end (P1-2).
        val trailing = vadSegmenter.flush()
        if (trailing != null && sid != null) {
            lastUtteranceEndMs = trailing.endMs
            onSpeechSegmentCaptured?.invoke(sid, trailing)
            gatewayClient.sendAudio(trailing.pcm16)
        }
        vadSegmenter.reset()

        // Wait briefly for Gateway to flush final ASR utterances and emit session_ended.
        val doneSignal = CompletableDeferred<Unit>()
        sessionEndedSignal = doneSignal
        if (_uiState.value.connected) {
            gatewayClient.endSession()
            withTimeoutOrNull(endSessionFlushTimeoutMs) {
                doneSignal.await()
            }
        }
        sessionEndedSignal = null

        gatewayClient.disconnect()
        eventsJob?.cancel()
        eventsJob = null
        tickJob?.cancel()
        tickJob = null
        pcmBuffer.clear()
        cueArbiter.resetForNewSession()

        val ended = SessionLifecycleReducer.end(_uiState.value.session)
        interruptionSnapshot = interruptionSnapshot.copy(sessionState = ended)
        persistSessionState(ended, endedAtMs = clockMs())
        _uiState.value = _uiState.value.copy(
            cueSlot = CueSlotState.Idle,
            connected = false,
            reconnecting = false,
            bufferedAudioBytes = 0,
        )
    }

    /**
     * Swipe-left dismissal logs dismissal in Room and NEVER mutates SellerProfile directly.
     */
    suspend fun dismissActiveCue(reason: String = "swiped_left") {
        val event = cueArbiter.dismissActive(reason, clockMs()) ?: return
        cueDao.markDismissed(event.cue.cueId, event.reason)
        _uiState.value = _uiState.value.copy(cueSlot = cueArbiter.slotState)
    }

    suspend fun toggleActiveBookmark() {
        val updated = cueArbiter.toggleBookmark() ?: return
        cueDao.setBookmarked(updated.cueId, updated.bookmarked)
        _uiState.value = _uiState.value.copy(cueSlot = cueArbiter.slotState)
    }

    suspend fun setActiveFeedback(feedback: CueFeedback) {
        val updated = cueArbiter.setFeedback(feedback) ?: return
        cueDao.setFeedback(updated.cueId, feedback.name)
        _uiState.value = _uiState.value.copy(cueSlot = cueArbiter.slotState)
    }

    fun runArbiterTickOnce() {
        cueArbiter.tick(clockMs())
        if (_uiState.value.cueSlot != cueArbiter.slotState) {
            _uiState.value = _uiState.value.copy(cueSlot = cueArbiter.slotState)
        }
    }

    private fun resetTransientSessionState() {
        reconnectJob?.cancel()
        reconnectJob = null
        audioJob?.cancel()
        audioJob = null
        eventsJob?.cancel()
        eventsJob = null
        tickJob?.cancel()
        tickJob = null
        audioSource.stop()
        gatewayClient.disconnect()
        vadSegmenter.reset()
        cueArbiter.resetForNewSession()
        pcmBuffer.clear()
        backoffPolicy.reset()
        telemetryByTrace.clear()
        lastAsrFinalTsMs = null
        lastUtteranceEndMs = null
        needsReconnectOnResume = false
        sessionEndedSignal = null
        onSessionReset?.invoke()
    }

    private fun startArbiterTickLoop(scope: CoroutineScope) {
        tickJob?.cancel()
        if (tickIntervalMs <= 0L) return
        tickJob = scope.launch {
            while (isActive) {
                delay(tickIntervalMs)
                runArbiterTickOnce()
            }
        }
    }

    private fun startAudioPump(scope: CoroutineScope, sessionId: String) {
        audioJob?.cancel()
        audioJob = scope.launch(start = CoroutineStart.UNDISPATCHED) {
            audioSource.capture(AudioCaptureConfig()).collect { frame ->
                if (_uiState.value.session.status != SessionStatus.ACTIVE) return@collect
                val segment = vadSegmenter.feed(frame) ?: return@collect
                lastUtteranceEndMs = segment.endMs
                onSpeechSegmentCaptured?.invoke(sessionId, segment)
                val sent = gatewayClient.sendAudio(segment.pcm16)
                if (!sent) {
                    pcmBuffer.enqueue(segment.pcm16)
                    _uiState.value = _uiState.value.copy(bufferedAudioBytes = pcmBuffer.bufferedBytes)
                }
            }
        }
    }

    private suspend fun handleGatewayEvent(scope: CoroutineScope, event: GatewayEvent) {
        when (event) {
            GatewayEvent.Connected -> {
                backoffPolicy.reset()
                reconnectJob?.cancel()
                reconnectJob = null
                needsReconnectOnResume = false
                // Non-destructive flush: only pop each chunk AFTER sendAudio returns true (P1-4).
                while (pcmBuffer.isNotEmpty()) {
                    val nextChunk = pcmBuffer.peekFirst() ?: break
                    if (gatewayClient.sendAudio(nextChunk)) {
                        pcmBuffer.removeFirst()
                    } else {
                        break
                    }
                }
                _uiState.value = _uiState.value.copy(
                    connected = true,
                    reconnecting = false,
                    bufferedAudioBytes = pcmBuffer.bufferedBytes,
                    lastError = null,
                )
            }
            is GatewayEvent.Disconnected -> {
                _uiState.value = _uiState.value.copy(connected = false)
                val current = _uiState.value.session
                val sid = current.sessionId
                if (current.status == SessionStatus.ACTIVE && sid != null) {
                    scheduleReconnect(scope, sid, current.contextVersion)
                } else if (current.status == SessionStatus.PAUSED) {
                    needsReconnectOnResume = true
                }
            }
            is GatewayEvent.SessionAck -> Unit
            is GatewayEvent.SessionEnded -> {
                sessionEndedSignal?.complete(Unit)
            }
            is GatewayEvent.GatewayError -> {
                _uiState.value = _uiState.value.copy(lastError = "${event.code}: ${event.message}")
            }
            is GatewayEvent.UtteranceReceived -> {
                val sid = _uiState.value.session.sessionId ?: return
                val entity = UtteranceEntity(
                    utteranceId = event.utteranceId,
                    sessionId = sid,
                    text = event.text,
                    speakerRole = "UNCERTAIN",
                    startMs = event.startMs,
                    endMs = event.endMs,
                    isFinal = event.isFinal,
                )
                if (event.isFinal) {
                    if (lastAsrFinalTsMs == null) {
                        lastAsrFinalTsMs = clockMs()
                    }
                    utteranceDao.upsert(entity)
                    onUtterancePersisted?.invoke(entity)
                    _uiState.value = _uiState.value.copy(lastUtteranceId = event.utteranceId)
                }
            }
            is GatewayEvent.TelemetryReceived -> {
                val scratch = telemetryByTrace.getOrPut(event.traceId) { TelemetryScratch() }
                when (event.stage) {
                    "asr_final" -> {
                        lastAsrFinalTsMs = event.tsMs
                        scratch.asrFinalMs = event.tsMs
                    }
                    "llm_first_token" -> scratch.llmFirstTokenMs = event.tsMs
                }
            }
            is GatewayEvent.CueDelta -> {
                cueArbiter.appendStreamingDelta(event.traceId, event.contextVersion, event.delta)
                _uiState.value = _uiState.value.copy(cueSlot = cueArbiter.slotState)
            }
            is GatewayEvent.CueCancelled -> {
                cueArbiter.onCueCancelled(event.traceId)
                _uiState.value = _uiState.value.copy(cueSlot = cueArbiter.slotState)
            }
            is GatewayEvent.CueFinal -> {
                val nowMs = clockMs()
                val decision = cueArbiter.offer(event.cue, nowMs)
                _uiState.value = _uiState.value.copy(cueSlot = cueArbiter.slotState)
                val sid = _uiState.value.session.sessionId ?: return
                if (decision == ArbiterDecision.ACCEPTED) {
                    val scratch = telemetryByTrace[event.cue.traceId]
                    cueDao.upsert(
                        CueEntity(
                            cueId = event.cue.cueId,
                            sessionId = sid,
                            traceId = event.cue.traceId,
                            triggerUtteranceId = event.cue.triggerUtteranceId,
                            topicKey = event.cue.topicKey,
                            category = event.cue.category.name,
                            priority = event.cue.priority,
                            contextVersion = event.cue.contextVersion,
                            expiresAtMs = event.cue.expiresAtMs,
                            line1 = event.cue.line1,
                            line2 = event.cue.line2,
                            source = event.cue.source.name,
                            utteranceEndMs = scratch?.utteranceEndMs ?: lastUtteranceEndMs,
                            asrFinalMs = scratch?.asrFinalMs ?: lastAsrFinalTsMs,
                            llmFirstTokenMs = scratch?.llmFirstTokenMs,
                            uiRenderedMs = nowMs,
                            createdAtMs = nowMs,
                        ),
                    )
                }
            }
        }
    }

    private fun scheduleReconnect(scope: CoroutineScope, sessionId: String, contextVersion: Int) {
        if (reconnectJob?.isActive == true) return
        _uiState.value = _uiState.value.copy(reconnecting = true)
        reconnectJob = scope.launch {
            val waitMs = backoffPolicy.nextDelayMs()
            delay(waitMs)
            reconnectJob = null
            if (_uiState.value.session.status == SessionStatus.ACTIVE && !_uiState.value.connected) {
                gatewayClient.connect(sessionId, activeSellerProfile, contextVersion)
            }
        }
    }

    private suspend fun persistSessionState(state: SessionState, endedAtMs: Long? = null) {
        _uiState.value = _uiState.value.copy(
            session = state,
            canManuallyResume = interruptionSnapshot.canManuallyResume,
        )
        val sid = state.sessionId ?: return
        val existing = sessionDao.getById(sid) ?: return
        sessionDao.upsert(
            existing.copy(
                status = state.status.name,
                pauseReason = state.pauseReason.name,
                endedAtMs = endedAtMs ?: existing.endedAtMs,
                contextVersion = state.contextVersion,
            ),
        )
    }
}
