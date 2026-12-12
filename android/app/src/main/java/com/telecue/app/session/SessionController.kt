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
import com.telecue.app.network.GatewayConnectionHandle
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
 * High-level Android testing seam coordinating audio capture, VAD, per-connection scoped Gateway
 * WebSocket streaming, CueArbiter rendering decisions, weak-network buffering/reconnect, and Room.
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
    private var activeConnectionGeneration: Long = 0L
    private var transmittedStreamMs: Long = 0L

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
        startArbiterTickLoop(scope)
        openScopedConnection(scope, sessionId, active.contextVersion)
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
        // Clear pending VAD frames without resetting ASR stream offset while socket stays open (P1-11).
        vadSegmenter.clearPendingBuffers()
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
            vadSegmenter.clearPendingBuffers()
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
                openScopedConnection(scope, sid, updated.contextVersion)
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
        var finalizationError: String? = null

        val trailing = vadSegmenter.flush()
        if (trailing != null && sid != null) {
            val sent = transmitSegment(sid, trailing)
            if (!sent) {
                finalizationError = "incomplete_finalization: trailing audio could not be transmitted"
            }
        }
        vadSegmenter.reset()

        val doneSignal = CompletableDeferred<Unit>()
        sessionEndedSignal = doneSignal
        if (_uiState.value.connected) {
            gatewayClient.endSession()
            val acked = withTimeoutOrNull(endSessionFlushTimeoutMs) {
                doneSignal.await()
            }
            if (acked == null && finalizationError == null) {
                finalizationError = "incomplete_finalization: gateway session_ended acknowledgment timed out"
            }
        } else if (pcmBuffer.isNotEmpty() && finalizationError == null) {
            finalizationError = "incomplete_finalization: disconnected with unsent buffered audio"
        }
        sessionEndedSignal = null

        activeConnectionGeneration = 0L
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
            lastError = finalizationError ?: _uiState.value.lastError,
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

    private suspend fun openScopedConnection(
        scope: CoroutineScope,
        sessionId: String,
        contextVersion: Int,
    ) {
        eventsJob?.cancel()
        eventsJob = null
        // Each new ASR connection starts its own stream-relative timeline at 0ms (P1-11).
        transmittedStreamMs = 0L
        onSessionReset?.invoke()

        val handle: GatewayConnectionHandle = gatewayClient.connect(
            sessionId = sessionId,
            sellerProfile = activeSellerProfile,
            contextVersion = contextVersion,
        )
        activeConnectionGeneration = handle.generation
        eventsJob = scope.launch(start = CoroutineStart.UNDISPATCHED) {
            handle.events.collect { event ->
                // Hard session + generation fence: stale or prior-session events are dropped (P0-2).
                if (handle.generation != activeConnectionGeneration ||
                    handle.sessionId != _uiState.value.session.sessionId
                ) {
                    return@collect
                }
                handleGatewayEvent(scope, handle.sessionId, event)
            }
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
        activeConnectionGeneration = 0L
        transmittedStreamMs = 0L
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
                val sent = transmitSegment(sessionId, segment)
                if (!sent) {
                    pcmBuffer.enqueue(segment.pcm16)
                    _uiState.value = _uiState.value.copy(bufferedAudioBytes = pcmBuffer.bufferedBytes)
                }
            }
        }
    }

    /**
     * Transmits PCM over the active ASR stream and advances the stream-relative timeline ONLY for
     * delivered chunks so shadow attribution never drifts on dropped audio (P1-11).
     */
    private suspend fun transmitSegment(sessionId: String, segment: SpeechSegment): Boolean {
        val sent = gatewayClient.sendAudio(segment.pcm16)
        if (!sent) return false
        val bytesPerMs = maxOf((segment.sampleRateHz * 2L) / 1000L, 1L)
        val durationMs = segment.pcm16.size.toLong() / bytesPerMs
        val streamStart = transmittedStreamMs
        val streamEnd = streamStart + durationMs
        transmittedStreamMs = streamEnd
        lastUtteranceEndMs = segment.endMs
        onSpeechSegmentCaptured?.invoke(
            sessionId,
            segment.copy(streamStartMs = streamStart, streamEndMs = streamEnd),
        )
        return true
    }

    private suspend fun handleGatewayEvent(
        scope: CoroutineScope,
        sessionId: String,
        event: GatewayEvent,
    ) {
        when (event) {
            GatewayEvent.Connected -> {
                backoffPolicy.reset()
                reconnectJob?.cancel()
                reconnectJob = null
                needsReconnectOnResume = false
                var flushFailed = false
                // Non-destructive flush: only pop each chunk AFTER sendAudio returns true (P1-4).
                while (pcmBuffer.isNotEmpty()) {
                    val nextChunk = pcmBuffer.peekFirst() ?: break
                    val sent = transmitSegment(
                        sessionId,
                        SpeechSegment(
                            segmentId = "flush_${transmittedStreamMs}",
                            pcm16 = nextChunk,
                            startMs = clockMs(),
                            endMs = clockMs(),
                        ),
                    )
                    if (sent) {
                        pcmBuffer.removeFirst()
                    } else {
                        flushFailed = true
                        break
                    }
                }
                if (flushFailed) {
                    _uiState.value = _uiState.value.copy(
                        connected = false,
                        bufferedAudioBytes = pcmBuffer.bufferedBytes,
                    )
                    val current = _uiState.value.session
                    if (current.status == SessionStatus.ACTIVE) {
                        scheduleReconnect(scope, sessionId, current.contextVersion)
                    }
                } else {
                    _uiState.value = _uiState.value.copy(
                        connected = true,
                        reconnecting = false,
                        bufferedAudioBytes = pcmBuffer.bufferedBytes,
                        lastError = null,
                    )
                }
            }
            is GatewayEvent.Disconnected -> {
                _uiState.value = _uiState.value.copy(connected = false)
                val current = _uiState.value.session
                if (current.status == SessionStatus.ACTIVE) {
                    scheduleReconnect(scope, sessionId, current.contextVersion)
                } else if (current.status == SessionStatus.PAUSED) {
                    needsReconnectOnResume = true
                }
            }
            is GatewayEvent.SessionAck -> Unit
            is GatewayEvent.SessionEnded -> {
                if (event.sessionId.isEmpty() || event.sessionId == sessionId) {
                    sessionEndedSignal?.complete(Unit)
                }
            }
            is GatewayEvent.GatewayError -> {
                _uiState.value = _uiState.value.copy(lastError = "${event.code}: ${event.message}")
            }
            is GatewayEvent.UtteranceReceived -> {
                val entity = UtteranceEntity(
                    utteranceId = event.utteranceId,
                    sessionId = sessionId,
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
                if (decision == ArbiterDecision.ACCEPTED) {
                    val scratch = telemetryByTrace[event.cue.traceId]
                    cueDao.upsert(
                        CueEntity(
                            cueId = event.cue.cueId,
                            sessionId = sessionId,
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
                openScopedConnection(scope, sessionId, contextVersion)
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
