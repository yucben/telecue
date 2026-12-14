package com.telecue.app.session

import com.telecue.app.audio.AudioCaptureConfig
import com.telecue.app.audio.AudioInterruptionSignal
import com.telecue.app.audio.AudioInterruptionStateMachine
import com.telecue.app.audio.AudioStreamSource
import com.telecue.app.audio.AudioTrackKind
import com.telecue.app.audio.InterruptionSnapshot
import com.telecue.app.audio.RmsEnergySpeechDetector
import com.telecue.app.audio.SpeechEvent
import com.telecue.app.audio.SpeechSegment
import com.telecue.app.audio.VadConfig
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
import com.telecue.app.domain.AssistedSuggestion
import com.telecue.app.domain.AutoGateMode
import com.telecue.app.domain.CapturePipelineState
import com.telecue.app.domain.CueFeedback
import com.telecue.app.domain.CueSource
import com.telecue.app.domain.PauseReason
import com.telecue.app.domain.PowerMode
import com.telecue.app.domain.SellerProfile
import com.telecue.app.domain.SessionLifecycleReducer
import com.telecue.app.domain.SessionState
import com.telecue.app.domain.SessionStatus
import com.telecue.app.domain.SpeakerRole
import com.telecue.app.domain.TransportLinkState
import com.telecue.app.shadow.ShadowProcessingOutcome
import com.telecue.app.network.BoundedPcmRingBuffer
import com.telecue.app.network.BufferedAudioChunk
import com.telecue.app.network.ExponentialBackoffPolicy
import com.telecue.app.network.GatewayClient
import com.telecue.app.network.GatewayConnectionHandle
import com.telecue.app.network.GatewayEvent
import com.telecue.app.network.SecondBrainInsightCard
import com.telecue.app.network.SyncedSecondBrainMemory
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.delay
import java.util.UUID
import java.util.concurrent.ConcurrentLinkedQueue
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import kotlin.math.sqrt

data class TelemetryScratch(
    var utteranceEndMs: Long? = null,
    var asrFinalMs: Long? = null,
    var llmFirstTokenMs: Long? = null,
    var uiRenderedMs: Long? = null,
)

data class TransmittedInterval(
    val streamStartMs: Long,
    val streamEndMs: Long,
    val captureEndMs: Long,
)

data class UtteranceTelemetry(
    val captureEndMs: Long?,
    val asrFinalMs: Long?,
)

private data class StampedVadAudio(
    val event: SpeechEvent.Audio,
    val topicEpoch: Int,
    val contextVersion: Int,
    val ambientEnabled: Boolean,
    val ambientGeneration: Int,
)

private class BoundedGapRangeTracker(
    private val maxRanges: Int = 256,
) {
    private val ranges = mutableListOf<LongRange>()
    private var evictedWatermark: Long = 0L

    val size: Int
        get() = ranges.size

    fun clear() {
        ranges.clear()
        evictedWatermark = 0L
    }

    fun recordAndCountNew(
        fromSeq: Long,
        toSeq: Long,
        durationLookup: (Long) -> Long,
    ): Pair<Int, Long> {
        val effFrom = maxOf(fromSeq, evictedWatermark + 1L)
        if (effFrom > toSeq) return 0 to 0L

        var cursor = effFrom
        var newCount = 0L
        var newMs = 0L
        for (existing in ranges) {
            if (existing.last < cursor) continue
            if (existing.first > toSeq) break
            if (existing.first > cursor) {
                val gapEnd = existing.first - 1L
                val span = gapEnd - cursor + 1L
                newCount += span
                newMs += if (span <= 512L) {
                    var sum = 0L
                    for (seq in cursor..gapEnd) sum += durationLookup(seq)
                    sum
                } else {
                    span * 64L
                }
            }
            cursor = maxOf(cursor, existing.last + 1L)
            if (cursor > toSeq) break
        }
        if (cursor <= toSeq) {
            val span = toSeq - cursor + 1L
            newCount += span
            newMs += if (span <= 512L) {
                var sum = 0L
                for (seq in cursor..toSeq) sum += durationLookup(seq)
                sum
            } else {
                span * 64L
            }
        }
        if (newCount <= 0L) return 0 to 0L

        var mergeStart = effFrom
        var mergeEnd = toSeq
        val nextRanges = ArrayList<LongRange>(ranges.size + 1)
        var inserted = false
        for (existing in ranges) {
            when {
                existing.last + 1L < mergeStart -> nextRanges.add(existing)
                existing.first > mergeEnd + 1L -> {
                    if (!inserted) {
                        nextRanges.add(mergeStart..mergeEnd)
                        inserted = true
                    }
                    nextRanges.add(existing)
                }
                else -> {
                    mergeStart = minOf(mergeStart, existing.first)
                    mergeEnd = maxOf(mergeEnd, existing.last)
                }
            }
        }
        if (!inserted) {
            nextRanges.add(mergeStart..mergeEnd)
        }
        ranges.clear()
        ranges.addAll(nextRanges)
        while (ranges.size > maxRanges) {
            val evicted = ranges.removeAt(0)
            evictedWatermark = maxOf(evictedWatermark, evicted.last)
        }
        return newCount.coerceAtMost(Int.MAX_VALUE.toLong()).toInt() to newMs
    }
}

data class LiveSessionUiState(
    val session: SessionState = SessionState(),
    val cueSlot: CueSlotState = CueSlotState.Idle,
    val captureState: CapturePipelineState = CapturePipelineState.STOPPED,
    val transportState: TransportLinkState = TransportLinkState.OFFLINE,
    val powerMode: PowerMode = PowerMode.QUIET,
    val connected: Boolean = false,
    val reconnecting: Boolean = false,
    val bufferedAudioBytes: Int = 0,
    val diskSpoolBytes: Long = 0L,
    val droppedAudioFrames: Long = 0L,
    val lastUtteranceId: String? = null,
    val canManuallyResume: Boolean = true,
    val willAutoResumeOnClear: Boolean = false,
    val recoveredPausedSessionId: String? = null,
    val autoGateMode: AutoGateMode = AutoGateMode.AUTO_LIVE,
    val ambientAutoEnabled: Boolean = true,
    val ambientSnoozeUntilMs: Long? = null,
    val assistedSuggestion: AssistedSuggestion? = null,
    val micLevel: Float = 0f,
    val uploadedAudioChunks: Long = 0L,
    val liveTranscriptLines: List<String> = emptyList(),
    val livePartialText: String? = null,
    val insightLoadingMessage: String? = null,
    val insightCards: List<SecondBrainInsightCard> = emptyList(),
    val latestAutoSavedMemory: SyncedSecondBrainMemory? = null,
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
    private val playbackVadSegmenter: VadSegmenter = VadSegmenter(
        detector = RmsEnergySpeechDetector(normalizationFloor = 450f),
        config = VadConfig(speechThreshold = 0.25f, postSpeechFrames = 10),
    ),
    val cueArbiter: CueArbiter = CueArbiter(),
    val pcmBuffer: BoundedPcmRingBuffer = BoundedPcmRingBuffer(),
    private val backoffPolicy: ExponentialBackoffPolicy = ExponentialBackoffPolicy(),
    private val clockMs: () -> Long = { System.currentTimeMillis() },
    private val endSessionFlushTimeoutMs: Long = 4_000L,
    private val tickIntervalMs: Long = 250L,
    private val quietPowerThresholdMs: Long = 5_000L,
    private val longIdlePowerThresholdMs: Long = 120_000L,
    private val computeDispatcher: CoroutineDispatcher = Dispatchers.Unconfined,
    private val onSessionReset: (() -> Unit)? = null,
    private val onSpeechSegmentCaptured: (suspend (String, SpeechSegment) -> Unit)? = null,
    private val onAudioGapReported: ((Long, Long) -> Unit)? = null,
    private val onUtterancePersisted: (suspend (UtteranceEntity) -> Unit)? = null,
    private val onProactiveAlert: ((String, String) -> Unit)? = null,
    initialInsightCards: List<SecondBrainInsightCard> = emptyList(),
    private val onInsightCardsChanged: ((List<SecondBrainInsightCard>) -> Unit)? = null,
    private val onInsightCardReceived: (suspend (SecondBrainInsightCard) -> Boolean)? = null,
    private val onMemorySavedReceived: (suspend (SyncedSecondBrainMemory) -> Boolean)? = null,
    private val canConnectSessionToGateway: ((String) -> Boolean)? = null,
    private val getSessionExpectedVaultId: ((String) -> String?)? = null,
    private val getSessionPinnedWsUrl: ((String) -> String?)? = null,
    private val onSessionVaultAcked: ((String, String) -> Unit)? = null,
    private val ageClockMs: () -> Long = clockMs,
    private val backfillAgeThresholdMs: Long = 4_000L,
    private val ownerVoiceprintProvider: (suspend () -> Pair<List<Float>, String>?)? = null,
    private val onAmbientSnoozeExpired: (() -> Unit)? = null,
) {
    private val _uiState = MutableStateFlow(LiveSessionUiState(insightCards = initialInsightCards.take(30)))
    val uiState: StateFlow<LiveSessionUiState> = _uiState.asStateFlow()

    private var interruptionSnapshot = InterruptionSnapshot(SessionState())
    private var activeSellerProfile: SellerProfile = SellerProfile()
    private val telemetryByTrace = object : LinkedHashMap<String, TelemetryScratch>(64, 0.75f, true) {
        override fun removeEldestEntry(eldest: MutableMap.MutableEntry<String, TelemetryScratch>?): Boolean =
            size > MAX_TELEMETRY_TRACES
    }
    private val utteranceTelemetryById = object : LinkedHashMap<String, UtteranceTelemetry>(64, 0.75f, true) {
        override fun removeEldestEntry(eldest: MutableMap.MutableEntry<String, UtteranceTelemetry>?): Boolean =
            size > MAX_UTTERANCE_TELEMETRY
    }
    private val pendingAsrFinalByUtterance = object : LinkedHashMap<String, Long>(64, 0.75f, true) {
        override fun removeEldestEntry(eldest: MutableMap.MutableEntry<String, Long>?): Boolean =
            size > MAX_UTTERANCE_TELEMETRY
    }
    private val transmittedIntervals = ArrayDeque<TransmittedInterval>()
    private val playbackTransmittedIntervals = ArrayDeque<TransmittedInterval>()
    private var lastCaptureEndMs: Long? = null
    private var lastMicLevelEmitMs: Long = 0L
    private var uploadedAudioChunkCount: Long = 0L
    private var sessionDroppedChunksStart: Int = 0
    private var sessionEvictedMsStart: Long = 0L
    private var sessionDroppedFramesStart: Long = 0L
    private var needsReconnectOnResume: Boolean = false
    private var profileSyncPendingOnResume: Boolean = false
    private var connectedProfileRevision: Int = 1
    private var isEndingSession: Boolean = false
    private var terminalDrainMode: Boolean = false
    private var asrReady: Boolean = false
    private var sessionEndedSignal: CompletableDeferred<Unit>? = null
    private var activeConnectionGeneration: Long = 0L
    private var sessionInstanceToken: Long = 0L
    private var connectionTransmittedStreamMs: Long = 0L
    private var playbackConnectionTransmittedStreamMs: Long = 0L
    private var sessionTimelineBaseMs: Long = 0L
    private var playbackSessionTimelineBaseMs: Long = 0L
    private var activeSpanStreamStartMs: Long? = null
    private var activeSpanDeliveredFully: Boolean = true
    private var lastSpeechActivityMs: Long = 0L
    private var streamEpoch: Int = 0
    private var activeTopicEpoch: Int = 1
    private var handshakeWireTopicEpoch: Int = 1
    private var handshakeWireContextVersion: Int = 1
    private var activeAmbientGeneration: Int = 1
    private var userPreferredAmbientAuto: Boolean = true
    private var handshakeWireAmbientEnabled: Boolean = true
    private var handshakeWireAmbientGen: Int = 1
    private var preferredProtocolVersion: Int = 3
    private var negotiatedProtocolVersion: Int = 1
    private var negotiatedServerCapabilities: Set<String> = emptySet()
    private val activeManualTraceIds = LinkedHashSet<String>()
    private var nextAudioSeq: Long = 0L
    private var lastAckedSeq: Long = 0L
    private var gatewayAudioGapCount: Int = 0
    private var gatewayGapMissingMs: Long = 0L
    private var failedTrailingAudioMs: Long = 0L
    private var confirmedEvictedUnackedMs: Long = 0L
    private val overflowEvictedRanges = ArrayDeque<Pair<LongRange, Long>>()
    private val evictedUnackedSeqs = LinkedHashMap<Long, Long>()
    private val reportedGapTracker = BoundedGapRangeTracker(MAX_REPORTED_GAP_RANGES)
    private val unackedAudio = ArrayDeque<BufferedAudioChunk>()
    private val ackAdvanceChannel = Channel<Unit>(Channel.CONFLATED)
    private val chunkDurationBySeq = object : LinkedHashMap<Long, Long>(128, 0.75f, false) {
        override fun removeEldestEntry(eldest: MutableMap.MutableEntry<Long, Long>?): Boolean =
            size > MAX_CHUNK_DURATIONS
    }
    private val vadMutex = Mutex()
    private val drainedVadAudioQueue = ConcurrentLinkedQueue<StampedVadAudio>()
    private var activeRuntimeScope: CoroutineScope? = null

    private var eventsJob: Job? = null
    private var audioJob: Job? = null
    private var flushJob: Job? = null
    private var reconnectJob: Job? = null
    private var tickJob: Job? = null
    private var ambientSnoozeJob: Job? = null

    internal val trackedUtteranceTelemetryCount: Int
        get() = utteranceTelemetryById.size

    internal val trackedPendingAsrFinalCount: Int
        get() = pendingAsrFinalByUtterance.size

    internal val trackedTelemetryTraceCount: Int
        get() = telemetryByTrace.size

    internal val trackedReportedGapCount: Int
        get() = reportedGapTracker.size

    fun setAutoResumeEligible(eligible: Boolean) {
        if (_uiState.value.willAutoResumeOnClear != eligible) {
            _uiState.value = _uiState.value.copy(willAutoResumeOnClear = eligible)
        }
    }

    /**
     * Crash/process-restart recovery (U2 / P1-03): transitions any orphaned ACTIVE Room sessions
     * to PAUSED (SYSTEM_INTERRUPTED), restores SellerProfile + prior utterance timeline base,
     * and NEVER silently re-opens the microphone.
     */
    suspend fun recoverOrphanedActiveSessions(): String? {
        val orphans = sessionDao.listByStatus(SessionStatus.ACTIVE.name)
        if (orphans.isEmpty()) return null
        val latest = orphans.first()
        for (orphan in orphans) {
            sessionDao.upsert(
                orphan.copy(
                    status = SessionStatus.PAUSED.name,
                    pauseReason = PauseReason.SYSTEM_INTERRUPTED.name,
                ),
            )
        }
        if (_uiState.value.session.status == SessionStatus.IDLE) {
            activeSellerProfile = sellerProfileRepository.loadOrDefault()
            val priorUtterances = utteranceDao.listForSession(latest.sessionId)
            sessionTimelineBaseMs = priorUtterances.filter { it.track != "playback" }.maxOfOrNull { it.endMs } ?: 0L
            playbackSessionTimelineBaseMs = priorUtterances.filter { it.track == "playback" }.maxOfOrNull { it.endMs } ?: 0L
            connectionTransmittedStreamMs = 0L
            playbackConnectionTransmittedStreamMs = 0L
            activeTopicEpoch = latest.topicEpoch.coerceAtLeast(1)
            handshakeWireTopicEpoch = activeTopicEpoch
            handshakeWireContextVersion = latest.contextVersion
            needsReconnectOnResume = true
            cueArbiter.advanceContextVersion(latest.contextVersion)
            val recoveredState = SessionState(
                sessionId = latest.sessionId,
                status = SessionStatus.PAUSED,
                pauseReason = PauseReason.SYSTEM_INTERRUPTED,
                contextVersion = latest.contextVersion,
                startedAtMs = latest.startedAtMs,
            )
            interruptionSnapshot = interruptionSnapshot.copy(sessionState = recoveredState)
            _uiState.value = _uiState.value.copy(
                session = recoveredState,
                captureState = CapturePipelineState.STOPPED,
                transportState = TransportLinkState.OFFLINE,
                powerMode = PowerMode.QUIET,
                recoveredPausedSessionId = latest.sessionId,
                lastError = "recovered_after_restart: session paused safely awaiting manual resume",
            )
        }
        return latest.sessionId
    }

    suspend fun startSession(
        scope: CoroutineScope,
        sessionId: String = "sess_${UUID.randomUUID().toString().take(8)}",
    ) {
        // Explicitly clear all session-scoped transient state before starting a new Session (P0-2).
        resetTransientSessionState()
        sessionInstanceToken += 1L
        activeRuntimeScope = scope
        sessionDroppedFramesStart = audioSource.droppedFrameCount

        val nowMs = clockMs()
        val active = SessionLifecycleReducer.start(sessionId, nowMs)
        // Preserve already-observed system preemption flags across session startup (P1-1).
        val initialSession = if (interruptionSnapshot.isSystemPreempted) {
            SessionLifecycleReducer.pauseSystemInterrupted(active)
        } else {
            active
        }
        interruptionSnapshot = interruptionSnapshot.copy(sessionState = initialSession)
        cueArbiter.advanceContextVersion(initialSession.contextVersion)

        sessionDao.upsert(
            SessionEntity(
                sessionId = sessionId,
                title = "Seller Session $sessionId",
                status = initialSession.status.name,
                pauseReason = initialSession.pauseReason.name,
                startedAtMs = nowMs,
                contextVersion = initialSession.contextVersion,
                topicEpoch = activeTopicEpoch,
            ),
        )
        val wasSnoozed = _uiState.value.ambientSnoozeUntilMs != null
        val restoredAmbientAuto = userPreferredAmbientAuto
        val preservedAutoGate = if (wasSnoozed) {
            if (restoredAmbientAuto) AutoGateMode.AUTO_LIVE else AutoGateMode.SHADOW
        } else {
            _uiState.value.autoGateMode
        }
        val preservedInsights = _uiState.value.insightCards
        _uiState.value = LiveSessionUiState(
            session = initialSession,
            cueSlot = cueArbiter.slotState,
            captureState = if (initialSession.status == SessionStatus.ACTIVE) {
                CapturePipelineState.STARTING
            } else {
                CapturePipelineState.SILENCED
            },
            transportState = if (initialSession.status == SessionStatus.ACTIVE) {
                TransportLinkState.CONNECTING
            } else {
                TransportLinkState.OFFLINE
            },
            powerMode = PowerMode.QUIET,
            connected = false,
            reconnecting = false,
            bufferedAudioBytes = 0,
            diskSpoolBytes = 0L,
            droppedAudioFrames = audioSource.droppedFrameCount,
            lastUtteranceId = null,
            canManuallyResume = interruptionSnapshot.canManuallyResume,
            willAutoResumeOnClear = false,
            recoveredPausedSessionId = null,
            autoGateMode = preservedAutoGate,
            ambientAutoEnabled = restoredAmbientAuto,
            ambientSnoozeUntilMs = null,
            insightCards = preservedInsights,
            lastError = null,
        )

        val profile = sellerProfileRepository.loadOrDefault()
        activeSellerProfile = profile
        lastSpeechActivityMs = nowMs
        if (initialSession.status == SessionStatus.ACTIVE) {
            openScopedConnection(scope, sessionId, initialSession.contextVersion)
            startAudioPump(scope, sessionId)
        }
    }

    suspend fun triggerManualRescue(traceId: String = "tr_${UUID.randomUUID().toString().take(8)}") {
        val current = _uiState.value.session
        if (current.status != SessionStatus.ACTIVE) return
        activeManualTraceIds.add(traceId)
        while (activeManualTraceIds.size > 32) {
            val oldest = activeManualTraceIds.first()
            activeManualTraceIds.remove(oldest)
        }
        val nowMs = clockMs()
        val triggerUttId = _uiState.value.lastUtteranceId
        val uttMeta = triggerUttId?.let { utteranceTelemetryById[it] }
        val scratch = telemetryByTrace.getOrPut(traceId) { TelemetryScratch() }
        if (scratch.utteranceEndMs == null) scratch.utteranceEndMs = uttMeta?.captureEndMs ?: lastCaptureEndMs
        if (scratch.asrFinalMs == null) scratch.asrFinalMs = uttMeta?.asrFinalMs
        cueArbiter.startLoading(traceId, current.contextVersion, nowMs)
        _uiState.value = _uiState.value.copy(
            cueSlot = cueArbiter.slotState,
            assistedSuggestion = null,
        )
        // Start demand-driven arbiter shimmer timeout timer immediately when Loading begins (P1-02).
        activeRuntimeScope?.let { ensureArbiterTickIfNeeded(it) }
        gatewayClient.triggerManualCue(
            traceId = traceId,
            triggerUtteranceId = triggerUttId,
            contextVersion = current.contextVersion,
        )
    }

    fun setAutoGateMode(mode: AutoGateMode) {
        _uiState.value = _uiState.value.copy(
            autoGateMode = mode,
            assistedSuggestion = if (mode == AutoGateMode.SHADOW) null else _uiState.value.assistedSuggestion,
        )
    }

    private fun flushAndBoundaryResetVadLocked() {
        val currentTopic = activeTopicEpoch
        val currentCtx = _uiState.value.session.contextVersion
        val currentAmbient = _uiState.value.ambientAutoEnabled
        val currentAmbientGen = activeAmbientGeneration
        val trailing = vadSegmenter.flushStreaming() + playbackVadSegmenter.flushStreaming()
        for (ev in trailing) {
            if (ev is SpeechEvent.Audio) {
                drainedVadAudioQueue.add(
                    StampedVadAudio(
                        event = ev,
                        topicEpoch = currentTopic,
                        contextVersion = currentCtx,
                        ambientEnabled = currentAmbient,
                        ambientGeneration = currentAmbientGen,
                    ),
                )
            }
        }
        vadSegmenter.clearPendingBuffers()
        playbackVadSegmenter.clearPendingBuffers()
    }

    suspend fun snoozeAmbientFor(durationMs: Long = 15 * 60_000L) {
        ambientSnoozeJob?.cancel()
        ambientSnoozeJob = null
        val clampedDurationMs = durationMs.coerceAtLeast(1_000L)
        val untilMs = clockMs() + clampedDurationMs
        setAmbientAutoEnabledInternal(enabled = false, snoozeUntilMs = untilMs)
        val scope = activeRuntimeScope ?: return
        val capturedToken = sessionInstanceToken
        ambientSnoozeJob = scope.launch {
            delay(clampedDurationMs)
            ambientSnoozeJob = null
            if (sessionInstanceToken == capturedToken &&
                _uiState.value.ambientSnoozeUntilMs == untilMs &&
                !_uiState.value.ambientAutoEnabled
            ) {
                setAmbientAutoEnabledInternal(enabled = userPreferredAmbientAuto, snoozeUntilMs = null)
                onAmbientSnoozeExpired?.invoke()
            }
        }
    }

    suspend fun clearAmbientSnoozeAndUnmute() {
        ambientSnoozeJob?.cancel()
        ambientSnoozeJob = null
        userPreferredAmbientAuto = true
        setAmbientAutoEnabledInternal(enabled = true, snoozeUntilMs = null)
    }

    suspend fun setAmbientAutoEnabled(enabled: Boolean) {
        ambientSnoozeJob?.cancel()
        ambientSnoozeJob = null
        userPreferredAmbientAuto = enabled
        setAmbientAutoEnabledInternal(enabled = enabled, snoozeUntilMs = null)
    }

    private suspend fun setAmbientAutoEnabledInternal(
        enabled: Boolean,
        snoozeUntilMs: Long?,
    ) {
        var activeSid: String? = null
        var isActive = false
        var newAmbientGen = 0
        var capturedToken = 0L
        var changed = false
        vadMutex.withLock {
            if (enabled == _uiState.value.ambientAutoEnabled) {
                if (_uiState.value.ambientSnoozeUntilMs != snoozeUntilMs) {
                    _uiState.value = _uiState.value.copy(ambientSnoozeUntilMs = snoozeUntilMs)
                }
                return@withLock
            }
            changed = true
            capturedToken = sessionInstanceToken
            val currentSession = _uiState.value.session
            activeSid = currentSession.sessionId
            isActive = currentSession.status == SessionStatus.ACTIVE
            // B25 / B26: Flush any pending VAD frames under the PREVIOUS ambient state before toggling!
            if (isActive) {
                flushAndBoundaryResetVadLocked()
            }
            activeAmbientGeneration += 1
            newAmbientGen = activeAmbientGeneration
            if (!enabled) {
                cueArbiter.clearNonManualIfActive(activeManualTraceIds)
            }
            _uiState.value = _uiState.value.copy(
                ambientAutoEnabled = enabled,
                ambientSnoozeUntilMs = snoozeUntilMs,
                autoGateMode = if (enabled) AutoGateMode.AUTO_LIVE else AutoGateMode.SHADOW,
                cueSlot = cueArbiter.slotState,
                insightLoadingMessage = if (!enabled) null else _uiState.value.insightLoadingMessage,
                assistedSuggestion = if (!enabled) null else _uiState.value.assistedSuggestion,
            )
        }
        if (!changed) return
        if (activeSid != null && isActive) {
            drainOrBufferVadAudio(activeSid!!, allowTransmit = asrReady)
        }
        if (sessionInstanceToken == capturedToken &&
            newAmbientGen == activeAmbientGeneration &&
            negotiatedProtocolVersion >= 3 &&
            asrReady &&
            _uiState.value.connected &&
            flushJob?.isActive != true &&
            !pcmBuffer.isNotEmpty()
        ) {
            handshakeWireAmbientEnabled = enabled
            handshakeWireAmbientGen = newAmbientGen
            gatewayClient.setAmbientAutoMode(enabled)
        }
    }

    fun dismissInsightCard(cardId: String) {
        val updated = _uiState.value.insightCards.filterNot { it.cardId == cardId }
        _uiState.value = _uiState.value.copy(insightCards = updated)
        onInsightCardsChanged?.invoke(updated)
    }

    fun purgeSessionCards(sessionId: String) {
        val updated = _uiState.value.insightCards.filterNot { it.sessionId == sessionId }
        val clearedAutoMem = _uiState.value.latestAutoSavedMemory?.takeUnless {
            it.sessionId == sessionId || it.triggerSessionId == sessionId
        }
        _uiState.value = _uiState.value.copy(
            insightCards = updated,
            latestAutoSavedMemory = clearedAutoMem,
        )
        onInsightCardsChanged?.invoke(updated)
    }

    fun clearLatestAutoSavedMemory(memoryId: String? = null) {
        val cur = _uiState.value.latestAutoSavedMemory ?: return
        if (memoryId == null || cur.memoryId == memoryId) {
            _uiState.value = _uiState.value.copy(latestAutoSavedMemory = null)
        }
    }

    fun reconcileLatestAutoSavedMemory(updatedMemories: List<SyncedSecondBrainMemory>) {
        val cur = _uiState.value.latestAutoSavedMemory ?: return
        val match = updatedMemories.lastOrNull { it.memoryId == cur.memoryId } ?: return
        val triggerRemoved = cur.triggerSessionId.isNotBlank() &&
            match.contributingSessionIds.isNotEmpty() &&
            cur.triggerSessionId !in match.contributingSessionIds
        if (match.status == "revoked" || triggerRemoved) {
            _uiState.value = _uiState.value.copy(latestAutoSavedMemory = null)
        } else {
            _uiState.value = _uiState.value.copy(
                latestAutoSavedMemory = match.copy(
                    triggerSessionId = match.triggerSessionId.ifBlank { cur.triggerSessionId },
                ),
            )
        }
    }

    fun applySyncedInsightCards(
        activeCards: List<SecondBrainInsightCard>,
        revokedCardIds: Set<String>,
    ) {
        val mergedById = LinkedHashMap<String, SecondBrainInsightCard>()
        for (card in activeCards) {
            if (card.cardId !in revokedCardIds) {
                mergedById[card.cardId] = card
            }
        }
        for (existing in _uiState.value.insightCards) {
            if (existing.cardId !in revokedCardIds && existing.cardId !in mergedById) {
                mergedById[existing.cardId] = existing
            }
        }
        val updated = mergedById.values
            .sortedByDescending { it.createdAtMs }
            .take(30)
        if (updated != _uiState.value.insightCards) {
            _uiState.value = _uiState.value.copy(insightCards = updated)
            onInsightCardsChanged?.invoke(updated)
        }
    }

    fun replaceInsightCards(cards: List<SecondBrainInsightCard>) {
        val bounded = cards
            .distinctBy { it.cardId }
            .sortedByDescending { it.createdAtMs }
            .take(30)
        if (bounded != _uiState.value.insightCards) {
            _uiState.value = _uiState.value.copy(insightCards = bounded)
            onInsightCardsChanged?.invoke(bounded)
        }
    }

    fun purgeCardsByIds(cardIds: Set<String>) {
        if (cardIds.isEmpty()) return
        applySyncedInsightCards(emptyList(), cardIds)
    }

    fun retainValidSessionCards(
        validSessionIds: Set<String>,
        onlyAmongCardIds: Set<String>? = null,
    ) {
        val updated = _uiState.value.insightCards.filter { card ->
            (onlyAmongCardIds != null && card.cardId !in onlyAmongCardIds) || card.sessionId in validSessionIds
        }
        if (updated.size != _uiState.value.insightCards.size) {
            _uiState.value = _uiState.value.copy(insightCards = updated)
            onInsightCardsChanged?.invoke(updated)
        }
    }

    /**
     * Tiered auto-gating handler (U5):
     * - SHADOW: log only, zero UI or Gateway auto-live side effect.
     * - ASSISTED: show lightweight non-intrusive expandable chip without hijacking active Cue.
     * - AUTO_LIVE: trigger auto_live Cue only when non-Owner speech signals a blind spot/objection
     *   and no manual rescue is currently loading.
     */
    suspend fun handleShadowOutcome(outcome: ShadowProcessingOutcome) {
        val ui = _uiState.value
        if (ui.session.status != SessionStatus.ACTIVE) return
        if (!outcome.gate.wouldTrigger) return
        // Suppress automatic triggers when acoustic decision identifies Owner speaking.
        if (outcome.decision.effectiveRole == SpeakerRole.OWNER) return

        when (ui.autoGateMode) {
            AutoGateMode.SHADOW -> Unit
            AutoGateMode.ASSISTED -> {
                _uiState.value = ui.copy(
                    assistedSuggestion = AssistedSuggestion(
                        utteranceId = outcome.utteranceId,
                        topicKey = outcome.gate.topicKey,
                        reason = outcome.gate.reason,
                        detectedAtMs = clockMs(),
                    ),
                )
            }
            AutoGateMode.AUTO_LIVE -> {
                // In v3 ambient mode, Gateway's AttentionRouter performs multi-intent triage directly.
                if (negotiatedProtocolVersion >= 3) return
                if (ui.cueSlot is CueSlotState.Loading) return
                val traceId = "tr_auto_${UUID.randomUUID().toString().take(8)}"
                gatewayClient.triggerAutoCue(
                    traceId = traceId,
                    triggerUtteranceId = outcome.utteranceId,
                    contextVersion = ui.session.contextVersion,
                    mode = "auto_live",
                )
            }
        }
    }

    suspend fun expandAssistedSuggestion() {
        val suggestion = _uiState.value.assistedSuggestion ?: return
        _uiState.value = _uiState.value.copy(
            assistedSuggestion = null,
            lastUtteranceId = suggestion.utteranceId,
        )
        triggerManualRescue()
    }

    /**
     * Records genuine UI presentation timing when Compose renders the active Cue card (P1-3).
     */
    suspend fun markCueRendered(cueId: String) {
        val renderedAt = clockMs()
        cueDao.markUiRendered(cueId, renderedAt)
    }

    suspend fun advanceTopicContext() {
        if (_uiState.value.session.status != SessionStatus.ACTIVE) return
        val activeSid: String?
        val nextVer: Int
        val newTopicEpoch: Int
        // B25 / R4-NB1: Re-read session snapshot INSIDE vadMutex so concurrent profile/pause updates are never clobbered!
        vadMutex.withLock {
            val current = _uiState.value.session
            if (current.status != SessionStatus.ACTIVE) return
            flushAndBoundaryResetVadLocked()
            activeSid = current.sessionId
            nextVer = current.contextVersion + 1
            activeTopicEpoch += 1
            newTopicEpoch = activeTopicEpoch
            val updated = current.copy(contextVersion = nextVer)
            interruptionSnapshot = interruptionSnapshot.copy(sessionState = updated)
            cueArbiter.advanceContextVersion(nextVer)
            _uiState.value = _uiState.value.copy(
                session = updated,
                cueSlot = cueArbiter.slotState,
                insightLoadingMessage = null,
                liveTranscriptLines = emptyList(),
                livePartialText = null,
            )
        }
        activeSid?.let { sid ->
            drainOrBufferVadAudio(sid, allowTransmit = asrReady)
        }
        // R2-P1-02: Serialize wire topic_epoch reset behind any active ACK-paced replay so
        // pre-reset buffered chunks never get reassigned to the new topic!
        if (asrReady && _uiState.value.connected && flushJob?.isActive != true && !pcmBuffer.isNotEmpty()) {
            handshakeWireTopicEpoch = newTopicEpoch
            handshakeWireContextVersion = nextVer
            gatewayClient.updateContextVersion(nextVer, resetTopic = true, topicEpoch = newTopicEpoch)
        }
        activeSid?.let { id ->
            sessionDao.getById(id)?.let { entity ->
                sessionDao.upsert(entity.copy(contextVersion = nextVer, topicEpoch = newTopicEpoch))
            }
        }
    }

    /**
     * Mid-session SellerProfile revision update (U4 / P0-03): updates active profile snapshot,
     * invalidates stale cues whether ACTIVE or PAUSED, and ensures the Gateway receives the new
     * revision immediately if connected or upon manual resume.
     */
    suspend fun onSellerProfileUpdated(updatedProfile: SellerProfile) {
        activeSellerProfile = updatedProfile
        val current = _uiState.value.session
        if (current.status == SessionStatus.ACTIVE || current.status == SessionStatus.PAUSED) {
            val nextVer = current.contextVersion + 1
            val updated = current.copy(contextVersion = nextVer)
            interruptionSnapshot = interruptionSnapshot.copy(sessionState = updated)
            cueArbiter.advanceContextVersion(nextVer)
            _uiState.value = _uiState.value.copy(
                session = updated,
                cueSlot = cueArbiter.slotState,
                insightLoadingMessage = null,
            )
            current.sessionId?.let { id ->
                sessionDao.getById(id)?.let { entity ->
                    sessionDao.upsert(entity.copy(contextVersion = nextVer))
                }
            }
            if (_uiState.value.connected) {
                gatewayClient.updateSellerProfile(updatedProfile)
                gatewayClient.updateContextVersion(nextVer, resetTopic = false)
                profileSyncPendingOnResume = false
            } else {
                profileSyncPendingOnResume = true
            }
        }
    }

    suspend fun pauseManual() {
        val updated = SessionLifecycleReducer.pauseManual(_uiState.value.session)
        interruptionSnapshot = interruptionSnapshot.copy(sessionState = updated)
        // Join cancelled audioJob before touching stateful VadSegmenter to eliminate computeDispatcher race (P0-10).
        val oldAudio = audioJob
        audioJob = null
        oldAudio?.cancelAndJoin()
        val sid = updated.sessionId
        if (sid != null) {
            drainOrBufferVadAudio(sid, allowTransmit = asrReady)
        } else {
            drainedVadAudioQueue.clear()
        }
        tickJob?.cancel()
        tickJob = null
        audioSource.stop()
        // Clear pending VAD frames without resetting ASR stream offset while socket stays open.
        vadMutex.withLock {
            vadSegmenter.clearPendingBuffers()
            playbackVadSegmenter.clearPendingBuffers()
        }
        _uiState.value = _uiState.value.copy(
            captureState = CapturePipelineState.STOPPED,
            powerMode = PowerMode.QUIET,
            micLevel = 0f,
            recoveredPausedSessionId = null,
            willAutoResumeOnClear = false,
        )
        persistSessionState(updated)
    }

    suspend fun onInterruptionSignal(signal: AudioInterruptionSignal) {
        val nextSnap = AudioInterruptionStateMachine.reduce(interruptionSnapshot, signal)
        interruptionSnapshot = nextSnap
        if (nextSnap.sessionState.status == SessionStatus.PAUSED &&
            nextSnap.sessionState.pauseReason == PauseReason.SYSTEM_INTERRUPTED
        ) {
            val oldAudio = audioJob
            audioJob = null
            oldAudio?.cancelAndJoin()
            val sid = nextSnap.sessionState.sessionId
            if (sid != null) {
                drainOrBufferVadAudio(sid, allowTransmit = asrReady)
            } else {
                drainedVadAudioQueue.clear()
            }
            tickJob?.cancel()
            tickJob = null
            audioSource.stop()
            vadMutex.withLock {
                vadSegmenter.clearPendingBuffers()
                playbackVadSegmenter.clearPendingBuffers()
            }
            _uiState.value = _uiState.value.copy(
                captureState = CapturePipelineState.SILENCED,
                powerMode = PowerMode.QUIET,
            )
        }
        persistSessionState(nextSnap.sessionState)
    }

    suspend fun resumeManual(scope: CoroutineScope): Boolean {
        // Respect ADR-0001 / P1-3: refuse resuming while system preemption is still active.
        if (!interruptionSnapshot.canManuallyResume) {
            _uiState.value = _uiState.value.copy(canManuallyResume = false)
            return false
        }
        val existingSid = _uiState.value.session.sessionId
        if (existingSid != null && canConnectSessionToGateway?.invoke(existingSid) == false) {
            _uiState.value = _uiState.value.copy(
                lastError = "endpoint_changed: 当前会话录自原网关，请切回原网关或结束会话后开启新会话",
            )
            return false
        }
        activeRuntimeScope = scope
        val updated = SessionLifecycleReducer.resumeManual(_uiState.value.session)
        interruptionSnapshot = interruptionSnapshot.copy(sessionState = updated)
        persistSessionState(updated)
        val sid = updated.sessionId ?: return false
        if (updated.status == SessionStatus.ACTIVE) {
            if (_uiState.value.recoveredPausedSessionId != null || _uiState.value.willAutoResumeOnClear) {
                _uiState.value = _uiState.value.copy(
                    recoveredPausedSessionId = null,
                    willAutoResumeOnClear = false,
                )
            }
            // Expire any card that aged out while paused and re-arm arbiter timer if still active (P1-02).
            runArbiterTickOnce()
            ensureArbiterTickIfNeeded(scope)
            if (needsReconnectOnResume || !_uiState.value.connected) {
                needsReconnectOnResume = false
                profileSyncPendingOnResume = false
                openScopedConnection(scope, sid, updated.contextVersion)
            } else if (profileSyncPendingOnResume) {
                profileSyncPendingOnResume = false
                gatewayClient.updateSellerProfile(activeSellerProfile)
                gatewayClient.updateContextVersion(updated.contextVersion, resetTopic = false)
            }
            startAudioPump(scope, sid)
            return true
        }
        return false
    }

    suspend fun endSession() {
        // Enter terminal closing state BEFORE cancellation and flushing to suppress new reconnects (P1-04).
        isEndingSession = true
        terminalDrainMode = true
        sessionInstanceToken += 1L
        val oldReconnect = reconnectJob
        reconnectJob = null
        oldReconnect?.cancelAndJoin()
        val oldAudio = audioJob
        val ownedAudioPump = oldAudio != null
        audioJob = null
        // Stop audioSource before joining audioJob so blocking capture flows exit cleanly (P0-10).
        if (ownedAudioPump) {
            audioSource.stop()
        }
        oldAudio?.cancelAndJoin()

        val sid = _uiState.value.session.sessionId
        var finalizationError: String? = null
        val spoolPendingForTerminalDrain = asrReady && (flushJob?.isActive == true || pcmBuffer.isNotEmpty())

        // First drain any SpeechEvent.Audio already produced by NonCancellable VAD compute before flush (P0-10).
        if (sid != null) {
            val drainedFailedMs = drainOrBufferVadAudio(
                sid,
                allowTransmit = asrReady && !spoolPendingForTerminalDrain,
                countFailureAsMissing = !spoolPendingForTerminalDrain,
            )
            if (drainedFailedMs > 0L) {
                failedTrailingAudioMs += drainedFailedMs
                finalizationError = "incomplete_finalization: trailing audio could not be transmitted"
            }
        } else {
            drainedVadAudioQueue.clear()
        }

        val trailingEvents = vadMutex.withLock {
            vadSegmenter.flushStreaming() + playbackVadSegmenter.flushStreaming()
        }
        if (trailingEvents.isNotEmpty() && sid != null) {
            for (ev in trailingEvents) {
                when (ev) {
                    is SpeechEvent.Audio -> {
                        if (ev.track == AudioTrackKind.PLAYBACK && !shouldCapturePlaybackTrack()) {
                            continue
                        }
                        val seq = ++nextAudioSeq
                        if (spoolPendingForTerminalDrain) {
                            // R2-P1-03: Enqueue trailing audio behind pending spool in strict sequence order!
                            pcmBuffer.enqueue(
                                chunk = ev.pcm16,
                                captureStartMs = ev.startMs,
                                captureEndMs = ev.endMs,
                                audioSeq = seq,
                                track = ev.track,
                                topicEpoch = activeTopicEpoch,
                                contextVersion = _uiState.value.session.contextVersion,
                                ambientEnabled = _uiState.value.ambientAutoEnabled,
                                ambientGeneration = activeAmbientGeneration,
                                bufferedAtClockMs = ageClockMs(),
                            )
                        } else {
                            val sent = if (asrReady) {
                                transmitAudioChunk(
                                    sessionId = sid,
                                    pcm16 = ev.pcm16,
                                    captureStartMs = ev.startMs,
                                    captureEndMs = ev.endMs,
                                    sampleRateHz = ev.sampleRateHz,
                                    audioSeq = seq,
                                    track = ev.track,
                                    topicEpoch = activeTopicEpoch,
                                    contextVersion = _uiState.value.session.contextVersion,
                                    ambientEnabled = _uiState.value.ambientAutoEnabled,
                                    ambientGeneration = activeAmbientGeneration,
                                )
                            } else {
                                false
                            }
                            if (!sent) {
                                activeSpanDeliveredFully = false
                                val bytesPerMs = maxOf((ev.sampleRateHz * 2L) / 1000L, 1L)
                                failedTrailingAudioMs += ev.pcm16.size.toLong() / bytesPerMs
                                finalizationError = "incomplete_finalization: trailing audio could not be transmitted"
                            }
                        }
                    }
                    is SpeechEvent.Ended -> {
                        activeSpanStreamStartMs = null
                        activeSpanDeliveredFully = true
                    }
                    is SpeechEvent.Started -> Unit
                }
            }
        }
        vadMutex.withLock {
            vadSegmenter.reset()
            playbackVadSegmenter.reset()
        }

        // R2-P1-03: Bounded terminal drain of any in-progress ACK-paced replay before sending session_end!
        if (sid != null && asrReady && (flushJob?.isActive == true || pcmBuffer.isNotEmpty())) {
            val activeFlush = flushJob
            if (activeFlush != null && activeFlush.isActive) {
                withTimeoutOrNull(endSessionFlushTimeoutMs) {
                    activeFlush.join()
                }
            } else if (pcmBuffer.isNotEmpty()) {
                val scope = activeRuntimeScope
                if (scope != null) {
                    val gen = activeConnectionGeneration
                    val tok = sessionInstanceToken
                    withTimeoutOrNull(endSessionFlushTimeoutMs) {
                        flushBufferedAudio(scope, sid, gen, tok)
                    }
                }
            }
        }
        terminalDrainMode = false
        val oldFlush = flushJob
        flushJob = null
        oldFlush?.cancelAndJoin()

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
        }
        sessionEndedSignal = null

        activeConnectionGeneration = 0L
        asrReady = false
        gatewayClient.disconnect()
        eventsJob?.cancel()
        eventsJob = null
        tickJob?.cancel()
        tickJob = null
        ambientSnoozeJob?.cancel()
        ambientSnoozeJob = null

        // Settle final delivery accounting AFTER transport has disconnected so disconnect-time moves never distort totals (P1-05C).
        val evictedMsThisSession = (pcmBuffer.evictedAudioMs - sessionEvictedMsStart).coerceAtLeast(0L)
        val unsentMs = pcmBuffer.bufferedBytes / 32L
        val captureDroppedFrames = (audioSource.droppedFrameCount - sessionDroppedFramesStart).coerceAtLeast(0L)
        val captureDroppedMs = captureDroppedFrames * 32L
        foldRemainingOverflowRangesIntoConfirmed()
        val outstandingEvictedUnackedMs = confirmedEvictedUnackedMs + evictedUnackedSeqs.values.sum()
        val unackedTailMs = if (negotiatedProtocolVersion >= 2 && lastAckedSeq < nextAudioSeq) {
            unackedAudio.filter { it.audioSeq > lastAckedSeq }.sumOf { it.pcm16.size.toLong() } / 32L
        } else {
            0L
        }
        val missingMs = evictedMsThisSession +
            unsentMs +
            outstandingEvictedUnackedMs +
            gatewayGapMissingMs +
            captureDroppedMs +
            failedTrailingAudioMs +
            unackedTailMs
        if ((missingMs > 0L || pcmBuffer.droppedChunks > sessionDroppedChunksStart || gatewayAudioGapCount > 0) &&
            finalizationError == null
        ) {
            finalizationError = "incomplete_finalization: audio was dropped or unsent during session"
        }
        val deliveryStatus = if (finalizationError != null || missingMs > 0L || gatewayAudioGapCount > 0) {
            "INCOMPLETE"
        } else {
            "COMPLETE"
        }

        pcmBuffer.clear()
        unackedAudio.clear()
        evictedUnackedSeqs.clear()
        reportedGapTracker.clear()
        chunkDurationBySeq.clear()
        drainedVadAudioQueue.clear()
        cueArbiter.resetForNewSession()

        val ended = SessionLifecycleReducer.end(_uiState.value.session)
        interruptionSnapshot = interruptionSnapshot.copy(sessionState = ended)
        persistSessionState(
            state = ended,
            endedAtMs = clockMs(),
            deliveryStatus = deliveryStatus,
            lastCapturedSeq = nextAudioSeq,
            lastAckedSeq = lastAckedSeq,
            missingAudioMs = missingMs,
            finalizationReason = finalizationError ?: "ok",
        )
        val restoredAmbientAuto = userPreferredAmbientAuto
        val restoredAutoGate = if (_uiState.value.ambientSnoozeUntilMs != null) {
            if (restoredAmbientAuto) AutoGateMode.AUTO_LIVE else AutoGateMode.SHADOW
        } else {
            _uiState.value.autoGateMode
        }
        _uiState.value = _uiState.value.copy(
            cueSlot = CueSlotState.Idle,
            captureState = CapturePipelineState.STOPPED,
            transportState = TransportLinkState.OFFLINE,
            powerMode = PowerMode.QUIET,
            connected = false,
            reconnecting = false,
            bufferedAudioBytes = 0,
            diskSpoolBytes = 0L,
            willAutoResumeOnClear = false,
            recoveredPausedSessionId = null,
            ambientAutoEnabled = restoredAmbientAuto,
            autoGateMode = restoredAutoGate,
            ambientSnoozeUntilMs = null,
            insightLoadingMessage = null,
            lastError = finalizationError ?: _uiState.value.lastError,
        )
    }

    private fun shouldCapturePlaybackTrack(): Boolean =
        preferredProtocolVersion >= 3 && (!asrReady || negotiatedProtocolVersion >= 3)

    private suspend fun drainOrBufferVadAudio(
        sessionId: String,
        allowTransmit: Boolean,
        countFailureAsMissing: Boolean = false,
    ): Long {
        var failedMs = 0L
        while (true) {
            val stamped = drainedVadAudioQueue.poll() ?: break
            val ev = stamped.event
            if (ev.track == AudioTrackKind.PLAYBACK && !shouldCapturePlaybackTrack()) {
                continue
            }
            val seq = ++nextAudioSeq
            val chunkTopic = stamped.topicEpoch
            val chunkCtx = stamped.contextVersion
            val chunkAmbient = stamped.ambientEnabled
            val chunkAmbientGen = stamped.ambientGeneration
            val canTransmitNow = allowTransmit && (countFailureAsMissing || flushJob?.isActive != true)
            val sent = if (canTransmitNow) {
                transmitAudioChunk(
                    sessionId = sessionId,
                    pcm16 = ev.pcm16,
                    captureStartMs = ev.startMs,
                    captureEndMs = ev.endMs,
                    sampleRateHz = ev.sampleRateHz,
                    audioSeq = seq,
                    track = ev.track,
                    topicEpoch = chunkTopic,
                    contextVersion = chunkCtx,
                    ambientEnabled = chunkAmbient,
                    ambientGeneration = chunkAmbientGen,
                )
            } else {
                false
            }
            if (!sent) {
                activeSpanDeliveredFully = false
                if (countFailureAsMissing) {
                    val bytesPerMs = maxOf((ev.sampleRateHz * 2L) / 1000L, 1L)
                    failedMs += ev.pcm16.size.toLong() / bytesPerMs
                } else {
                    pcmBuffer.enqueue(
                        chunk = ev.pcm16,
                        captureStartMs = ev.startMs,
                        captureEndMs = ev.endMs,
                        audioSeq = seq,
                        track = ev.track,
                        topicEpoch = chunkTopic,
                        contextVersion = chunkCtx,
                        ambientEnabled = chunkAmbient,
                        ambientGeneration = chunkAmbientGen,
                        bufferedAtClockMs = ageClockMs(),
                    )
                    _uiState.value = _uiState.value.copy(
                        bufferedAudioBytes = pcmBuffer.bufferedBytes,
                        diskSpoolBytes = pcmBuffer.diskSpoolBytes,
                    )
                }
            }
        }
        return failedMs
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

    /**
     * R8-P1-1: Cleanly tears down the active WebSocket transport on endpoint switch while updating
     * controller state (`connected=false`, `asrReady=false`, `needsReconnectOnResume=true`) and
     * re-queuing unacknowledged audio so switching back to the originating endpoint and resuming
     * immediately opens a fresh connection instead of recording into a closed socket!
     */
    private fun reconcileCumulativeAck(ackedSeq: Long) {
        if (ackedSeq <= lastAckedSeq) return
        lastAckedSeq = ackedSeq
        while (unackedAudio.isNotEmpty() && unackedAudio.first().audioSeq <= lastAckedSeq) {
            unackedAudio.removeFirst()
        }
        val iter = evictedUnackedSeqs.entries.iterator()
        while (iter.hasNext()) {
            if (iter.next().key <= lastAckedSeq) {
                iter.remove()
            }
        }
        // R2-P2-01: Partially or fully reconcile bounded overflow ranges against cumulative ACK!
        while (overflowEvictedRanges.isNotEmpty()) {
            val (range, ms) = overflowEvictedRanges.first()
            when {
                range.last <= lastAckedSeq -> overflowEvictedRanges.removeFirst()
                range.first <= lastAckedSeq -> {
                    val totalSpan = (range.last - range.first + 1L).coerceAtLeast(1L)
                    val remainingSpan = (range.last - lastAckedSeq).coerceAtLeast(0L)
                    val remainingMs = (ms * remainingSpan) / totalSpan
                    overflowEvictedRanges.removeFirst()
                    if (remainingSpan > 0L && remainingMs > 0L) {
                        overflowEvictedRanges.addFirst((lastAckedSeq + 1L)..range.last to remainingMs)
                    }
                    break
                }
                else -> break
            }
        }
        ackAdvanceChannel.trySend(Unit)
    }

    private fun foldRemainingOverflowRangesIntoConfirmed() {
        while (overflowEvictedRanges.isNotEmpty()) {
            confirmedEvictedUnackedMs += overflowEvictedRanges.removeFirst().second
        }
    }

    /**
     * R2-P1-01: Centralized connection retirement that cancels in-flight replay, folds evicted unacked
     * entries, and prepends unacknowledged v2+ audio back into pcmBuffer so replacement connections
     * never inherit stale unacked windows!
     */
    private fun retireConnectionAndRequeueUnacked(cancelFlush: Boolean = true) {
        if (cancelFlush) {
            flushJob?.cancel()
            flushJob = null
        }
        asrReady = false
        foldRemainingOverflowRangesIntoConfirmed()
        if (evictedUnackedSeqs.isNotEmpty()) {
            confirmedEvictedUnackedMs += evictedUnackedSeqs.values.sum()
            evictedUnackedSeqs.clear()
        }
        if (negotiatedProtocolVersion >= 2 && unackedAudio.isNotEmpty()) {
            val toReplay = unackedAudio.toList().asReversed()
            unackedAudio.clear()
            for (chunk in toReplay) {
                pcmBuffer.prepend(chunk)
            }
        }
    }

    fun disconnectTransportForEndpointSwitch() {
        reconnectJob?.cancel()
        reconnectJob = null
        eventsJob?.cancel()
        eventsJob = null
        activeConnectionGeneration = -1L
        needsReconnectOnResume = true
        gatewayClient.disconnect()
        retireConnectionAndRequeueUnacked(cancelFlush = true)
        _uiState.value = _uiState.value.copy(
            connected = false,
            reconnecting = false,
            bufferedAudioBytes = pcmBuffer.bufferedBytes,
            diskSpoolBytes = pcmBuffer.diskSpoolBytes,
            insightLoadingMessage = null,
            transportState = TransportLinkState.OFFLINE,
        )
    }

    private suspend fun openScopedConnection(
        scope: CoroutineScope,
        sessionId: String,
        contextVersion: Int,
    ) {
        val capturedToken = sessionInstanceToken
        eventsJob?.cancel()
        eventsJob = null
        retireConnectionAndRequeueUnacked(cancelFlush = true)
        // Advance monotonic per-track session timeline bases before resetting connection-relative offsets (P1-4 / N01 / N02).
        sessionTimelineBaseMs += connectionTransmittedStreamMs
        playbackSessionTimelineBaseMs += playbackConnectionTransmittedStreamMs
        connectionTransmittedStreamMs = 0L
        playbackConnectionTransmittedStreamMs = 0L
        transmittedIntervals.clear()
        playbackTransmittedIntervals.clear()
        lastCaptureEndMs = null
        if (canConnectSessionToGateway?.invoke(sessionId) == false) {
            _uiState.value = _uiState.value.copy(
                connected = false,
                reconnecting = false,
                transportState = TransportLinkState.OFFLINE,
                lastError = "endpoint_changed: 网关地址已切换，已阻止向新网关上传原会话记录",
            )
            return
        }
        streamEpoch += 1
        asrReady = false
        negotiatedServerCapabilities = emptySet()
        onSessionReset?.invoke()

        // B05 / B16 / B18: If offline buffer still holds pre-reset PCM chunks, open at that originating topic_epoch
        // so flushBufferedAudio can replay the exact reset_topic boundary in chronological order without contamination!
        val snapshotTopicEpoch = activeTopicEpoch
        val snapshotPreferredProto = preferredProtocolVersion
        val minBufferedTopic = pcmBuffer.minTopicMetadata()
        val hasPreResetBufferedAudio = minBufferedTopic != null && minBufferedTopic.first < snapshotTopicEpoch
        val startTopicEpoch = if (hasPreResetBufferedAudio) minBufferedTopic!!.first else snapshotTopicEpoch
        val startContextVersion = if (hasPreResetBufferedAudio) minBufferedTopic!!.second else contextVersion
        val recentFinals = if (hasPreResetBufferedAudio) {
            emptyList()
        } else {
            utteranceDao.listForSession(sessionId)
                .filter { u ->
                    u.isFinal &&
                        u.topicEpoch == snapshotTopicEpoch &&
                        (snapshotPreferredProto >= 3 || (u.track != "playback" && !u.speakerRole.equals("MEDIA", ignoreCase = true)))
                }
                .takeLast(8)
        }
        val voiceprintPair = if (snapshotPreferredProto >= 3) {
            ownerVoiceprintProvider?.invoke()
        } else {
            null
        }
        // Re-verify session identity, ACTIVE lifecycle, AND session-origin endpoint guard after suspension (P1-04 / R7-P1-1).
        if (sessionInstanceToken != capturedToken ||
            _uiState.value.session.sessionId != sessionId ||
            _uiState.value.session.status != SessionStatus.ACTIVE
        ) {
            return
        }
        if (canConnectSessionToGateway?.invoke(sessionId) == false) {
            _uiState.value = _uiState.value.copy(
                connected = false,
                reconnecting = false,
                transportState = TransportLinkState.OFFLINE,
                lastError = "endpoint_changed: 网关地址已切换，已阻止向新网关上传原会话记录",
            )
            return
        }
        val firstBuffered = pcmBuffer.peekFirst()
        val startAmbient = firstBuffered?.ambientEnabled ?: _uiState.value.ambientAutoEnabled
        val startAmbientGen = firstBuffered?.ambientGeneration ?: activeAmbientGeneration
        handshakeWireTopicEpoch = startTopicEpoch
        handshakeWireContextVersion = startContextVersion
        handshakeWireAmbientEnabled = startAmbient
        handshakeWireAmbientGen = startAmbientGen
        val snapshotProfile = activeSellerProfile
        connectedProfileRevision = snapshotProfile.profileRevision
        val expectedVid = getSessionExpectedVaultId?.invoke(sessionId)?.trim()?.takeIf { it.isNotEmpty() }
        val pinnedWsUrl = getSessionPinnedWsUrl?.invoke(sessionId)?.trim()?.takeIf { it.isNotEmpty() }
        val handle: GatewayConnectionHandle = if (voiceprintPair != null) {
            gatewayClient.connectV3(
                sessionId = sessionId,
                sellerProfile = snapshotProfile,
                contextVersion = startContextVersion,
                streamEpoch = streamEpoch,
                recentUtterances = recentFinals,
                profileRevision = snapshotProfile.profileRevision,
                protocolVersion = snapshotPreferredProto,
                topicEpoch = startTopicEpoch,
                ambientAuto = startAmbient,
                expectedVaultId = expectedVid,
                overrideWsUrl = pinnedWsUrl,
                ownerVoiceprint = voiceprintPair.first,
                ownerVoiceprintModel = voiceprintPair.second,
            )
        } else {
            gatewayClient.connectV3(
                sessionId = sessionId,
                sellerProfile = snapshotProfile,
                contextVersion = startContextVersion,
                streamEpoch = streamEpoch,
                recentUtterances = recentFinals,
                profileRevision = snapshotProfile.profileRevision,
                protocolVersion = snapshotPreferredProto,
                topicEpoch = startTopicEpoch,
                ambientAuto = startAmbient,
                expectedVaultId = expectedVid,
                overrideWsUrl = pinnedWsUrl,
            )
        }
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

    private suspend fun resetTransientSessionState() {
        val oldReconnect = reconnectJob
        reconnectJob = null
        oldReconnect?.cancelAndJoin()
        val oldFlush = flushJob
        flushJob = null
        oldFlush?.cancelAndJoin()
        val oldAudio = audioJob
        val ownedAudioPump = oldAudio != null
        audioJob = null
        if (ownedAudioPump) {
            audioSource.stop()
        }
        oldAudio?.cancelAndJoin()
        eventsJob?.cancel()
        eventsJob = null
        tickJob?.cancel()
        tickJob = null
        ambientSnoozeJob?.cancel()
        ambientSnoozeJob = null
        activeConnectionGeneration = 0L
        connectionTransmittedStreamMs = 0L
        playbackConnectionTransmittedStreamMs = 0L
        sessionTimelineBaseMs = 0L
        playbackSessionTimelineBaseMs = 0L
        activeSpanStreamStartMs = null
        activeSpanDeliveredFully = true
        profileSyncPendingOnResume = false
        connectedProfileRevision = 1
        isEndingSession = false
        terminalDrainMode = false
        asrReady = false
        gatewayClient.disconnect()
        vadMutex.withLock {
            vadSegmenter.reset()
            playbackVadSegmenter.reset()
        }
        cueArbiter.resetForNewSession()
        pcmBuffer.clear()
        unackedAudio.clear()
        evictedUnackedSeqs.clear()
        reportedGapTracker.clear()
        chunkDurationBySeq.clear()
        drainedVadAudioQueue.clear()
        sessionDroppedChunksStart = pcmBuffer.droppedChunks
        sessionEvictedMsStart = pcmBuffer.evictedAudioMs
        streamEpoch = 0
        activeTopicEpoch = 1
        handshakeWireTopicEpoch = 1
        handshakeWireContextVersion = 1
        activeAmbientGeneration = 1
        handshakeWireAmbientEnabled = true
        handshakeWireAmbientGen = 1
        preferredProtocolVersion = 3
        negotiatedProtocolVersion = 1
        negotiatedServerCapabilities = emptySet()
        activeManualTraceIds.clear()
        nextAudioSeq = 0L
        lastAckedSeq = 0L
        gatewayAudioGapCount = 0
        gatewayGapMissingMs = 0L
        failedTrailingAudioMs = 0L
        confirmedEvictedUnackedMs = 0L
        overflowEvictedRanges.clear()
        backoffPolicy.reset()
        telemetryByTrace.clear()
        utteranceTelemetryById.clear()
        pendingAsrFinalByUtterance.clear()
        transmittedIntervals.clear()
        playbackTransmittedIntervals.clear()
        lastCaptureEndMs = null
        lastMicLevelEmitMs = 0L
        uploadedAudioChunkCount = 0L
        needsReconnectOnResume = false
        sessionEndedSignal = null
        onSessionReset?.invoke()
    }

    /**
     * Demand-driven arbiter tick loop (U2): only schedules ticks while a Cue is actively Loading
     * or Showing so Idle/Paused sessions burn zero timer wakeups.
     */
    private fun ensureArbiterTickIfNeeded(scope: CoroutineScope) {
        if (tickIntervalMs <= 0L) return
        if (cueArbiter.slotState == CueSlotState.Idle || _uiState.value.session.status != SessionStatus.ACTIVE) {
            tickJob?.cancel()
            tickJob = null
            return
        }
        if (tickJob?.isActive == true) return
        tickJob = scope.launch {
            while (isActive &&
                cueArbiter.slotState != CueSlotState.Idle &&
                _uiState.value.session.status == SessionStatus.ACTIVE
            ) {
                delay(tickIntervalMs)
                runArbiterTickOnce()
            }
            tickJob = null
        }
    }

    private fun updatePowerMode(nowMs: Long, speechDetected: Boolean) {
        if (speechDetected) {
            lastSpeechActivityMs = nowMs
            if (_uiState.value.powerMode != PowerMode.ACTIVE_SPEECH) {
                _uiState.value = _uiState.value.copy(powerMode = PowerMode.ACTIVE_SPEECH)
            }
            return
        }
        val silentMs = (nowMs - lastSpeechActivityMs).coerceAtLeast(0L)
        val target = when {
            silentMs >= longIdlePowerThresholdMs -> PowerMode.LONG_IDLE
            silentMs >= quietPowerThresholdMs -> PowerMode.QUIET
            else -> _uiState.value.powerMode
        }
        if (target != _uiState.value.powerMode) {
            _uiState.value = _uiState.value.copy(powerMode = target)
        }
    }

    private fun startAudioPump(scope: CoroutineScope, sessionId: String) {
        audioJob?.cancel()
        _uiState.value = _uiState.value.copy(captureState = CapturePipelineState.CAPTURING)
        audioJob = scope.launch(start = CoroutineStart.UNDISPATCHED) {
            audioSource.capture(AudioCaptureConfig()).collect { frame ->
                if (_uiState.value.session.status != SessionStatus.ACTIVE) return@collect
                if (frame.track == AudioTrackKind.PLAYBACK && !shouldCapturePlaybackTrack()) return@collect
                // Atomic handoff: serialize VAD with topic/mute transitions under vadMutex and stamp provenance
                // onto each emitted Audio chunk immediately inside NonCancellable (P0-10 / B25 / B26).
                val (events, frameLevel) = vadMutex.withLock {
                    withContext(computeDispatcher + NonCancellable) {
                        val targetVad = if (frame.track == AudioTrackKind.PLAYBACK) playbackVadSegmenter else vadSegmenter
                        val emitted = targetVad.feedStreaming(frame)
                        val stampTopic = activeTopicEpoch
                        val stampCtx = _uiState.value.session.contextVersion
                        val stampAmbient = _uiState.value.ambientAutoEnabled
                        val stampAmbientGen = activeAmbientGeneration
                        for (ev in emitted) {
                            if (ev is SpeechEvent.Audio) {
                                drainedVadAudioQueue.add(
                                    StampedVadAudio(
                                        event = ev,
                                        topicEpoch = stampTopic,
                                        contextVersion = stampCtx,
                                        ambientEnabled = stampAmbient,
                                        ambientGeneration = stampAmbientGen,
                                    ),
                                )
                            }
                        }
                        emitted to computeNormalizedMicLevel(frame.pcm16)
                    }
                }
                val nowFrameMs = clockMs()
                val dropped = audioSource.droppedFrameCount
                if (dropped != _uiState.value.droppedAudioFrames || (nowFrameMs - lastMicLevelEmitMs) >= 120L) {
                    lastMicLevelEmitMs = nowFrameMs
                    _uiState.value = _uiState.value.copy(
                        droppedAudioFrames = dropped,
                        micLevel = frameLevel,
                    )
                }
                updatePowerMode(nowFrameMs, speechDetected = events.isNotEmpty())
                for (ev in events) {
                    when (ev) {
                        is SpeechEvent.Started -> {
                            activeSpanStreamStartMs = connectionTransmittedStreamMs
                            activeSpanDeliveredFully = true
                        }
                        is SpeechEvent.Audio -> {
                            drainOrBufferVadAudio(sessionId, allowTransmit = asrReady)
                        }
                        is SpeechEvent.Ended -> {
                            activeSpanStreamStartMs = null
                            activeSpanDeliveredFully = true
                        }
                    }
                }
            }
        }
    }

    /**
     * Transmits an incremental PCM chunk over the active ASR stream, feeds the aligned PCM slice
     * immediately to speaker attribution (P1-06), and accounts for unacked window evictions (P0-07).
     */
    private suspend fun transmitAudioChunk(
        sessionId: String,
        pcm16: ByteArray,
        captureStartMs: Long,
        captureEndMs: Long,
        sampleRateHz: Int = 16000,
        audioSeq: Long = 0L,
        track: AudioTrackKind = AudioTrackKind.MIC,
        topicEpoch: Int = activeTopicEpoch,
        contextVersion: Int = _uiState.value.session.contextVersion,
        ambientEnabled: Boolean = _uiState.value.ambientAutoEnabled,
        ambientGeneration: Int = activeAmbientGeneration,
        isBackfill: Boolean = false,
        bufferedAtClockMs: Long = 0L,
    ): Boolean {
        val effectivePcm = if (track == AudioTrackKind.PLAYBACK && negotiatedProtocolVersion < 3) {
            // Never mix pre-downgrade buffered playback audio into a legacy v2 mic-only ASR stream (B07).
            ByteArray(2)
        } else {
            pcm16
        }
        val sent = when {
            negotiatedProtocolVersion >= 3 && audioSeq > 0L && isBackfill ->
                gatewayClient.sendDualTrackAudio(
                    streamEpoch = streamEpoch,
                    audioSeq = audioSeq,
                    pcm16 = effectivePcm,
                    track = track,
                    captureWallMs = captureEndMs,
                    isBackfill = true,
                )
            negotiatedProtocolVersion >= 3 && audioSeq > 0L ->
                gatewayClient.sendDualTrackAudio(streamEpoch, audioSeq, effectivePcm, track, captureEndMs)
            negotiatedProtocolVersion >= 2 && audioSeq > 0L ->
                gatewayClient.sendSequencedAudio(streamEpoch, audioSeq, effectivePcm)
            else ->
                gatewayClient.sendAudio(effectivePcm)
        }
        if (!sent) return false
        val bytesPerMs = maxOf((sampleRateHz * 2L) / 1000L, 1L)
        val durationMs = effectivePcm.size.toLong() / bytesPerMs
        if (audioSeq > 0L) {
            chunkDurationBySeq[audioSeq] = durationMs
        }
        if (negotiatedProtocolVersion >= 2 && audioSeq > 0L) {
            val stampClockMs = if (bufferedAtClockMs > 0L) bufferedAtClockMs else ageClockMs()
            unackedAudio.addLast(
                BufferedAudioChunk(
                    pcm16 = effectivePcm,
                    captureStartMs = captureStartMs,
                    captureEndMs = captureEndMs,
                    audioSeq = audioSeq,
                    track = track,
                    topicEpoch = topicEpoch,
                    contextVersion = contextVersion,
                    ambientEnabled = ambientEnabled,
                    ambientGeneration = ambientGeneration,
                    bufferedAtClockMs = stampClockMs,
                ),
            )
            while (unackedAudio.size > 128) {
                val evicted = unackedAudio.removeFirst()
                // Track as POTENTIAL replay loss until ACK reconciles or connection disconnects (P1-R2-01).
                evictedUnackedSeqs[evicted.audioSeq] = evicted.pcm16.size.toLong() / bytesPerMs
                while (evictedUnackedSeqs.size > MAX_EVICTED_UNACKED_SEQS) {
                    val eldestKey = evictedUnackedSeqs.keys.first()
                    val foldedMs = evictedUnackedSeqs.remove(eldestKey) ?: 0L
                    if (overflowEvictedRanges.isNotEmpty() &&
                        overflowEvictedRanges.last().first.last + 1L == eldestKey
                    ) {
                        val last = overflowEvictedRanges.removeLast()
                        overflowEvictedRanges.addLast(last.first.first..eldestKey to (last.second + foldedMs))
                    } else {
                        overflowEvictedRanges.addLast(eldestKey..eldestKey to foldedMs)
                        while (overflowEvictedRanges.size > MAX_OVERFLOW_EVICTED_RANGES) {
                            val oldest = overflowEvictedRanges.removeFirst()
                            val second = overflowEvictedRanges.removeFirst()
                            overflowEvictedRanges.addFirst(
                                minOf(oldest.first.first, second.first.first)..maxOf(oldest.first.last, second.first.last) to
                                    (oldest.second + second.second),
                            )
                        }
                    }
                }
            }
        }
        val streamStart: Long
        val streamEnd: Long
        if (track == AudioTrackKind.PLAYBACK) {
            streamStart = playbackConnectionTransmittedStreamMs
            streamEnd = streamStart + durationMs
            playbackConnectionTransmittedStreamMs = streamEnd
            playbackTransmittedIntervals.addLast(TransmittedInterval(streamStart, streamEnd, captureEndMs))
            while (playbackTransmittedIntervals.size > 128) {
                playbackTransmittedIntervals.removeFirst()
            }
        } else {
            streamStart = connectionTransmittedStreamMs
            streamEnd = streamStart + durationMs
            connectionTransmittedStreamMs = streamEnd
            lastCaptureEndMs = captureEndMs
            transmittedIntervals.addLast(TransmittedInterval(streamStart, streamEnd, captureEndMs))
            while (transmittedIntervals.size > 128) {
                transmittedIntervals.removeFirst()
            }
        }
        uploadedAudioChunkCount += 1L
        _uiState.value = _uiState.value.copy(uploadedAudioChunks = uploadedAudioChunkCount)
        // Record transmitted chunk immediately with audioSeq so AudioGap can reconcile offsets (P1-06).
        onSpeechSegmentCaptured?.invoke(
            sessionId,
            SpeechSegment(
                segmentId = "chunk_${audioSeq}_$streamStart",
                pcm16 = effectivePcm,
                startMs = captureStartMs,
                endMs = captureEndMs,
                streamStartMs = streamStart,
                streamEndMs = streamEnd,
                sampleRateHz = sampleRateHz,
                audioSeq = audioSeq,
                track = track,
            ),
        )
        return true
    }

    private suspend fun transmitSegment(
        sessionId: String,
        segment: SpeechSegment,
        audioSeq: Long = 0L,
        topicEpoch: Int = activeTopicEpoch,
        contextVersion: Int = _uiState.value.session.contextVersion,
        ambientEnabled: Boolean = _uiState.value.ambientAutoEnabled,
        ambientGeneration: Int = activeAmbientGeneration,
        isBackfill: Boolean = false,
        bufferedAtClockMs: Long = 0L,
    ): Boolean = transmitAudioChunk(
        sessionId = sessionId,
        pcm16 = segment.pcm16,
        captureStartMs = segment.startMs,
        captureEndMs = segment.endMs,
        sampleRateHz = segment.sampleRateHz,
        audioSeq = audioSeq,
        track = segment.track,
        topicEpoch = topicEpoch,
        contextVersion = contextVersion,
        ambientEnabled = ambientEnabled,
        ambientGeneration = ambientGeneration,
        isBackfill = isBackfill,
        bufferedAtClockMs = bufferedAtClockMs,
    )

    private fun lookupCaptureEndMs(streamStartMs: Long, streamEndMs: Long, track: String = "mic"): Long? {
        val targetIntervals = if (track == "playback") playbackTransmittedIntervals else transmittedIntervals
        for (interval in targetIntervals.asReversed()) {
            if (interval.streamEndMs >= streamStartMs && interval.streamStartMs <= streamEndMs) {
                return interval.captureEndMs
            }
        }
        return if (track == "playback") null else lastCaptureEndMs
    }

    private suspend fun flushBufferedAudio(
        scope: CoroutineScope,
        sessionId: String,
        capturedGeneration: Long,
        capturedToken: Long,
    ) {
        var flushFailed = false
        while (pcmBuffer.isNotEmpty()) {
            if (!asrReady ||
                activeConnectionGeneration != capturedGeneration ||
                (!terminalDrainMode && (isEndingSession || sessionInstanceToken != capturedToken))
            ) {
                return
            }
            if (negotiatedProtocolVersion >= 2 && unackedAudio.size >= MAX_INFLIGHT_FLUSH_UNACKED) {
                val advanced = withTimeoutOrNull(FLUSH_ACK_WAIT_TIMEOUT_MS) {
                    ackAdvanceChannel.receive()
                }
                if (advanced == null) {
                    flushFailed = true
                    break
                }
                continue
            }
            val nextChunk = pcmBuffer.peekFirst() ?: break
            // B16 / B24: Replay every intermediate offline topic_epoch reset & send absolute topicEpoch!
            while (handshakeWireTopicEpoch < nextChunk.topicEpoch) {
                handshakeWireTopicEpoch += 1
                val stepCtx = if (handshakeWireTopicEpoch == nextChunk.topicEpoch) {
                    maxOf(handshakeWireContextVersion + 1, nextChunk.contextVersion)
                } else {
                    handshakeWireContextVersion + 1
                }
                handshakeWireContextVersion = stepCtx
                gatewayClient.updateContextVersion(
                    contextVersion = stepCtx,
                    resetTopic = true,
                    topicEpoch = handshakeWireTopicEpoch,
                )
            }
            if (nextChunk.contextVersion > handshakeWireContextVersion) {
                handshakeWireContextVersion = nextChunk.contextVersion
                gatewayClient.updateContextVersion(
                    contextVersion = handshakeWireContextVersion,
                    resetTopic = false,
                    topicEpoch = handshakeWireTopicEpoch,
                )
            }
            // B26 / R4-B02: Replay originating ambient mute state & generation barriers (including offline mute+unmute
            // cycles with no muted audio in between) BEFORE transmitting subsequent buffered/unacked chunks!
            if (negotiatedProtocolVersion >= 3 &&
                (nextChunk.ambientEnabled != handshakeWireAmbientEnabled || nextChunk.ambientGeneration != handshakeWireAmbientGen)
            ) {
                handshakeWireAmbientEnabled = nextChunk.ambientEnabled
                handshakeWireAmbientGen = nextChunk.ambientGeneration
                gatewayClient.setAmbientAutoMode(handshakeWireAmbientEnabled)
            }
            val serverSupportsBackfill = "backfill_audio" in negotiatedServerCapabilities
            val chunkAgeMs = if (nextChunk.bufferedAtClockMs > 0L) {
                (ageClockMs() - nextChunk.bufferedAtClockMs).coerceAtLeast(0L)
            } else {
                0L
            }
            val sendAsBackfill = negotiatedProtocolVersion >= 3 &&
                serverSupportsBackfill &&
                chunkAgeMs >= backfillAgeThresholdMs

            val sent = transmitSegment(
                sessionId,
                SpeechSegment(
                    segmentId = "flush_${connectionTransmittedStreamMs}",
                    pcm16 = nextChunk.pcm16,
                    startMs = nextChunk.captureStartMs,
                    endMs = nextChunk.captureEndMs,
                    track = nextChunk.track,
                ),
                audioSeq = nextChunk.audioSeq,
                topicEpoch = nextChunk.topicEpoch,
                contextVersion = nextChunk.contextVersion,
                ambientEnabled = nextChunk.ambientEnabled,
                ambientGeneration = nextChunk.ambientGeneration,
                isBackfill = sendAsBackfill,
                bufferedAtClockMs = nextChunk.bufferedAtClockMs,
            )
            if (sent) {
                pcmBuffer.removeFirst()
            } else {
                flushFailed = true
                break
            }
        }
        if (flushFailed) {
            // R2-P1-01: Retire current connection & requeue all unacked chunks BEFORE scheduling reconnect
            // so the replacement connection retransmits them instead of inheriting a full 64-chunk window!
            activeConnectionGeneration = -1L
            gatewayClient.disconnect()
            retireConnectionAndRequeueUnacked(cancelFlush = false)
            _uiState.value = _uiState.value.copy(
                connected = false,
                bufferedAudioBytes = pcmBuffer.bufferedBytes,
                diskSpoolBytes = pcmBuffer.diskSpoolBytes,
            )
            val current = _uiState.value.session
            if (!isEndingSession && current.status == SessionStatus.ACTIVE) {
                scheduleReconnect(scope, sessionId, current.contextVersion)
            }
        } else {
            // Reconcile trailing topic/context & ambient transitions after buffered replay finishes (B16 / B24 / B26).
            val targetTopic = activeTopicEpoch
            val targetCtx = _uiState.value.session.contextVersion
            while (handshakeWireTopicEpoch < targetTopic) {
                handshakeWireTopicEpoch += 1
                val stepCtx = if (handshakeWireTopicEpoch == targetTopic) {
                    maxOf(handshakeWireContextVersion + 1, targetCtx)
                } else {
                    handshakeWireContextVersion + 1
                }
                handshakeWireContextVersion = stepCtx
                gatewayClient.updateContextVersion(
                    contextVersion = stepCtx,
                    resetTopic = true,
                    topicEpoch = handshakeWireTopicEpoch,
                )
            }
            if (handshakeWireContextVersion < targetCtx) {
                handshakeWireContextVersion = targetCtx
                gatewayClient.updateContextVersion(
                    contextVersion = targetCtx,
                    resetTopic = false,
                    topicEpoch = handshakeWireTopicEpoch,
                )
            }
            val targetAmbient = _uiState.value.ambientAutoEnabled
            val targetAmbientGen = activeAmbientGeneration
            if (negotiatedProtocolVersion >= 3 &&
                (handshakeWireAmbientEnabled != targetAmbient || handshakeWireAmbientGen != targetAmbientGen)
            ) {
                handshakeWireAmbientEnabled = targetAmbient
                handshakeWireAmbientGen = targetAmbientGen
                gatewayClient.setAmbientAutoMode(targetAmbient)
            }
            val retainedLossWarning =
                if (pcmBuffer.droppedChunks > sessionDroppedChunksStart) {
                    "incomplete_delivery: buffered audio evicted during weak network"
                } else {
                    null
                }
            _uiState.value = _uiState.value.copy(
                connected = true,
                reconnecting = false,
                bufferedAudioBytes = pcmBuffer.bufferedBytes,
                diskSpoolBytes = pcmBuffer.diskSpoolBytes,
                lastError = retainedLossWarning ?: _uiState.value.lastError,
            )
        }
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
                // Wait for SessionAck (ASR startup confirmed) before flushing buffered PCM (P1-2).
                _uiState.value = _uiState.value.copy(
                    connected = true,
                    reconnecting = false,
                    transportState = TransportLinkState.CONNECTING,
                )
            }
            is GatewayEvent.SessionAck -> {
                negotiatedProtocolVersion = maxOf(1, event.protocolVersion)
                negotiatedServerCapabilities = event.capabilities
                if (event.vaultId.isNotBlank()) {
                    onSessionVaultAcked?.invoke(sessionId, event.vaultId)
                }
                asrReady = true
                _uiState.value = _uiState.value.copy(transportState = TransportLinkState.ASR_READY)
                // Reconcile any SellerProfile update that occurred while WebSocket was opening (P0-03).
                if (profileSyncPendingOnResume || connectedProfileRevision < activeSellerProfile.profileRevision) {
                    profileSyncPendingOnResume = false
                    connectedProfileRevision = activeSellerProfile.profileRevision
                    gatewayClient.updateSellerProfile(activeSellerProfile)
                    gatewayClient.updateContextVersion(handshakeWireContextVersion, resetTopic = false)
                }
                if (negotiatedProtocolVersion >= 3 && !handshakeWireAmbientEnabled) {
                    gatewayClient.setAmbientAutoMode(false)
                }
                val capturedGen = activeConnectionGeneration
                val capturedToken = sessionInstanceToken
                flushJob?.cancel()
                flushJob = scope.launch(start = CoroutineStart.UNDISPATCHED) {
                    try {
                        flushBufferedAudio(scope, sessionId, capturedGen, capturedToken)
                    } finally {
                        if (activeConnectionGeneration == capturedGen) {
                            flushJob = null
                        }
                    }
                    if (asrReady && activeConnectionGeneration == capturedGen && sessionInstanceToken == capturedToken) {
                        drainOrBufferVadAudio(sessionId, allowTransmit = true)
                    }
                }
            }
            is GatewayEvent.AudioAck -> {
                reconcileCumulativeAck(event.ackedSeq)
            }
            is GatewayEvent.AudioGap -> {
                // Deduplicate reported gap sequences with O(1) merged-interval tracker (V2 Slice 3).
                if (event.toSeq >= event.fromSeq && event.fromSeq > 0L) {
                    val (newGaps, gapMs) = reportedGapTracker.recordAndCountNew(
                        fromSeq = event.fromSeq,
                        toSeq = event.toSeq,
                        durationLookup = { seq -> chunkDurationBySeq[seq] ?: 64L },
                    )
                    if (newGaps > 0) {
                        gatewayAudioGapCount += newGaps
                        gatewayGapMissingMs += gapMs
                        onAudioGapReported?.invoke(event.fromSeq, event.toSeq)
                    }
                } else {
                    gatewayAudioGapCount += 1
                }
                _uiState.value = _uiState.value.copy(
                    lastError = "audio_gap(${event.fromSeq}..${event.toSeq}): ${event.reason}",
                )
            }
            is GatewayEvent.Disconnected -> {
                retireConnectionAndRequeueUnacked(cancelFlush = true)
                _uiState.value = _uiState.value.copy(
                    connected = false,
                    bufferedAudioBytes = pcmBuffer.bufferedBytes,
                    diskSpoolBytes = pcmBuffer.diskSpoolBytes,
                    insightLoadingMessage = null,
                    transportState = if (!isEndingSession && _uiState.value.session.status == SessionStatus.ACTIVE) {
                        TransportLinkState.DEGRADED
                    } else {
                        TransportLinkState.OFFLINE
                    },
                )
                val current = _uiState.value.session
                // Never schedule reconnect while terminal closing is in progress (P1-04).
                if (!isEndingSession) {
                    if (current.status == SessionStatus.ACTIVE) {
                        scheduleReconnect(scope, sessionId, current.contextVersion)
                    } else if (current.status == SessionStatus.PAUSED) {
                        needsReconnectOnResume = true
                    }
                }
            }
            is GatewayEvent.SessionEnded -> {
                reconcileCumulativeAck(event.lastAckedSeq)
                if (event.audioGapCount > gatewayAudioGapCount) {
                    gatewayAudioGapCount = event.audioGapCount
                }
                if (event.sessionId.isEmpty() || event.sessionId == sessionId) {
                    sessionEndedSignal?.complete(Unit)
                }
            }
            is GatewayEvent.GatewayError -> {
                if (event.code == "invalid_session_start" &&
                    !asrReady &&
                    preferredProtocolVersion > 2 &&
                    !isEndingSession &&
                    _uiState.value.session.status == SessionStatus.ACTIVE
                ) {
                    // B07 / B17: Schedule downgrade in a controller-owned sibling coroutine (NEVER inside eventsJob!).
                    preferredProtocolVersion = 2
                    backoffPolicy.reset()
                    scheduleImmediateDowngradeReconnect(scope, sessionId)
                    return
                }
                _uiState.value = _uiState.value.copy(lastError = "${event.code}: ${event.message}")
            }
            is GatewayEvent.UtteranceReceived -> {
                val resolvedTrack = if (event.track == "playback") "playback" else "mic"
                val serverSpeaker = event.speaker.trim().uppercase()
                val resolvedSpeaker = when {
                    resolvedTrack == "playback" -> "MEDIA"
                    serverSpeaker in setOf("OWNER", "INTERLOCUTOR", "MEDIA") -> serverSpeaker
                    else -> "UNCERTAIN"
                }
                val resolvedConfidence = if (resolvedSpeaker != "UNCERTAIN" && event.speakerConfidence > 0f) {
                    event.speakerConfidence
                } else {
                    null
                }
                // B15 / N01: Preserve Gateway-originating topic_epoch and capture_wall_ms so delayed old-topic
                // utterances are NEVER relabeled into activeTopicEpoch!
                val origTopicEpoch = if (event.topicEpoch > 0) event.topicEpoch else activeTopicEpoch
                val captureEndWallMs = if (event.captureWallMs > 0L) {
                    event.captureWallMs
                } else {
                    lookupCaptureEndMs(event.startMs, event.endMs, resolvedTrack)
                }
                val timelineBase = if (resolvedTrack == "playback") playbackSessionTimelineBaseMs else sessionTimelineBaseMs
                val persistedEntity = UtteranceEntity(
                    utteranceId = event.utteranceId,
                    sessionId = sessionId,
                    text = event.text,
                    speakerRole = resolvedSpeaker,
                    voiceprintConfidence = resolvedConfidence,
                    startMs = timelineBase + event.startMs,
                    endMs = timelineBase + event.endMs,
                    isFinal = event.isFinal,
                    track = resolvedTrack,
                    captureWallMs = captureEndWallMs ?: 0L,
                    topicEpoch = origTopicEpoch,
                )
                val shadowEntity = persistedEntity.copy(
                    startMs = event.startMs,
                    endMs = event.endMs,
                )
                if (event.isFinal) {
                    val asrFinalTs = pendingAsrFinalByUtterance.remove(event.utteranceId) ?: clockMs()
                    utteranceTelemetryById[event.utteranceId] = UtteranceTelemetry(
                        captureEndMs = captureEndWallMs,
                        asrFinalMs = asrFinalTs,
                    )
                    utteranceDao.upsert(persistedEntity)
                    // B15: Never allow a delayed old-topic utterance to trigger active shadow rescue or pollute live UI!
                    if (origTopicEpoch < activeTopicEpoch) {
                        return
                    }
                    val trimmed = event.text.trim()
                    if (event.isBackfill) {
                        // Offline backfill transcript: persisted silently for historical context & MemoryVault archival
                        // without firing expired real-time rescue popups or overwriting live manual-rescue anchor!
                        val backfillLine = if (trimmed.isNotEmpty()) {
                            if (resolvedTrack == "playback") "[耳机回补] $trimmed" else "[离线回补] $trimmed"
                        } else {
                            ""
                        }
                        val updatedLines = if (backfillLine.isNotEmpty()) {
                            (_uiState.value.liveTranscriptLines + backfillLine).takeLast(10)
                        } else {
                            _uiState.value.liveTranscriptLines
                        }
                        _uiState.value = _uiState.value.copy(
                            lastUtteranceId = _uiState.value.lastUtteranceId ?: event.utteranceId,
                            liveTranscriptLines = updatedLines,
                        )
                        return
                    }
                    if (resolvedTrack != "playback") {
                        withContext(computeDispatcher) {
                            onUtterancePersisted?.invoke(shadowEntity)
                        }
                    }
                    val formattedLine = if (trimmed.isNotEmpty()) {
                        when {
                            resolvedTrack == "playback" -> "[耳机] $trimmed"
                            resolvedSpeaker == "OWNER" -> "[我] $trimmed"
                            resolvedSpeaker == "INTERLOCUTOR" -> "[对方] $trimmed"
                            else -> trimmed
                        }
                    } else {
                        ""
                    }
                    val updatedLines = if (formattedLine.isNotEmpty()) {
                        (_uiState.value.liveTranscriptLines + formattedLine).takeLast(10)
                    } else {
                        _uiState.value.liveTranscriptLines
                    }
                    _uiState.value = _uiState.value.copy(
                        lastUtteranceId = event.utteranceId,
                        liveTranscriptLines = updatedLines,
                        livePartialText = null,
                        lastError = null,
                    )
                } else if (!event.isBackfill && origTopicEpoch >= activeTopicEpoch) {
                    val partialTrimmed = event.text.trim().ifEmpty { null }
                    if (event.stability >= 0.5) {
                        // Track stable in-flight partial so manual rescue binds to current live speech (U1).
                        // LinkedHashMap.removeEldestEntry enforces <= MAX_UTTERANCE_TELEMETRY even on putIfAbsent!
                        utteranceTelemetryById.putIfAbsent(
                            event.utteranceId,
                            UtteranceTelemetry(
                                captureEndMs = captureEndWallMs,
                                asrFinalMs = null,
                            ),
                        )
                        _uiState.value = _uiState.value.copy(
                            lastUtteranceId = event.utteranceId,
                            livePartialText = partialTrimmed,
                        )
                    } else if (partialTrimmed != null) {
                        _uiState.value = _uiState.value.copy(livePartialText = partialTrimmed)
                    }
                }
            }
            is GatewayEvent.TelemetryReceived -> {
                when (event.stage) {
                    "asr_final" -> {
                        pendingAsrFinalByUtterance[event.traceId] = event.tsMs
                        utteranceTelemetryById[event.traceId]?.let { existing ->
                            utteranceTelemetryById[event.traceId] = existing.copy(asrFinalMs = event.tsMs)
                        }
                        telemetryByTrace.getOrPut(event.traceId) { TelemetryScratch() }.asrFinalMs = event.tsMs
                    }
                    "llm_first_token" -> {
                        telemetryByTrace.getOrPut(event.traceId) { TelemetryScratch() }.llmFirstTokenMs = event.tsMs
                    }
                }
            }
            is GatewayEvent.CueDelta -> {
                val status = _uiState.value.session.status
                if (isEndingSession || (status != SessionStatus.ACTIVE && status != SessionStatus.PAUSED)) return
                if (!_uiState.value.ambientAutoEnabled && event.traceId !in activeManualTraceIds) {
                    return
                }
                if (cueArbiter.slotState is CueSlotState.Idle &&
                    event.contextVersion >= cueArbiter.currentContextVersion
                ) {
                    cueArbiter.startLoading(event.traceId, event.contextVersion, clockMs())
                    ensureArbiterTickIfNeeded(scope)
                }
                cueArbiter.appendStreamingDelta(event.traceId, event.contextVersion, event.delta)
                _uiState.value = _uiState.value.copy(cueSlot = cueArbiter.slotState)
            }
            is GatewayEvent.InsightLoading -> {
                val status = _uiState.value.session.status
                if (isEndingSession || (status != SessionStatus.ACTIVE && status != SessionStatus.PAUSED)) return
                if (!_uiState.value.ambientAutoEnabled) return
                if (event.contextVersion >= cueArbiter.currentContextVersion) {
                    _uiState.value = _uiState.value.copy(insightLoadingMessage = event.message.ifBlank { null })
                }
            }
            is GatewayEvent.InsightCardReceived -> {
                val status = _uiState.value.session.status
                if (isEndingSession || (status != SessionStatus.ACTIVE && status != SessionStatus.PAUSED)) return
                if (!_uiState.value.ambientAutoEnabled) return
                if (event.card.contextVersion >= cueArbiter.currentContextVersion) {
                    val capturedToken = sessionInstanceToken
                    val capturedAmbientGen = activeAmbientGeneration
                    val accepted = onInsightCardReceived?.invoke(event.card) ?: true
                    val postStatus = _uiState.value.session.status
                    if (!accepted ||
                        sessionInstanceToken != capturedToken ||
                        activeAmbientGeneration != capturedAmbientGen ||
                        !_uiState.value.ambientAutoEnabled ||
                        event.card.contextVersion < cueArbiter.currentContextVersion ||
                        isEndingSession ||
                        (postStatus != SessionStatus.ACTIVE && postStatus != SessionStatus.PAUSED)
                    ) {
                        _uiState.value = _uiState.value.copy(insightLoadingMessage = null)
                        return
                    }
                    val updatedCards = (listOf(event.card) + _uiState.value.insightCards)
                        .distinctBy { it.cardId }
                        .take(30)
                    _uiState.value = _uiState.value.copy(
                        insightLoadingMessage = null,
                        insightCards = updatedCards,
                    )
                    onInsightCardsChanged?.invoke(updatedCards)
                    if (postStatus == SessionStatus.ACTIVE) {
                        val alertBody = buildString {
                            if (event.card.summary.isNotBlank()) append(event.card.summary).append("\n")
                            event.card.keyPoints.take(2).forEach { pt -> append("• ").append(pt).append("\n") }
                            if (event.card.suggestedAction.isNotBlank()) append("→ ").append(event.card.suggestedAction)
                        }.trim().ifEmpty { event.card.headline }
                        onProactiveAlert?.invoke("第二大脑：${event.card.headline}", alertBody)
                    }
                }
            }
            is GatewayEvent.MemorySavedReceived -> {
                val memWithTrigger = if (event.memory.triggerSessionId.isNotBlank()) {
                    event.memory
                } else {
                    event.memory.copy(triggerSessionId = sessionId)
                }
                // P3-3: Never display the auto-saved banner if DailyMemoryRepository rejected a locally revoked/deleted memory!
                val accepted = onMemorySavedReceived?.invoke(memWithTrigger) ?: true
                if (accepted && memWithTrigger.status == "active" && memWithTrigger.title.isNotBlank()) {
                    _uiState.value = _uiState.value.copy(latestAutoSavedMemory = memWithTrigger)
                } else if (_uiState.value.latestAutoSavedMemory?.memoryId == memWithTrigger.memoryId) {
                    _uiState.value = _uiState.value.copy(latestAutoSavedMemory = null)
                }
            }
            is GatewayEvent.CueCancelled -> {
                cueArbiter.onCueCancelled(event.traceId)
                val hint = when (event.reason) {
                    "no_transcript_yet", "empty_transcript" -> "暂未识别到对话内容，请先说话后再点「帮我想」"
                    "deadline_exceeded" -> "提词超时已取消，请稍后重试"
                    else -> null
                }
                _uiState.value = _uiState.value.copy(
                    cueSlot = cueArbiter.slotState,
                    lastError = hint ?: _uiState.value.lastError,
                )
            }
            is GatewayEvent.CueFinal -> {
                val status = _uiState.value.session.status
                if (isEndingSession || (status != SessionStatus.ACTIVE && status != SessionStatus.PAUSED)) return
                if (!_uiState.value.ambientAutoEnabled && event.cue.source != CueSource.MANUAL) {
                    return
                }
                // Reject any Cue generated against an obsolete commercial SellerProfile revision (P0-03).
                if (event.cue.profileRevision < activeSellerProfile.profileRevision) {
                    return
                }
                val nowMs = clockMs()
                val decision = cueArbiter.offer(event.cue, nowMs)
                _uiState.value = _uiState.value.copy(cueSlot = cueArbiter.slotState)
                ensureArbiterTickIfNeeded(scope)
                if (decision == ArbiterDecision.ACCEPTED) {
                    if (event.cue.source == CueSource.AUTO_LIVE && status == SessionStatus.ACTIVE) {
                        val body = listOf(event.cue.line1, event.cue.line2)
                            .filter { it.isNotBlank() }
                            .joinToString("\n")
                        onProactiveAlert?.invoke("Telecue 实时提示", body)
                    }
                    val scratch = telemetryByTrace[event.cue.traceId]
                    val uttMeta = utteranceTelemetryById[event.cue.triggerUtteranceId]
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
                            utteranceEndMs = scratch?.utteranceEndMs ?: uttMeta?.captureEndMs,
                            asrFinalMs = scratch?.asrFinalMs ?: uttMeta?.asrFinalMs,
                            llmFirstTokenMs = scratch?.llmFirstTokenMs,
                            uiRenderedMs = null,
                            createdAtMs = nowMs,
                        ),
                    )
                }
            }
        }
    }

    private fun scheduleImmediateDowngradeReconnect(scope: CoroutineScope, sessionId: String) {
        if (isEndingSession) return
        val capturedToken = sessionInstanceToken
        // Immediately fence off the rejected v3 socket and launch reconnect outside eventsJob (B17).
        activeConnectionGeneration = 0L
        gatewayClient.disconnect()
        retireConnectionAndRequeueUnacked(cancelFlush = true)
        reconnectJob?.cancel()
        _uiState.value = _uiState.value.copy(
            connected = false,
            reconnecting = true,
            transportState = TransportLinkState.CONNECTING,
        )
        reconnectJob = scope.launch {
            reconnectJob = null
            if (!isEndingSession &&
                sessionInstanceToken == capturedToken &&
                _uiState.value.session.sessionId == sessionId &&
                _uiState.value.session.status == SessionStatus.ACTIVE &&
                !_uiState.value.connected
            ) {
                openScopedConnection(scope, sessionId, _uiState.value.session.contextVersion)
            }
        }
    }

    private fun scheduleReconnect(scope: CoroutineScope, sessionId: String, contextVersion: Int) {
        if (isEndingSession || reconnectJob?.isActive == true) return
        val capturedToken = sessionInstanceToken
        _uiState.value = _uiState.value.copy(reconnecting = true)
        reconnectJob = scope.launch {
            val waitMs = backoffPolicy.nextDelayMs()
            delay(waitMs)
            reconnectJob = null
            if (!isEndingSession &&
                sessionInstanceToken == capturedToken &&
                _uiState.value.session.sessionId == sessionId &&
                _uiState.value.session.status == SessionStatus.ACTIVE &&
                !_uiState.value.connected
            ) {
                openScopedConnection(scope, sessionId, contextVersion)
            }
        }
    }

    private fun computeNormalizedMicLevel(pcm16: ByteArray): Float {
        if (pcm16.size < 2) return 0f
        var sumSq = 0.0
        val sampleCount = pcm16.size / 2
        for (i in 0 until sampleCount) {
            val lo = pcm16[i * 2].toInt() and 0xFF
            val hi = pcm16[i * 2 + 1].toInt()
            val sample = (hi shl 8) or lo
            sumSq += sample.toDouble() * sample.toDouble()
        }
        val rms = sqrt(sumSq / sampleCount)
        return (rms / 1500.0).toFloat().coerceIn(0f, 1f)
    }

    private suspend fun persistSessionState(
        state: SessionState,
        endedAtMs: Long? = null,
        deliveryStatus: String? = null,
        lastCapturedSeq: Long? = null,
        lastAckedSeq: Long? = null,
        missingAudioMs: Long? = null,
        finalizationReason: String? = null,
    ) {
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
                deliveryStatus = deliveryStatus ?: existing.deliveryStatus,
                lastCapturedSeq = lastCapturedSeq ?: existing.lastCapturedSeq,
                lastAckedSeq = lastAckedSeq ?: existing.lastAckedSeq,
                missingAudioMs = missingAudioMs ?: existing.missingAudioMs,
                finalizationReason = finalizationReason ?: existing.finalizationReason,
                topicEpoch = activeTopicEpoch,
            ),
        )
    }

    companion object {
        internal const val MAX_TELEMETRY_TRACES = 256
        internal const val MAX_UTTERANCE_TELEMETRY = 256
        internal const val MAX_CHUNK_DURATIONS = 512
        internal const val MAX_EVICTED_UNACKED_SEQS = 1024
        internal const val MAX_REPORTED_GAP_SEQS = 4096
        internal const val MAX_REPORTED_GAP_RANGES = 256
        internal const val MAX_OVERFLOW_EVICTED_RANGES = 64
        internal const val MAX_INFLIGHT_FLUSH_UNACKED = 64
        internal const val FLUSH_ACK_WAIT_TIMEOUT_MS = 15_000L
    }
}
