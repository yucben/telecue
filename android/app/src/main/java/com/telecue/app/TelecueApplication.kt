package com.telecue.app

import android.app.Application
import android.content.Context
import android.os.SystemClock
import com.telecue.app.audio.AndroidAudioInterruptionObserver
import com.telecue.app.audio.AndroidListeningServiceController
import com.telecue.app.audio.AudioCaptureConfig
import com.telecue.app.audio.BuiltInMicAudioStreamSource
import com.telecue.app.audio.RmsEnergySpeechDetector
import com.telecue.app.audio.TelecueNotificationHelper
import com.telecue.app.audio.VadConfig
import com.telecue.app.audio.VadSegmenter
import com.telecue.app.cue.CueArbiter
import com.telecue.app.data.EncryptedAudioDiskSpool
import com.telecue.app.data.SecureTokenStore
import com.telecue.app.data.SellerProfileRepository
import com.telecue.app.data.db.TelecueDatabase
import com.telecue.app.domain.PauseReason
import com.telecue.app.domain.SessionStatus
import com.telecue.app.network.BoundedPcmRingBuffer
import com.telecue.app.network.OkHttpGatewayClient
import com.telecue.app.network.SecondBrainInsightCard
import com.telecue.app.review.DailyMemoryRepository
import com.telecue.app.review.OkHttpReviewGatewayApi
import com.telecue.app.review.SellerReviewRepository
import com.telecue.app.review.SharedPrefsMemorySyncCursorStore
import com.telecue.app.session.SessionController
import com.telecue.app.session.SessionRuntime
import com.telecue.app.shadow.OnDeviceVoiceprintExtractor
import com.telecue.app.shadow.OwnerVoiceprintEnroller
import com.telecue.app.shadow.ShadowModeCoordinator
import java.io.File
import java.util.Collections
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.add
import kotlinx.serialization.json.buildJsonArray
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.intOrNull
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.longOrNull
import kotlinx.serialization.json.put
import java.util.concurrent.atomic.AtomicBoolean

enum class MicOwner {
    NONE,
    SESSION,
    ENROLLMENT,
}

data class GatewayEndpointConfig(
    val wsUrl: String = "ws://127.0.0.1:8000",
    val httpUrl: String = "http://127.0.0.1:8000",
    val authToken: String = "",
)

data class EnrollmentUiState(
    val enrolling: Boolean = false,
    val progressFraction: Float = 0f,
    val enrolled: Boolean = false,
    val statusMessage: String = "未录入（可选：点击录入 30 秒本地声纹）",
)

/**
 * Process-scoped application container surviving Activity recreation (P0-1).
 * Centralizes exclusive microphone acquisition under micMutex for start, resume, pause, end, and enrollment.
 */
class TelecueAppContainer(private val appContext: Context) {
    private val prefs = appContext.getSharedPreferences("telecue_config", Context.MODE_PRIVATE)
    private val tokenStore = SecureTokenStore(prefs)
    val appScope: CoroutineScope = CoroutineScope(SupervisorJob() + Dispatchers.Main.immediate)
    val isUiForeground: AtomicBoolean = AtomicBoolean(false)

    @OptIn(ExperimentalCoroutinesApi::class)
    private val computeDispatcher = Dispatchers.Default.limitedParallelism(2)

    val database: TelecueDatabase = TelecueDatabase.build(appContext)
    val profileRepository: SellerProfileRepository = SellerProfileRepository(database.sellerProfileDao())
    val reviewRepository: SellerReviewRepository = SellerReviewRepository(
        reviewDao = database.sessionReviewDao(),
        utteranceDao = database.utteranceDao(),
        cueDao = database.cueDao(),
        profileRepository = profileRepository,
        sessionDao = database.sessionDao(),
    )
    val syncCursorStore: SharedPrefsMemorySyncCursorStore = SharedPrefsMemorySyncCursorStore(prefs)
    val dailyMemoryRepository: DailyMemoryRepository = DailyMemoryRepository(
        sessionDao = database.sessionDao(),
        utteranceDao = database.utteranceDao(),
        cueDao = database.cueDao(),
        shadowLogDao = database.shadowLogDao(),
        sessionReviewDao = database.sessionReviewDao(),
        reviewJobDao = database.reviewJobDao(),
        commitmentLedgerDao = database.commitmentLedgerDao(),
        memoryFactDao = database.memoryFactDao(),
        dailyReviewDao = database.dailyReviewDao(),
        database = database,
        onSessionDeleted = { sid -> purgeDeletedSessionUiState(sid) },
        syncCursorStore = syncCursorStore,
    )

    private val _endpointConfig = MutableStateFlow(loadEndpointConfig())
    val endpointConfig: StateFlow<GatewayEndpointConfig> = _endpointConfig.asStateFlow()

    private val _gatewayHealthOnline = MutableStateFlow<Boolean?>(null)
    val gatewayHealthOnline: StateFlow<Boolean?> = _gatewayHealthOnline.asStateFlow()
    private var healthProbeJob: Job? = null

    val audioSource: BuiltInMicAudioStreamSource = BuiltInMicAudioStreamSource(appContext)
    val shadowCoordinator: ShadowModeCoordinator = ShadowModeCoordinator(
        shadowLogDao = database.shadowLogDao(),
        utteranceDao = database.utteranceDao(),
        sellerProfileRepository = profileRepository,
    )

    val gatewayClient: OkHttpGatewayClient = OkHttpGatewayClient(
        baseWsUrlProvider = { _endpointConfig.value.wsUrl },
        authTokenProvider = { _endpointConfig.value.authToken },
    )

    val reviewApi: OkHttpReviewGatewayApi = OkHttpReviewGatewayApi(
        baseHttpUrlProvider = { _endpointConfig.value.httpUrl },
        authTokenProvider = { _endpointConfig.value.authToken },
    )

    private val inboxJson = Json { ignoreUnknownKeys = true }
    private val startupInsightInbox: List<SecondBrainInsightCard> = loadPersistedInsightInbox()
    private val startupInsightCardIds: Set<String> = startupInsightInbox.map { it.cardId }.toSet()
    private val sessionPinnedWsUrls: MutableMap<String, String> = Collections.synchronizedMap(
        object : LinkedHashMap<String, String>(64, 0.75f, true) {
            override fun removeEldestEntry(eldest: MutableMap.MutableEntry<String, String>?): Boolean =
                size > MAX_PINNED_SESSION_URLS
        },
    )
    private val endpointEpoch = java.util.concurrent.atomic.AtomicLong(0L)
    val serviceController: AndroidListeningServiceController = AndroidListeningServiceController(appContext)
    val audioDiskSpool: EncryptedAudioDiskSpool = EncryptedAudioDiskSpool(
        spoolDir = File(appContext.noBackupFilesDir, "offline_audio_spool_v3"),
    )

    val sessionController: SessionController = SessionController(
        audioSource = audioSource,
        gatewayClient = gatewayClient,
        sessionDao = database.sessionDao(),
        utteranceDao = database.utteranceDao(),
        cueDao = database.cueDao(),
        sellerProfileRepository = profileRepository,
        vadSegmenter = VadSegmenter(
            detector = RmsEnergySpeechDetector(normalizationFloor = 500f),
            config = VadConfig(speechThreshold = 0.30f, postSpeechFrames = 13),
        ),
        cueArbiter = CueArbiter(),
        pcmBuffer = BoundedPcmRingBuffer(
            maxBytes = 64 * 1024 * 1024,
            diskSpool = audioDiskSpool,
        ),
        computeDispatcher = computeDispatcher,
        onSessionReset = { shadowCoordinator.resetForNewSession() },
        onSpeechSegmentCaptured = { _, segment ->
            if (segment.track == com.telecue.app.audio.AudioTrackKind.MIC) {
                shadowCoordinator.recordSpeechSegment(segment)
            }
        },
        onAudioGapReported = { fromSeq, toSeq -> shadowCoordinator.reconcileAudioGap(fromSeq, toSeq) },
        onUtterancePersisted = { utterance ->
            val outcome = shadowCoordinator.processUtteranceInShadow(utterance)
            appScope.launch {
                sessionController.handleShadowOutcome(outcome)
            }
        },
        onProactiveAlert = { title, body ->
            if (!isUiForeground.get()) {
                val activeSid = sessionController.uiState.value.session.sessionId
                TelecueNotificationHelper.postHeadsUpInsight(appContext, title, body, activeSid)
            }
        },
        initialInsightCards = startupInsightInbox,
        onInsightCardsChanged = { cards -> savePersistedInsightInbox(cards) },
        onInsightCardReceived = { card ->
            val originEp = syncCursorStore.getReviewJobOriginEndpoint(card.sessionId)
            val currentEp = _endpointConfig.value.httpUrl.trim().trimEnd('/')
            if (originEp.isNotBlank() && originEp != currentEp) {
                false
            } else {
                dailyMemoryRepository.applyLiveInsightCard(card, currentEndpoint = currentEp)
            }
        },
        onMemorySavedReceived = { mem ->
            val checkSid = mem.triggerSessionId.ifBlank { mem.sessionId }
            val originEp = syncCursorStore.getReviewJobOriginEndpoint(checkSid)
            val currentEp = _endpointConfig.value.httpUrl.trim().trimEnd('/')
            if (originEp.isNotBlank() && originEp != currentEp) {
                false
            } else {
                dailyMemoryRepository.applyLiveSyncedMemory(mem, currentEndpoint = currentEp)
            }
        },
        canConnectSessionToGateway = { sid ->
            val cfg = _endpointConfig.value
            val currentHttp = cfg.httpUrl.trim().trimEnd('/')
            val currentWs = cfg.wsUrl.trim().trimEnd('/')
            syncCursorStore.recordReviewJobOrigin(sid, syncCursorStore.getVaultId(), currentHttp)
            sessionPinnedWsUrls.putIfAbsent(sid, currentWs)
            val originEp = syncCursorStore.getReviewJobOriginEndpoint(sid)
            val pinnedWs = sessionPinnedWsUrls[sid]
            (originEp.isBlank() || originEp == currentHttp) && (pinnedWs == null || pinnedWs == currentWs)
        },
        getSessionExpectedVaultId = { sid ->
            syncCursorStore.getReviewJobOriginVault(sid).ifBlank { null }
        },
        getSessionPinnedWsUrl = { sid ->
            sessionPinnedWsUrls[sid]
        },
        onSessionVaultAcked = { sid, ackedVid ->
            val originEp = syncCursorStore.getReviewJobOriginEndpoint(sid).ifBlank { _endpointConfig.value.httpUrl }
            syncCursorStore.recordReviewJobOrigin(sid, ackedVid, originEp)
            if (syncCursorStore.getVaultId().isBlank() && syncCursorStore.getCursor() == 0L) {
                val currentEp = _endpointConfig.value.httpUrl.trim().trimEnd('/')
                if (originEp.trim().trimEnd('/') == currentEp) {
                    syncCursorStore.adoptUnboundPendingOperations(ackedVid, currentEp)
                }
            }
        },
        ageClockMs = { SystemClock.elapsedRealtime() },
        ownerVoiceprintProvider = {
            // R2-P1-04: Strictly bind saved voiceprint transmission to exact enrolled HTTP + WS origins
            // AND a verified non-empty vault_id so changing WS URL or unresolved vault never leaks biometrics.
            val boundHttp = prefs.getString(KEY_VOICEPRINT_ORIGIN_HTTP, "")?.trim()?.trimEnd('/').orEmpty()
            val boundWs = prefs.getString(KEY_VOICEPRINT_ORIGIN_WS, "")?.trim()?.trimEnd('/').orEmpty()
            val boundVault = prefs.getString(KEY_VOICEPRINT_VAULT_ID, "")?.trim().orEmpty()
            val cfg = _endpointConfig.value
            val currentHttp = cfg.httpUrl.trim().trimEnd('/')
            val currentWs = cfg.wsUrl.trim().trimEnd('/')
            val currentVault = syncCursorStore.getVaultId().trim()
            val originsMatch = boundHttp.isNotEmpty() &&
                boundWs.isNotEmpty() &&
                boundHttp == currentHttp &&
                boundWs == currentWs
            val vaultMatches = boundVault.isNotEmpty() &&
                currentVault.isNotEmpty() &&
                boundVault == currentVault
            if (!originsMatch || !vaultMatches) {
                null
            } else {
                val emb = profileRepository.loadVoiceprintEmbedding()
                if (!emb.isNullOrEmpty()) {
                    val modelId = if (emb.size == 40) {
                        OnDeviceVoiceprintExtractor.MODEL_LOGMEL_PROSODY_V3
                    } else {
                        OnDeviceVoiceprintExtractor.MODEL_SPECTRAL_V1
                    }
                    emb to modelId
                } else {
                    null
                }
            }
        },
        onAmbientSnoozeExpired = {
            val snap = sessionController.uiState.value.session
            if (snap.status == SessionStatus.ACTIVE) {
                serviceController.syncNotificationState(
                    statusText = "手机麦常驻监听中 · 15 分钟静音结束已自动恢复思考",
                    ambientMuted = false,
                )
            }
        },
    )

    val sessionRuntime: SessionRuntime = SessionRuntime(
        sessionController = sessionController,
        serviceController = serviceController,
        runtimeScope = appScope,
        stopEnrollmentLocked = { stopEnrollmentLocked() },
        onBeforeCaptureStart = { refreshInterruptionObserverAfterPermissions() },
        pollAudioModeOnPaused = { interruptionObserver.pollCurrentAudioMode() },
    )

    val interruptionObserver: AndroidAudioInterruptionObserver = AndroidAudioInterruptionObserver(
        context = appContext,
        ownAudioSessionIdProvider = { audioSource.activeAudioSessionId },
        onSignal = { signal ->
            appScope.launch {
                sessionRuntime.handleInterruptionSignal(signal)
            }
        },
    )

    val micOwner: MicOwner
        get() = sessionRuntime.micOwner

    private val enroller = OwnerVoiceprintEnroller(
        modelVersion = OnDeviceVoiceprintExtractor.MODEL_LOGMEL_PROSODY_V3,
    )
    private var enrollmentJob: Job? = null
    private val _enrollmentState = MutableStateFlow(EnrollmentUiState())
    val enrollmentState: StateFlow<EnrollmentUiState> = _enrollmentState.asStateFlow()

    init {
        TelecueNotificationHelper.ensureHeadsUpChannel(appContext)
        interruptionObserver.start()
        refreshGatewayHealth()
        appScope.launch {
            sessionRuntime.recoverAfterProcessRestart()
            dailyMemoryRepository.reclaimInterruptedJobsOnStartup()
            val validSids = database.sessionDao().observeAll().first().map { it.sessionId }.toSet()
            syncCursorStore.bindUnboundSessionsToOrigin(
                validSids,
                syncCursorStore.getVaultId(),
                _endpointConfig.value.httpUrl,
            )
            for (delSid in syncCursorStore.getLocallyDeletedSessions()) {
                sessionController.purgeSessionCards(delSid)
            }
            val gatewaySyncedCardIds = syncCursorStore.getSyncedGatewayCardIds()
            sessionController.retainValidSessionCards(
                validSessionIds = validSids,
                onlyAmongCardIds = startupInsightCardIds - gatewaySyncedCardIds,
            )
            val roomCards = dailyMemoryRepository.loadActiveInsightCards(30)
            if (roomCards.isNotEmpty()) {
                sessionController.applySyncedInsightCards(roomCards, emptySet())
            }
            syncSecondBrainWithGateway()
            val bootCfg = _endpointConfig.value
            dailyMemoryRepository.processPendingReviewJobs(
                reviewRepository,
                reviewApi.pinnedTo(bootCfg.httpUrl, bootCfg.authToken),
                currentEndpoint = bootCfg.httpUrl,
            )
            val existing = profileRepository.loadVoiceprintEmbedding()
            if (existing != null) {
                _enrollmentState.value = EnrollmentUiState(
                    enrolled = true,
                    progressFraction = 1f,
                    statusMessage = "已录入本地声纹（仅存设备端向量，不上传原声）",
                )
            }
        }
    }

    fun refreshInterruptionObserverAfterPermissions() {
        interruptionObserver.start()
        interruptionObserver.refreshTelephonyRegistration()
    }

    private fun purgeDeletedSessionUiState(sessionId: String) {
        val removedCardIds = sessionController.uiState.value.insightCards
            .filter { it.sessionId == sessionId }
            .map { it.cardId }
        if (removedCardIds.isNotEmpty()) {
            syncCursorStore.removeSyncedGatewayCardIds(removedCardIds)
        }
        sessionController.purgeSessionCards(sessionId)
        TelecueNotificationHelper.cancelSessionNotifications(appContext, sessionId)
        appScope.launch {
            syncSecondBrainWithGateway()
        }
    }

    suspend fun syncSecondBrainWithGateway(): Int {
        val capturedEpoch = endpointEpoch.get()
        val cfg = _endpointConfig.value
        val pinnedApi = reviewApi.pinnedTo(cfg.httpUrl, cfg.authToken)
        return dailyMemoryRepository.syncFromGateway(
            gatewayApi = pinnedApi,
            currentEndpoint = cfg.httpUrl,
            isTargetStillCurrent = { endpointEpoch.get() == capturedEpoch },
            onCardsSynced = { activeCards, revokedIds ->
                if (endpointEpoch.get() == capturedEpoch) {
                    sessionController.applySyncedInsightCards(activeCards, revokedIds)
                }
            },
            onVaultReset = { _ ->
                if (endpointEpoch.get() == capturedEpoch) {
                    sessionController.clearLatestAutoSavedMemory()
                    sessionController.replaceInsightCards(emptyList())
                }
            },
            onMemoriesRevoked = { revokedMemoryIds ->
                if (endpointEpoch.get() == capturedEpoch) {
                    revokedMemoryIds.forEach { mid -> sessionController.clearLatestAutoSavedMemory(mid) }
                }
            },
            onMemoriesUpdated = { updatedMems ->
                if (endpointEpoch.get() == capturedEpoch) {
                    sessionController.reconcileLatestAutoSavedMemory(updatedMems)
                }
            },
        )
    }

    suspend fun canUploadSessionToCurrentGateway(sessionId: String): Boolean {
        val cfg = _endpointConfig.value
        val pinnedApi = reviewApi.pinnedTo(cfg.httpUrl, cfg.authToken)
        return dailyMemoryRepository.resolveSafeReviewTarget(
            sessionId = sessionId,
            gatewayApi = pinnedApi,
            currentEndpoint = cfg.httpUrl,
        ).first != null
    }

    suspend fun executeDeepAssistSafely(
        sessionId: String,
        utterances: List<com.telecue.app.data.db.UtteranceEntity>,
        profile: com.telecue.app.domain.SellerProfile,
        currentCueLines: List<String>,
    ): Pair<Boolean, com.telecue.app.review.DeepAssistResult?> {
        val cfg = _endpointConfig.value
        val pinnedProbeApi = reviewApi.pinnedTo(cfg.httpUrl, cfg.authToken)
        val (safeApi, expectedVid) = dailyMemoryRepository.resolveSafeReviewTarget(
            sessionId = sessionId,
            gatewayApi = pinnedProbeApi,
            currentEndpoint = cfg.httpUrl,
        )
        if (safeApi == null) return false to null
        val pinnedTargetApi = pinnedProbeApi.pinnedTo(cfg.httpUrl, cfg.authToken, expectedVid)
        return true to pinnedTargetApi.fetchDeepAssist(
            sessionId = sessionId,
            utterances = utterances,
            profile = profile,
            currentCueLines = currentCueLines,
            expectedVaultId = expectedVid,
        )
    }

    suspend fun captureAndSaveKnowledgeNoteSafely(
        sessionId: String,
        utterances: List<com.telecue.app.data.db.UtteranceEntity>,
        profile: com.telecue.app.domain.SellerProfile,
        fallbackFactIdProvider: () -> String,
    ): Triple<Boolean, com.telecue.app.review.KnowledgeNoteResult?, Boolean> {
        val capturedEpoch = endpointEpoch.get()
        val cfg = _endpointConfig.value
        val pinnedProbeApi = reviewApi.pinnedTo(cfg.httpUrl, cfg.authToken)
        val (safeApi, expectedVid) = dailyMemoryRepository.resolveSafeReviewTarget(
            sessionId = sessionId,
            gatewayApi = pinnedProbeApi,
            currentEndpoint = cfg.httpUrl,
        )
        if (safeApi == null) return Triple(false, null, false)
        val pinnedTargetApi = pinnedProbeApi.pinnedTo(cfg.httpUrl, cfg.authToken, expectedVid)
        val note = pinnedTargetApi.captureKnowledgeNote(
            sessionId = sessionId,
            utterances = utterances,
            profile = profile,
            expectedVaultId = expectedVid,
        )
        if (note == null || note.title.isBlank() || note.title == "空白摘录") {
            return Triple(true, note, false)
        }
        val syncedToGateway = note.memoryId.startsWith("mem_")
        val resolvedFactId = note.memoryId.ifBlank { fallbackFactIdProvider() }
        val saved = dailyMemoryRepository.saveKnowledgeNoteFact(
            sessionId = sessionId,
            factId = resolvedFactId,
            title = note.title,
            summary = note.summary,
            keyPoints = note.keyPoints,
            tags = note.tags,
            sourceExcerpt = note.sourceExcerpt,
            originVaultId = if (syncedToGateway) note.vaultId else "",
            cursorSeq = note.cursorSeq,
            category = note.category,
            trustLevel = if (syncedToGateway) note.trustLevel else "knowledge_card",
            currentEndpoint = cfg.httpUrl,
            isTargetStillCurrent = { !syncedToGateway || endpointEpoch.get() == capturedEpoch },
        )
        return Triple(true, note, saved)
    }

    suspend fun loadSessionReviewSafely(
        sessionId: String,
        preferCachedOnline: Boolean = true,
    ): com.telecue.app.review.SessionReviewData {
        val cfg = _endpointConfig.value
        val pinnedApi = reviewApi.pinnedTo(cfg.httpUrl, cfg.authToken)
        return dailyMemoryRepository.loadSessionReviewWithOriginGuard(
            sessionId = sessionId,
            reviewRepository = reviewRepository,
            gatewayApi = pinnedApi,
            currentEndpoint = cfg.httpUrl,
            preferCachedOnline = preferCachedOnline,
        )
    }

    fun dismissSecondBrainCard(cardId: String) {
        sessionController.dismissInsightCard(cardId)
        appScope.launch {
            val reloaded = dailyMemoryRepository.dismissSyncedInsightCard(cardId, limit = 30)
            sessionController.replaceInsightCards(reloaded)
        }
    }

    suspend fun revokeSecondBrainMemory(
        memoryId: String,
        scopeSessionId: String? = null,
    ): Boolean {
        val cfg = _endpointConfig.value
        sessionController.clearLatestAutoSavedMemory(memoryId)
        return dailyMemoryRepository.revokeMemoryFact(
            factId = memoryId,
            gatewayApi = reviewApi.pinnedTo(cfg.httpUrl, cfg.authToken),
            scopeSessionId = scopeSessionId,
            currentEndpoint = cfg.httpUrl,
        )
    }

    suspend fun startExclusiveSession(): Boolean {
        val started = sessionRuntime.startSession()
        if (started) {
            val activeSid = sessionController.uiState.value.session.sessionId
            if (!activeSid.isNullOrBlank()) {
                syncCursorStore.recordReviewJobOrigin(
                    activeSid,
                    syncCursorStore.getVaultId(),
                    _endpointConfig.value.httpUrl,
                )
            }
        }
        return started
    }

    suspend fun resumeExclusiveSession(): Boolean {
        val resumed = sessionRuntime.resumeSession()
        if (resumed) {
            val activeSid = sessionController.uiState.value.session.sessionId
            if (!activeSid.isNullOrBlank()) {
                syncCursorStore.recordReviewJobOrigin(
                    activeSid,
                    syncCursorStore.getVaultId(),
                    _endpointConfig.value.httpUrl,
                )
            }
        }
        return resumed
    }

    suspend fun pauseExclusiveSession() = sessionRuntime.pauseSession()

    fun handleNotificationQuickPause() {
        appScope.launch {
            pauseExclusiveSession()
        }
    }

    fun handleNotificationQuickSnooze15m(durationMs: Long = 15 * 60_000L) {
        appScope.launch {
            sessionController.snoozeAmbientFor(durationMs)
            val snap = sessionController.uiState.value.session
            if (snap.status == SessionStatus.ACTIVE) {
                serviceController.syncNotificationState(
                    statusText = "手机麦监听中 · 常驻思考已静音 15 分钟",
                    ambientMuted = true,
                )
            } else if (snap.status == SessionStatus.PAUSED && snap.pauseReason == PauseReason.SYSTEM_INTERRUPTED) {
                serviceController.syncNotificationState(
                    statusText = "通话/语音占用已暂停 · 常驻思考已静音 15 分钟",
                    ambientMuted = true,
                )
            }
        }
    }

    fun handleNotificationQuickUnsnooze() {
        appScope.launch {
            sessionController.clearAmbientSnoozeAndUnmute()
            val snap = sessionController.uiState.value.session
            if (snap.status == SessionStatus.ACTIVE) {
                serviceController.syncNotificationState(
                    statusText = "手机麦常驻监听中 · 主动思考已恢复",
                    ambientMuted = false,
                )
            } else if (snap.status == SessionStatus.PAUSED && snap.pauseReason == PauseReason.SYSTEM_INTERRUPTED) {
                serviceController.syncNotificationState(
                    statusText = "通话/语音占用已暂停 · 主动思考已恢复",
                    ambientMuted = false,
                )
            }
        }
    }

    suspend fun toggleAmbientModeFromUi(enabled: Boolean) {
        sessionController.setAmbientAutoEnabled(enabled)
        val snap = sessionController.uiState.value.session
        if (snap.status == SessionStatus.ACTIVE) {
            val text = if (enabled) {
                "手机麦常驻监听中 · 主动思考开启中"
            } else {
                "手机麦监听中 · 常驻思考已静音"
            }
            serviceController.syncNotificationState(statusText = text, ambientMuted = !enabled)
        }
    }

    suspend fun endExclusiveSession() {
        val endingSid = sessionController.uiState.value.session.sessionId
        val endingCfg = _endpointConfig.value
        sessionRuntime.endSession()
        appScope.launch {
            if (!endingSid.isNullOrBlank()) {
                dailyMemoryRepository.enqueueReviewJob(endingSid, originEndpoint = endingCfg.httpUrl)
                val jobCfg = _endpointConfig.value
                dailyMemoryRepository.processPendingReviewJobs(
                    reviewRepository,
                    reviewApi.pinnedTo(jobCfg.httpUrl, jobCfg.authToken),
                    currentEndpoint = jobCfg.httpUrl,
                )
            }
            syncSecondBrainWithGateway()
            delay(2_500L)
            syncSecondBrainWithGateway()
        }
    }

    fun updateEndpointConfig(wsUrl: String, httpUrl: String, authToken: String) {
        val cleanWs = wsUrl.trim().ifEmpty { "ws://127.0.0.1:8000" }
        val cleanHttp = httpUrl.trim().ifEmpty { deriveHttpUrl(cleanWs) }
        val cleanToken = authToken.trim()
        val prevWs = _endpointConfig.value.wsUrl
        val prevHttp = _endpointConfig.value.httpUrl
        val prevVid = syncCursorStore.getVaultId()
        val wsChanged = prevWs.trim().trimEnd('/') != cleanWs.trim().trimEnd('/')
        val endpointChanged = prevHttp.trim().trimEnd('/') != cleanHttp.trim().trimEnd('/') || wsChanged
        if (endpointChanged) {
            endpointEpoch.incrementAndGet()
            val activeSid = sessionController.uiState.value.session.sessionId
            if (!activeSid.isNullOrBlank()) {
                syncCursorStore.recordReviewJobOrigin(activeSid, prevVid, prevHttp)
                sessionPinnedWsUrls.putIfAbsent(activeSid, prevWs.trim().trimEnd('/'))
            }
            syncCursorStore.freezeUnboundReviewJobsToOrigin(prevVid, prevHttp)
            // R8-P1-1 / R8-P1-2: Reset transport connection state cleanly (`needsReconnectOnResume=true`)
            // and invalidate any in-flight syncs via endpointEpoch before purging the old vault mirror!
            sessionController.disconnectTransportForEndpointSwitch()
            syncCursorStore.resetActiveVaultMirror("")
            sessionController.clearLatestAutoSavedMemory()
            sessionController.replaceInsightCards(emptyList())
        }
        prefs.edit()
            .putString(KEY_WS_URL, cleanWs)
            .putString(KEY_HTTP_URL, cleanHttp)
            .apply()
        tokenStore.saveToken(cleanToken)
        _endpointConfig.value = GatewayEndpointConfig(cleanWs, cleanHttp, cleanToken)
        _gatewayHealthOnline.value = null
        if (endpointChanged) {
            healthProbeJob?.cancel()
            appScope.launch {
                if (sessionController.uiState.value.session.status == SessionStatus.ACTIVE) {
                    pauseExclusiveSession()
                }
                dailyMemoryRepository.resetMirrorForEndpointSwitch()
                val existingSids = database.sessionDao().observeAll().first().map { it.sessionId }
                syncCursorStore.bindUnboundSessionsToOrigin(existingSids, prevVid, prevHttp)
                refreshGatewayHealth()
            }
        } else {
            refreshGatewayHealth()
        }
    }

    fun refreshGatewayHealth() {
        healthProbeJob?.cancel()
        healthProbeJob = appScope.launch {
            val online = reviewApi.checkHealth()
            _gatewayHealthOnline.value = online
            if (online) {
                syncSecondBrainWithGateway()
            }
        }
    }

    fun startVoiceprintEnrollment() {
        appScope.launch {
            sessionRuntime.withMicLock {
                if (enrollmentJob?.isActive == true) return@withMicLock
                if (micOwner == MicOwner.SESSION || sessionController.uiState.value.session.status == SessionStatus.ACTIVE) {
                    _enrollmentState.value = _enrollmentState.value.copy(
                        enrolling = false,
                        statusMessage = "请先暂停或结束当前监听 Session，再录入声纹",
                    )
                    return@withMicLock
                }
                sessionRuntime.setMicOwnerInternal(MicOwner.ENROLLMENT)
                enroller.reset()
                _enrollmentState.value = EnrollmentUiState(
                    enrolling = true,
                    progressFraction = 0f,
                    enrolled = false,
                    statusMessage = "请以正常语速朗读约 30 秒…",
                )
                enrollmentJob = appScope.launch {
                    try {
                        audioSource.capture(AudioCaptureConfig()).collect { frame ->
                            if (frame.track != com.telecue.app.audio.AudioTrackKind.MIC) return@collect
                            enroller.appendPcm(frame.pcm16)
                            _enrollmentState.value = _enrollmentState.value.copy(
                                progressFraction = enroller.progressFraction,
                                statusMessage = "本地声纹采集中：${(enroller.progressFraction * 100).toInt()}%",
                            )
                            if (enroller.isReady) {
                                val embedding = enroller.finalizeEmbedding()
                                if (embedding != null) {
                                    // R2-P1-04: Invalidate previous origin/vault binding BEFORE persisting new embedding
                                    // and fence async enrollment completions with monotonic enrollmentSyncGen!
                                    val syncGen = enrollmentSyncGen.incrementAndGet()
                                    prefs.edit()
                                        .remove(KEY_VOICEPRINT_ORIGIN_HTTP)
                                        .remove(KEY_VOICEPRINT_ORIGIN_WS)
                                        .remove(KEY_VOICEPRINT_VAULT_ID)
                                        .apply()
                                    profileRepository.saveVoiceprintEmbedding(embedding)
                                    val enrollCfg = _endpointConfig.value
                                    val cleanHttp = enrollCfg.httpUrl.trim().trimEnd('/')
                                    val cleanWs = enrollCfg.wsUrl.trim().trimEnd('/')
                                    val expectedVid = syncCursorStore.getVaultId().ifBlank { null }
                                    _enrollmentState.value = EnrollmentUiState(
                                        enrolling = false,
                                        progressFraction = 1f,
                                        enrolled = true,
                                        statusMessage = "本地声纹已保存（正在同步 40 维特征向量到当前网关…）",
                                    )
                                    appScope.launch {
                                        val syncedVid = reviewApi.pinnedTo(enrollCfg.httpUrl, enrollCfg.authToken, expectedVid)
                                            .enrollSpeakerVoiceprintReturningVaultId(
                                                embedding = embedding,
                                                modelId = OnDeviceVoiceprintExtractor.MODEL_LOGMEL_PROSODY_V3,
                                            )
                                        if (enrollmentSyncGen.get() != syncGen) {
                                            return@launch
                                        }
                                        if (!syncedVid.isNullOrBlank()) {
                                            prefs.edit()
                                                .putString(KEY_VOICEPRINT_ORIGIN_HTTP, cleanHttp)
                                                .putString(KEY_VOICEPRINT_ORIGIN_WS, cleanWs)
                                                .putString(KEY_VOICEPRINT_VAULT_ID, syncedVid)
                                                .apply()
                                            _enrollmentState.value = EnrollmentUiState(
                                                enrolling = false,
                                                progressFraction = 1f,
                                                enrolled = true,
                                                statusMessage = "本地声纹已录入并同步至当前网关（仅存特征向量，原声已销毁）",
                                            )
                                        } else {
                                            prefs.edit()
                                                .remove(KEY_VOICEPRINT_ORIGIN_HTTP)
                                                .remove(KEY_VOICEPRINT_ORIGIN_WS)
                                                .remove(KEY_VOICEPRINT_VAULT_ID)
                                                .apply()
                                            _enrollmentState.value = EnrollmentUiState(
                                                enrolling = false,
                                                progressFraction = 1f,
                                                enrolled = true,
                                                statusMessage = "本地声纹已保存（仅设备端生效，网关离线或未授权，原声已销毁）",
                                            )
                                        }
                                    }
                                } else {
                                    _enrollmentState.value = EnrollmentUiState(
                                        enrolling = false,
                                        progressFraction = 0f,
                                        enrolled = false,
                                        statusMessage = "音量过低，请在安静环境下重新录入",
                                    )
                                }
                                enrollmentJob?.cancel()
                            }
                        }
                    } catch (_: Throwable) {
                        _enrollmentState.value = _enrollmentState.value.copy(
                            enrolling = false,
                            statusMessage = "录入已停止",
                        )
                    } finally {
                        if (micOwner == MicOwner.ENROLLMENT) {
                            sessionRuntime.setMicOwnerInternal(MicOwner.NONE)
                        }
                    }
                }
            }
        }
    }

    fun cancelVoiceprintEnrollment() {
        appScope.launch {
            sessionRuntime.withMicLock {
                stopEnrollmentLocked()
            }
        }
    }

    private suspend fun stopEnrollmentLocked() {
        val job = enrollmentJob
        enrollmentJob = null
        if (job != null) {
            job.cancelAndJoin()
        }
        if (micOwner == MicOwner.ENROLLMENT) {
            audioSource.stop()
            sessionRuntime.setMicOwnerInternal(MicOwner.NONE)
        }
        enroller.reset()
        if (_enrollmentState.value.enrolling) {
            _enrollmentState.value = _enrollmentState.value.copy(
                enrolling = false,
                progressFraction = 0f,
                statusMessage = "已停止声纹录入",
            )
        }
    }

    private fun loadPersistedInsightInbox(): List<SecondBrainInsightCard> {
        val raw = prefs.getString(KEY_INSIGHT_INBOX_JSON, null)?.takeIf { it.isNotBlank() } ?: return emptyList()
        return runCatching {
            inboxJson.parseToJsonElement(raw).jsonArray.mapNotNull { el ->
                val c = el.jsonObject
                val cardId = c["cardId"]?.jsonPrimitive?.content.orEmpty()
                val sessionId = c["sessionId"]?.jsonPrimitive?.content.orEmpty()
                if (cardId.isBlank() || sessionId.isBlank()) return@mapNotNull null
                SecondBrainInsightCard(
                    cardId = cardId,
                    traceId = c["traceId"]?.jsonPrimitive?.content.orEmpty(),
                    sessionId = sessionId,
                    triggerTurnId = c["triggerTurnId"]?.jsonPrimitive?.content.orEmpty(),
                    kind = c["kind"]?.jsonPrimitive?.content ?: "voice_answer",
                    headline = c["headline"]?.jsonPrimitive?.content.orEmpty(),
                    summary = c["summary"]?.jsonPrimitive?.content.orEmpty(),
                    keyPoints = c["keyPoints"]?.jsonArray?.mapNotNull { it.jsonPrimitive.content } ?: emptyList(),
                    suggestedAction = c["suggestedAction"]?.jsonPrimitive?.content.orEmpty(),
                    contextVersion = c["contextVersion"]?.jsonPrimitive?.intOrNull ?: 1,
                    createdAtMs = c["createdAtMs"]?.jsonPrimitive?.longOrNull ?: 0L,
                    channel = c["channel"]?.jsonPrimitive?.content ?: "slow",
                )
            }.take(30)
        }.getOrDefault(emptyList())
    }

    private fun savePersistedInsightInbox(cards: List<SecondBrainInsightCard>) {
        val serialized = buildJsonArray {
            cards.take(30).forEach { c ->
                add(
                    buildJsonObject {
                        put("cardId", c.cardId)
                        put("traceId", c.traceId)
                        put("sessionId", c.sessionId)
                        put("triggerTurnId", c.triggerTurnId)
                        put("kind", c.kind)
                        put("headline", c.headline)
                        put("summary", c.summary)
                        put("keyPoints", buildJsonArray { c.keyPoints.forEach { add(it) } })
                        put("suggestedAction", c.suggestedAction)
                        put("contextVersion", c.contextVersion)
                        put("createdAtMs", c.createdAtMs)
                        put("channel", c.channel)
                    },
                )
            }
        }.toString()
        prefs.edit().putString(KEY_INSIGHT_INBOX_JSON, serialized).commit()
    }

    private fun loadEndpointConfig(): GatewayEndpointConfig {
        val ws = prefs.getString(KEY_WS_URL, "ws://127.0.0.1:8000") ?: "ws://127.0.0.1:8000"
        val http = prefs.getString(KEY_HTTP_URL, deriveHttpUrl(ws)) ?: deriveHttpUrl(ws)
        val token = tokenStore.loadToken()
        return GatewayEndpointConfig(ws, http, token)
    }

    private fun deriveHttpUrl(wsUrl: String): String =
        when {
            wsUrl.startsWith("wss://") -> "https://" + wsUrl.removePrefix("wss://")
            wsUrl.startsWith("ws://") -> "http://" + wsUrl.removePrefix("ws://")
            else -> wsUrl
        }

    companion object {
        private val enrollmentSyncGen = java.util.concurrent.atomic.AtomicLong(0L)
        private const val KEY_WS_URL = "gateway_ws_url"
        private const val KEY_HTTP_URL = "gateway_http_url"
        private const val KEY_AUTH_TOKEN = "gateway_auth_token"
        private const val KEY_INSIGHT_INBOX_JSON = "second_brain_insight_inbox_v2"
        private const val KEY_VOICEPRINT_ORIGIN_HTTP = "voiceprint_origin_http"
        private const val KEY_VOICEPRINT_ORIGIN_WS = "voiceprint_origin_ws"
        private const val KEY_VOICEPRINT_VAULT_ID = "voiceprint_vault_id"
        private const val MAX_PINNED_SESSION_URLS = 256
    }
}

class TelecueApplication : Application() {
    lateinit var container: TelecueAppContainer
        private set

    override fun onCreate() {
        super.onCreate()
        container = TelecueAppContainer(this)
    }
}
