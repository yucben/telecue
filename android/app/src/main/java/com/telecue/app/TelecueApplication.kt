package com.telecue.app

import android.app.Application
import android.content.Context
import com.telecue.app.audio.AndroidAudioInterruptionObserver
import com.telecue.app.audio.AndroidListeningServiceController
import com.telecue.app.audio.AudioCaptureConfig
import com.telecue.app.audio.BuiltInMicAudioStreamSource
import com.telecue.app.audio.RmsEnergySpeechDetector
import com.telecue.app.audio.TelecueNotificationHelper
import com.telecue.app.audio.VadConfig
import com.telecue.app.audio.VadSegmenter
import com.telecue.app.cue.CueArbiter
import com.telecue.app.data.SecureTokenStore
import com.telecue.app.data.SellerProfileRepository
import com.telecue.app.data.db.TelecueDatabase
import com.telecue.app.domain.SessionStatus
import com.telecue.app.network.OkHttpGatewayClient
import com.telecue.app.review.DailyMemoryRepository
import com.telecue.app.review.OkHttpReviewGatewayApi
import com.telecue.app.review.SellerReviewRepository
import com.telecue.app.session.SessionController
import com.telecue.app.session.SessionRuntime
import com.telecue.app.shadow.OwnerVoiceprintEnroller
import com.telecue.app.shadow.ShadowModeCoordinator
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.launch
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
    )

    private val _endpointConfig = MutableStateFlow(loadEndpointConfig())
    val endpointConfig: StateFlow<GatewayEndpointConfig> = _endpointConfig.asStateFlow()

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
    )

    val sessionRuntime: SessionRuntime = SessionRuntime(
        sessionController = sessionController,
        serviceController = AndroidListeningServiceController(appContext),
        runtimeScope = appScope,
        stopEnrollmentLocked = { stopEnrollmentLocked() },
        onBeforeCaptureStart = { refreshInterruptionObserverAfterPermissions() },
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

    private val enroller = OwnerVoiceprintEnroller()
    private var enrollmentJob: Job? = null
    private val _enrollmentState = MutableStateFlow(EnrollmentUiState())
    val enrollmentState: StateFlow<EnrollmentUiState> = _enrollmentState.asStateFlow()

    init {
        TelecueNotificationHelper.ensureHeadsUpChannel(appContext)
        interruptionObserver.start()
        appScope.launch {
            sessionRuntime.recoverAfterProcessRestart()
            dailyMemoryRepository.reclaimInterruptedJobsOnStartup()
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
        sessionController.purgeSessionCards(sessionId)
        TelecueNotificationHelper.cancelSessionNotifications(appContext, sessionId)
    }

    suspend fun startExclusiveSession(): Boolean = sessionRuntime.startSession()

    suspend fun resumeExclusiveSession(): Boolean = sessionRuntime.resumeSession()

    suspend fun pauseExclusiveSession() = sessionRuntime.pauseSession()

    suspend fun endExclusiveSession() = sessionRuntime.endSession()

    fun updateEndpointConfig(wsUrl: String, httpUrl: String, authToken: String) {
        val cleanWs = wsUrl.trim().ifEmpty { "ws://127.0.0.1:8000" }
        val cleanHttp = httpUrl.trim().ifEmpty { deriveHttpUrl(cleanWs) }
        val cleanToken = authToken.trim()
        prefs.edit()
            .putString(KEY_WS_URL, cleanWs)
            .putString(KEY_HTTP_URL, cleanHttp)
            .apply()
        tokenStore.saveToken(cleanToken)
        _endpointConfig.value = GatewayEndpointConfig(cleanWs, cleanHttp, cleanToken)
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
                                    profileRepository.saveVoiceprintEmbedding(embedding)
                                    _enrollmentState.value = EnrollmentUiState(
                                        enrolling = false,
                                        progressFraction = 1f,
                                        enrolled = true,
                                        statusMessage = "本地声纹录入成功（原声已销毁）",
                                    )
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
        private const val KEY_WS_URL = "gateway_ws_url"
        private const val KEY_HTTP_URL = "gateway_http_url"
        private const val KEY_AUTH_TOKEN = "gateway_auth_token"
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
