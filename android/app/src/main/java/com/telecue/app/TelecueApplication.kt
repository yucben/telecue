package com.telecue.app

import android.app.Application
import android.content.Context
import com.telecue.app.audio.AndroidAudioInterruptionObserver
import com.telecue.app.audio.AudioCaptureConfig
import com.telecue.app.audio.BuiltInMicAudioStreamSource
import com.telecue.app.audio.VadSegmenter
import com.telecue.app.cue.CueArbiter
import com.telecue.app.data.SellerProfileRepository
import com.telecue.app.data.db.TelecueDatabase
import com.telecue.app.domain.SessionStatus
import com.telecue.app.network.OkHttpGatewayClient
import com.telecue.app.review.OkHttpReviewGatewayApi
import com.telecue.app.review.SellerReviewRepository
import com.telecue.app.session.SessionController
import com.telecue.app.shadow.OwnerVoiceprintEnroller
import com.telecue.app.shadow.ShadowModeCoordinator
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.launch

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
 * Owns Room DB, exclusive microphone coordination, process-scoped interruption observer,
 * live SessionController, and Seller review repository.
 */
class TelecueAppContainer(private val appContext: Context) {
    private val prefs = appContext.getSharedPreferences("telecue_config", Context.MODE_PRIVATE)
    val appScope: CoroutineScope = CoroutineScope(SupervisorJob() + Dispatchers.Main.immediate)

    val database: TelecueDatabase = TelecueDatabase.build(appContext)
    val profileRepository: SellerProfileRepository = SellerProfileRepository(database.sellerProfileDao())
    val reviewRepository: SellerReviewRepository = SellerReviewRepository(
        reviewDao = database.sessionReviewDao(),
        utteranceDao = database.utteranceDao(),
        cueDao = database.cueDao(),
        profileRepository = profileRepository,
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
        vadSegmenter = VadSegmenter(),
        cueArbiter = CueArbiter(),
        onSessionReset = { shadowCoordinator.resetForNewSession() },
        onSpeechSegmentCaptured = { _, segment -> shadowCoordinator.recordSpeechSegment(segment) },
        onUtterancePersisted = { utterance -> shadowCoordinator.processUtteranceInShadow(utterance) },
    )

    // Process-scoped interruption observer survives Activity rotation/destroy while listening continues.
    val interruptionObserver: AndroidAudioInterruptionObserver = AndroidAudioInterruptionObserver(
        context = appContext,
        ownAudioSessionIdProvider = { audioSource.activeAudioSessionId },
        onSignal = { signal ->
            appScope.launch {
                sessionController.onInterruptionSignal(signal)
            }
        },
    )

    @Volatile
    var micOwner: MicOwner = MicOwner.NONE
        private set

    private val enroller = OwnerVoiceprintEnroller()
    private var enrollmentJob: Job? = null
    private val _enrollmentState = MutableStateFlow(EnrollmentUiState())
    val enrollmentState: StateFlow<EnrollmentUiState> = _enrollmentState.asStateFlow()

    init {
        interruptionObserver.start()
        appScope.launch {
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

    fun startExclusiveSession() {
        if (micOwner == MicOwner.ENROLLMENT) {
            cancelVoiceprintEnrollment()
        }
        micOwner = MicOwner.SESSION
        refreshInterruptionObserverAfterPermissions()
        appScope.launch {
            sessionController.startSession(appScope)
        }
    }

    fun releaseSessionMicOwnership() {
        if (micOwner == MicOwner.SESSION) {
            micOwner = MicOwner.NONE
        }
    }

    fun updateEndpointConfig(wsUrl: String, httpUrl: String, authToken: String) {
        val cleanWs = wsUrl.trim().ifEmpty { "ws://127.0.0.1:8000" }
        val cleanHttp = httpUrl.trim().ifEmpty { deriveHttpUrl(cleanWs) }
        val cleanToken = authToken.trim()
        prefs.edit()
            .putString(KEY_WS_URL, cleanWs)
            .putString(KEY_HTTP_URL, cleanHttp)
            .putString(KEY_AUTH_TOKEN, cleanToken)
            .apply()
        _endpointConfig.value = GatewayEndpointConfig(cleanWs, cleanHttp, cleanToken)
    }

    fun startVoiceprintEnrollment() {
        if (enrollmentJob?.isActive == true) return
        // Exclusive recorder ownership: never hijack microphone from an active Session.
        if (micOwner == MicOwner.SESSION || sessionController.uiState.value.session.status == SessionStatus.ACTIVE) {
            _enrollmentState.value = _enrollmentState.value.copy(
                enrolling = false,
                statusMessage = "请先暂停或结束当前监听 Session，再录入声纹",
            )
            return
        }
        micOwner = MicOwner.ENROLLMENT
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
                    enroller.appendPcm(frame.pcm16)
                    _enrollmentState.value = _enrollmentState.value.copy(
                        progressFraction = enroller.progressFraction,
                        statusMessage = "本地声纹采集中：${(enroller.progressFraction * 100).toInt()}%",
                    )
                    if (enroller.isReady) {
                        val embedding = enroller.finalizeEmbedding()
                        audioSource.stop()
                        micOwner = MicOwner.NONE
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
                audioSource.stop()
                if (micOwner == MicOwner.ENROLLMENT) micOwner = MicOwner.NONE
                _enrollmentState.value = _enrollmentState.value.copy(
                    enrolling = false,
                    statusMessage = "录入已停止",
                )
            }
        }
    }

    fun cancelVoiceprintEnrollment() {
        enrollmentJob?.cancel()
        enrollmentJob = null
        if (micOwner == MicOwner.ENROLLMENT) {
            audioSource.stop()
            micOwner = MicOwner.NONE
        }
        enroller.reset()
        _enrollmentState.value = _enrollmentState.value.copy(
            enrolling = false,
            progressFraction = 0f,
            statusMessage = "已取消声纹录入",
        )
    }

    private fun loadEndpointConfig(): GatewayEndpointConfig {
        val ws = prefs.getString(KEY_WS_URL, "ws://127.0.0.1:8000") ?: "ws://127.0.0.1:8000"
        val http = prefs.getString(KEY_HTTP_URL, deriveHttpUrl(ws)) ?: deriveHttpUrl(ws)
        val token = prefs.getString(KEY_AUTH_TOKEN, "") ?: ""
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
