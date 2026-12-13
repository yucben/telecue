package com.telecue.app

import android.Manifest
import android.app.Activity
import android.content.Context
import android.content.Intent
import android.content.pm.PackageManager
import android.media.projection.MediaProjectionConfig
import android.media.projection.MediaProjectionManager
import android.os.Build
import android.os.Bundle
import androidx.activity.ComponentActivity
import androidx.activity.compose.setContent
import androidx.activity.result.contract.ActivityResultContracts
import androidx.compose.foundation.background
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.foundation.verticalScroll
import androidx.compose.material3.Button
import androidx.compose.material3.ButtonDefaults
import androidx.compose.material3.LinearProgressIndicator
import androidx.compose.material3.OutlinedButton
import androidx.compose.material3.OutlinedTextField
import androidx.compose.material3.Surface
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.collectAsState
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.rememberCoroutineScope
import androidx.compose.runtime.setValue
import androidx.compose.ui.Modifier
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import androidx.core.content.ContextCompat
import com.telecue.app.audio.AndroidAudioInterruptionObserver
import com.telecue.app.audio.InternalAudioProjectionBridge
import com.telecue.app.audio.TelecueListeningService
import com.telecue.app.cue.CueSlotState
import com.telecue.app.data.db.CueEntity
import com.telecue.app.data.db.MemoryFactEntity
import com.telecue.app.data.db.UtteranceEntity
import com.telecue.app.domain.CommitmentStatus
import com.telecue.app.domain.CueFeedback
import com.telecue.app.domain.PauseReason
import com.telecue.app.domain.PowerMode
import com.telecue.app.domain.SellerProfile
import com.telecue.app.domain.SessionState
import com.telecue.app.domain.SessionStatus
import com.telecue.app.review.DeepAssistResult
import com.telecue.app.review.SessionReviewData
import com.telecue.app.review.renderSellerReviewMarkdown
import java.util.UUID
import com.telecue.app.ui.GlanceableCueSection
import com.telecue.app.ui.SellerReviewScreen
import com.telecue.app.ui.theme.AccentAmber
import com.telecue.app.ui.theme.AccentCyan
import com.telecue.app.ui.theme.AmoledBlack
import com.telecue.app.ui.theme.DangerRed
import com.telecue.app.ui.theme.SurfaceElevated
import com.telecue.app.ui.theme.TelecueTheme
import com.telecue.app.ui.theme.TextMuted
import com.telecue.app.ui.theme.TextPrimary
import kotlinx.coroutines.launch

private enum class TelecueTab {
    LIVE,
    REVIEW,
    PROFILE,
}

class MainActivity : ComponentActivity() {
    private lateinit var container: TelecueAppContainer
    private var notificationPermissionPrompted = false

    override fun onResume() {
        super.onResume()
        if (::container.isInitialized) {
            container.isUiForeground.set(true)
            container.refreshGatewayHealth()
        }
    }

    override fun onPause() {
        if (::container.isInitialized) {
            container.isUiForeground.set(false)
        }
        super.onPause()
    }

    private var pendingAfterPermission: (() -> Unit)? = null

    private val permissionLauncher = registerForActivityResult(
        ActivityResultContracts.RequestMultiplePermissions(),
    ) { results ->
        container.refreshInterruptionObserverAfterPermissions()
        val micGranted = results[Manifest.permission.RECORD_AUDIO] == true || hasMicPermission()
        if (micGranted) {
            pendingAfterPermission?.invoke()
        }
        pendingAfterPermission = null
    }

    private val mediaProjectionLauncher = registerForActivityResult(
        ActivityResultContracts.StartActivityForResult(),
    ) { result ->
        val data = result.data
        if (result.resultCode == Activity.RESULT_OK && data != null) {
            TelecueListeningService.enablePlaybackCapture(this, result.resultCode, data)
        }
    }

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        container = (application as TelecueApplication).container
        container.refreshInterruptionObserverAfterPermissions()

        setContent {
            TelecueTheme {
                TelecueShellScreen(
                    container = container,
                    onEnsurePermissions = { action -> runWithAudioPermissions(action) },
                    onRequestPlaybackCapture = { requestInternalAudioCapture() },
                )
            }
        }
    }

    private fun requestInternalAudioCapture() {
        runWithAudioPermissions {
            val mpm = getSystemService(Context.MEDIA_PROJECTION_SERVICE) as? MediaProjectionManager ?: return@runWithAudioPermissions
            val intent = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.UPSIDE_DOWN_CAKE) {
                mpm.createScreenCaptureIntent(MediaProjectionConfig.createConfigForDefaultDisplay())
            } else {
                mpm.createScreenCaptureIntent()
            }
            mediaProjectionLauncher.launch(intent)
        }
    }

    private fun hasMicPermission(): Boolean =
        ContextCompat.checkSelfPermission(this, Manifest.permission.RECORD_AUDIO) == PackageManager.PERMISSION_GRANTED

    private fun needsNotificationPermission(): Boolean =
        Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU &&
            ContextCompat.checkSelfPermission(this, Manifest.permission.POST_NOTIFICATIONS) != PackageManager.PERMISSION_GRANTED

    private fun runWithAudioPermissions(onGranted: () -> Unit) {
        if (hasMicPermission() && (!needsNotificationPermission() || notificationPermissionPrompted)) {
            container.refreshInterruptionObserverAfterPermissions()
            onGranted()
            return
        }
        val required = buildList {
            if (!hasMicPermission()) {
                add(Manifest.permission.RECORD_AUDIO)
                add(Manifest.permission.READ_PHONE_STATE)
            }
            if (needsNotificationPermission()) {
                notificationPermissionPrompted = true
                add(Manifest.permission.POST_NOTIFICATIONS)
            }
        }
        if (required.isEmpty()) {
            container.refreshInterruptionObserverAfterPermissions()
            onGranted()
            return
        }
        pendingAfterPermission = onGranted
        permissionLauncher.launch(required.toTypedArray())
    }
}

@Composable
fun TelecueShellScreen(
    container: TelecueAppContainer,
    onEnsurePermissions: (() -> Unit) -> Unit,
    onRequestPlaybackCapture: () -> Unit,
) {
    val context = LocalContext.current
    val uiScope = rememberCoroutineScope()
    val liveUi by container.sessionController.uiState.collectAsState()
    val playbackCaptureActive by InternalAudioProjectionBridge.isActiveFlow.collectAsState()
    val endpointCfg by container.endpointConfig.collectAsState()
    val gatewayOnline by container.gatewayHealthOnline.collectAsState()
    val enrollment by container.enrollmentState.collectAsState()
    val sessions by container.database.sessionDao().observeAll().collectAsState(initial = emptyList())
    val secondBrainMemories by container.database.memoryFactDao().observeSecondBrainFeed().collectAsState(initial = emptyList())

    var activeTab by remember { mutableStateOf(TelecueTab.LIVE) }
    var showKnowledgeSubTab by remember { mutableStateOf(false) }
    var memorySyncing by remember { mutableStateOf(false) }
    var sellerProfile by remember { mutableStateOf(SellerProfile()) }
    var lastApprovedTopicForUndo by remember { mutableStateOf<String?>(null) }
    var selectedReviewSessionId by remember { mutableStateOf<String?>(null) }
    var reviewData by remember { mutableStateOf<SessionReviewData?>(null) }
    var dismissedCues by remember { mutableStateOf<List<CueEntity>>(emptyList()) }
    var deepAssistLoading by remember { mutableStateOf(false) }
    var deepAssistResult by remember { mutableStateOf<DeepAssistResult?>(null) }
    var noteSaving by remember { mutableStateOf(false) }
    var noteBanner by remember { mutableStateOf<String?>(null) }

    LaunchedEffect(Unit) {
        sellerProfile = container.profileRepository.loadOrDefault()
    }

    LaunchedEffect(activeTab, selectedReviewSessionId, sessions) {
        if (activeTab == TelecueTab.REVIEW) {
            container.syncSecondBrainWithGateway()
            val targetId = selectedReviewSessionId ?: liveUi.session.sessionId ?: sessions.firstOrNull()?.sessionId
            if (targetId != null) {
                reviewData = container.loadSessionReviewSafely(
                    sessionId = targetId,
                    preferCachedOnline = true,
                )
                dismissedCues = container.reviewRepository.listUnreviewedDismissedCues(targetId)
            } else {
                reviewData = null
                dismissedCues = emptyList()
            }
        }
    }

    Surface(
        modifier = Modifier.fillMaxSize(),
        color = AmoledBlack,
    ) {
        Column(
            modifier = Modifier
                .fillMaxSize()
                .background(AmoledBlack)
                .padding(20.dp),
            verticalArrangement = Arrangement.spacedBy(16.dp),
        ) {
            Column {
                Text(
                    text = "TELECUE",
                    color = AccentCyan,
                    fontSize = 14.sp,
                    fontWeight = FontWeight.Bold,
                )
                Text(
                    text = statusBanner(liveUi.session),
                    color = if (liveUi.session.pauseReason == PauseReason.SYSTEM_INTERRUPTED) {
                        AccentAmber
                    } else {
                        TextPrimary
                    },
                    fontSize = 18.sp,
                    fontWeight = FontWeight.SemiBold,
                )
                val connStatus = when {
                    liveUi.connected -> "网关已连接（实时收音中） · ${endpointCfg.wsUrl}"
                    liveUi.reconnecting -> "弱网重连中（内存缓存 ${liveUi.bufferedAudioBytes / 1024} KB）"
                    gatewayOnline == true -> "网关在线（待命，点「开始会话」开启收音） · ${endpointCfg.wsUrl}"
                    gatewayOnline == false -> "网关不可达 · ${endpointCfg.wsUrl}"
                    else -> "正在检测网关… · ${endpointCfg.wsUrl}"
                }
                val connColor = when {
                    liveUi.connected || gatewayOnline == true -> AccentCyan
                    liveUi.reconnecting -> AccentAmber
                    gatewayOnline == false -> DangerRed
                    else -> TextMuted
                }
                Text(text = connStatus, color = connColor, fontSize = 12.sp)
                liveUi.lastError?.let { err ->
                    Text(text = "异常：$err", color = DangerRed, fontSize = 12.sp)
                }
            }

            Row(
                modifier = Modifier.fillMaxWidth(),
                horizontalArrangement = Arrangement.spacedBy(8.dp),
            ) {
                OutlinedButton(onClick = { activeTab = TelecueTab.LIVE }, modifier = Modifier.weight(1f)) {
                    Text("实时")
                }
                OutlinedButton(onClick = { activeTab = TelecueTab.REVIEW }, modifier = Modifier.weight(1f)) {
                    Text("复盘")
                }
                OutlinedButton(onClick = { activeTab = TelecueTab.PROFILE }, modifier = Modifier.weight(1f)) {
                    Text("Profile")
                }
            }

            when (activeTab) {
                TelecueTab.LIVE -> {
                    Column(
                        modifier = Modifier
                            .fillMaxWidth()
                            .weight(1f)
                            .verticalScroll(rememberScrollState()),
                        verticalArrangement = Arrangement.spacedBy(12.dp),
                    ) {
                        SessionControlsBar(
                            state = liveUi.session,
                            canManuallyResume = liveUi.canManuallyResume,
                            onStart = {
                                onEnsurePermissions {
                                    container.appScope.launch {
                                        container.startExclusiveSession()
                                    }
                                }
                            },
                            onPause = {
                                container.appScope.launch {
                                    container.pauseExclusiveSession()
                                }
                            },
                            onResume = {
                                onEnsurePermissions {
                                    container.appScope.launch {
                                        container.resumeExclusiveSession()
                                    }
                                }
                            },
                            onEnd = {
                                val endedId = liveUi.session.sessionId
                                container.appScope.launch {
                                    container.endExclusiveSession()
                                    selectedReviewSessionId = endedId
                                    activeTab = TelecueTab.REVIEW
                                }
                            },
                        )
                        Row(
                            modifier = Modifier.fillMaxWidth(),
                            horizontalArrangement = Arrangement.spacedBy(8.dp),
                        ) {
                            if (playbackCaptureActive) {
                                Button(
                                    onClick = { TelecueListeningService.disablePlaybackCapture(context) },
                                    modifier = Modifier.weight(1.3f),
                                    colors = ButtonDefaults.buttonColors(
                                        containerColor = AccentCyan,
                                        contentColor = AmoledBlack,
                                    ),
                                ) {
                                    Text("耳机内录双轨已开（点此关）", fontSize = 12.sp)
                                }
                            } else {
                                OutlinedButton(
                                    onClick = { onRequestPlaybackCapture() },
                                    modifier = Modifier.weight(1.3f),
                                ) {
                                    Text("开启耳机内录（听抖音/会议）", fontSize = 12.sp)
                                }
                            }
                            OutlinedButton(
                                onClick = {
                                    container.appScope.launch {
                                        container.sessionController.setAmbientAutoEnabled(!liveUi.ambientAutoEnabled)
                                    }
                                },
                                modifier = Modifier.weight(1f),
                            ) {
                                Text(
                                    text = if (liveUi.ambientAutoEnabled) "常驻思考：开启" else "常驻思考：静音",
                                    color = if (liveUi.ambientAutoEnabled) AccentCyan else TextMuted,
                                    fontSize = 12.sp,
                                )
                            }
                        }
                        Text(
                            text = "说明：麦克风与耳机内录已物理分轨（被动刷视频不乱弹窗，开口提问或遇谈判异议自动响应，切后台可弹顶部横幅通知）。",
                            color = TextMuted,
                            fontSize = 11.sp,
                        )
                        GlanceableCueSection(
                            slotState = liveUi.cueSlot,
                            canTriggerRescue = liveUi.session.status == SessionStatus.ACTIVE,
                            onManualRescue = {
                                container.appScope.launch {
                                    container.sessionController.triggerManualRescue()
                                }
                            },
                            onSwipeDismiss = {
                                container.appScope.launch {
                                    container.sessionController.dismissActiveCue("swiped_left")
                                }
                            },
                            onToggleBookmark = {
                                container.appScope.launch {
                                    container.sessionController.toggleActiveBookmark()
                                }
                            },
                            onFeedback = { fb: CueFeedback ->
                                container.appScope.launch {
                                    container.sessionController.setActiveFeedback(fb)
                                }
                            },
                            onCueDisplayed = { cueId ->
                                container.appScope.launch {
                                    container.sessionController.markCueRendered(cueId)
                                }
                            },
                            onAdvanceTopic = {
                                container.appScope.launch {
                                    container.sessionController.advanceTopicContext()
                                }
                            },
                            assistedSuggestion = liveUi.assistedSuggestion,
                            onExpandAssisted = {
                                container.appScope.launch {
                                    container.sessionController.expandAssistedSuggestion()
                                }
                            },
                        )
                        Row(
                            modifier = Modifier.fillMaxWidth(),
                            horizontalArrangement = Arrangement.spacedBy(8.dp),
                        ) {
                            OutlinedButton(
                                onClick = {
                                    val sid = liveUi.session.sessionId ?: sessions.firstOrNull()?.sessionId ?: "ad_hoc"
                                    uiScope.launch {
                                        deepAssistLoading = true
                                        val activeEpoch = container.database.sessionDao().getById(sid)?.topicEpoch ?: 1
                                        val dbUtts = container.database.utteranceDao().listForSession(sid)
                                            .filter { it.topicEpoch == activeEpoch }
                                        val fallbackUtts = if (dbUtts.isEmpty() && liveUi.liveTranscriptLines.isNotEmpty()) {
                                            liveUi.liveTranscriptLines.mapIndexed { idx, txt ->
                                                UtteranceEntity(
                                                    utteranceId = "live_$idx",
                                                    sessionId = sid,
                                                    text = txt,
                                                    speakerRole = "UNCERTAIN",
                                                    startMs = idx * 1000L,
                                                    endMs = (idx + 1) * 1000L,
                                                    isFinal = true,
                                                    topicEpoch = activeEpoch,
                                                )
                                            }
                                        } else {
                                            dbUtts
                                        }
                                        val cueLines = when (val s = liveUi.cueSlot) {
                                            is CueSlotState.Showing -> listOfNotNull(s.cue.line1, s.cue.line2)
                                            else -> emptyList()
                                        }
                                        val (allowed, fetchedAssist) = container.executeDeepAssistSafely(
                                            sessionId = sid,
                                            utterances = fallbackUtts,
                                            profile = sellerProfile,
                                            currentCueLines = cueLines,
                                        )
                                        deepAssistResult = if (!allowed) {
                                            DeepAssistResult(
                                                headline = "已隔离原网关会话",
                                                conceptBreakdown = "该会话录自另一网关，请切回原网关或开启新会话后再请求深度解答。",
                                                keyPoints = emptyList(),
                                                suggestedReply = "",
                                                channel = "fallback",
                                            )
                                        } else {
                                            fetchedAssist ?: DeepAssistResult(
                                                headline = "未能获取深度解答",
                                                conceptBreakdown = "请确认网关在线且已转写出几句内容后再试。",
                                                keyPoints = emptyList(),
                                                suggestedReply = "",
                                                channel = "fallback",
                                            )
                                        }
                                        deepAssistLoading = false
                                    }
                                },
                                enabled = !deepAssistLoading,
                                modifier = Modifier.weight(1f),
                            ) {
                                Text(if (deepAssistLoading) "深挖中…" else "深度展开（慢脑）")
                            }
                            OutlinedButton(
                                onClick = {
                                    val sid = liveUi.session.sessionId ?: sessions.firstOrNull()?.sessionId ?: "knowledge_inbox"
                                    uiScope.launch {
                                        noteSaving = true
                                        noteBanner = null
                                        val sessionRow = container.database.sessionDao().getById(sid)
                                        val activeEpoch = sessionRow?.topicEpoch ?: 1
                                        val dbUtts = container.database.utteranceDao().listForSession(sid)
                                            .filter { it.topicEpoch == activeEpoch }
                                        val fallbackUtts = if (dbUtts.isEmpty() && liveUi.liveTranscriptLines.isNotEmpty()) {
                                            liveUi.liveTranscriptLines.mapIndexed { idx, txt ->
                                                UtteranceEntity(
                                                    utteranceId = "live_$idx",
                                                    sessionId = sid,
                                                    text = txt,
                                                    speakerRole = "UNCERTAIN",
                                                    startMs = idx * 1000L,
                                                    endMs = (idx + 1) * 1000L,
                                                    isFinal = true,
                                                    topicEpoch = activeEpoch,
                                                )
                                            }
                                        } else {
                                            dbUtts
                                        }
                                        val (allowedNote, note) = container.captureKnowledgeNoteSafely(
                                            sessionId = sid,
                                            utterances = fallbackUtts,
                                            profile = sellerProfile,
                                        )
                                        if (!allowedNote) {
                                            noteBanner = "该会话录自原网关，请切回原网关或开启新会话后再保存知识卡片"
                                        } else if (note != null && note.title.isNotBlank() && note.title != "空白摘录") {
                                            val syncedToGateway = note.memoryId.startsWith("mem_")
                                            val resolvedFactId = note.memoryId.ifBlank {
                                                "kn_${UUID.randomUUID().toString().take(8)}"
                                            }
                                            val saved = container.dailyMemoryRepository.saveKnowledgeNoteFact(
                                                sessionId = sid,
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
                                            )
                                            if (saved) {
                                                noteBanner = if (syncedToGateway) {
                                                    "已存入第二大脑：${note.title}（已同步电脑记忆库，可在「复盘」页查看）"
                                                } else {
                                                    "已保存在本机知识卡：${note.title}（未写入电脑记忆库）"
                                                }
                                            } else {
                                                noteBanner = "该知识卡片已被撤销或请先开启有效会话"
                                            }
                                        } else {
                                            noteBanner = "暂无足够转写内容，请先收听几句再点「记为知识」"
                                        }
                                        noteSaving = false
                                    }
                                },
                                enabled = !noteSaving,
                                modifier = Modifier.weight(1f),
                            ) {
                                Text(if (noteSaving) "提炼中…" else "记为知识")
                            }
                        }
                        liveUi.latestAutoSavedMemory?.let { autoMem ->
                            Column(
                                modifier = Modifier
                                    .fillMaxWidth()
                                    .background(SurfaceElevated, RoundedCornerShape(12.dp))
                                    .padding(12.dp),
                                verticalArrangement = Arrangement.spacedBy(6.dp),
                            ) {
                                Row(
                                    modifier = Modifier.fillMaxWidth(),
                                    horizontalArrangement = Arrangement.SpaceBetween,
                                ) {
                                    Text(
                                        text = "已自动记入第二大脑：${autoMem.title}",
                                        color = AccentCyan,
                                        fontSize = 12.sp,
                                        fontWeight = FontWeight.SemiBold,
                                        modifier = Modifier.weight(1f),
                                    )
                                    Row(horizontalArrangement = Arrangement.spacedBy(6.dp)) {
                                        OutlinedButton(
                                            onClick = {
                                                val undoSid = autoMem.triggerSessionId.ifBlank {
                                                    liveUi.session.sessionId.orEmpty()
                                                }.ifBlank { null }
                                                uiScope.launch {
                                                    container.revokeSecondBrainMemory(
                                                        memoryId = autoMem.memoryId,
                                                        scopeSessionId = undoSid,
                                                    )
                                                    noteBanner = "已撤销本次自动记录：${autoMem.title}"
                                                }
                                            },
                                        ) {
                                            Text("撤销", fontSize = 11.sp)
                                        }
                                        OutlinedButton(
                                            onClick = {
                                                container.sessionController.clearLatestAutoSavedMemory(autoMem.memoryId)
                                            },
                                        ) {
                                            Text("收起", fontSize = 11.sp)
                                        }
                                    }
                                }
                                if (autoMem.summary.isNotBlank()) {
                                    Text(
                                        text = autoMem.summary,
                                        color = TextMuted,
                                        fontSize = 12.sp,
                                    )
                                }
                            }
                        }
                        liveUi.insightLoadingMessage?.let { loadingMsg ->
                            Column(
                                modifier = Modifier
                                    .fillMaxWidth()
                                    .background(SurfaceElevated, RoundedCornerShape(12.dp))
                                    .padding(12.dp),
                            ) {
                                Text(
                                    text = loadingMsg,
                                    color = AccentCyan,
                                    fontSize = 13.sp,
                                    fontWeight = FontWeight.Medium,
                                )
                            }
                        }
                        liveUi.insightCards.take(15).forEach { card ->
                            Column(
                                modifier = Modifier
                                    .fillMaxWidth()
                                    .background(SurfaceElevated, RoundedCornerShape(14.dp))
                                    .padding(14.dp),
                                verticalArrangement = Arrangement.spacedBy(6.dp),
                            ) {
                                Row(
                                    modifier = Modifier.fillMaxWidth(),
                                    horizontalArrangement = Arrangement.SpaceBetween,
                                ) {
                                    Text(
                                        text = if (card.kind == "voice_answer") "第二大脑主动解答" else "第二大脑主动联想",
                                        color = AccentCyan,
                                        fontSize = 12.sp,
                                        fontWeight = FontWeight.Bold,
                                    )
                                    Row(horizontalArrangement = Arrangement.spacedBy(6.dp)) {
                                        OutlinedButton(
                                            onClick = {
                                                uiScope.launch {
                                                    val saved = container.dailyMemoryRepository.saveInsightCardFact(card)
                                                    if (saved) {
                                                        noteBanner = "已存入知识卡片：${card.headline}"
                                                    } else {
                                                        container.sessionController.purgeSessionCards(card.sessionId)
                                                        noteBanner = "原会话已删除，无法保存该卡片"
                                                    }
                                                }
                                            },
                                        ) {
                                            Text("存卡片", fontSize = 11.sp)
                                        }
                                        OutlinedButton(
                                            onClick = { container.dismissSecondBrainCard(card.cardId) },
                                        ) {
                                            Text("收起", fontSize = 11.sp)
                                        }
                                    }
                                }
                                Text(
                                    text = card.headline,
                                    color = TextPrimary,
                                    fontSize = 15.sp,
                                    fontWeight = FontWeight.SemiBold,
                                )
                                if (card.summary.isNotBlank()) {
                                    Text(
                                        text = card.summary,
                                        color = TextMuted,
                                        fontSize = 13.sp,
                                    )
                                }
                                card.keyPoints.forEach { pt ->
                                    Text(
                                        text = "• $pt",
                                        color = TextPrimary,
                                        fontSize = 13.sp,
                                    )
                                }
                                if (card.suggestedAction.isNotBlank()) {
                                    Text(
                                        text = "启发/行动：${card.suggestedAction}",
                                        color = AccentAmber,
                                        fontSize = 13.sp,
                                        fontWeight = FontWeight.Medium,
                                    )
                                }
                            }
                        }
                        noteBanner?.let { banner ->
                            Text(
                                text = banner,
                                color = AccentAmber,
                                fontSize = 12.sp,
                                fontWeight = FontWeight.Medium,
                            )
                        }
                        deepAssistResult?.let { deep ->
                            Column(
                                modifier = Modifier
                                    .fillMaxWidth()
                                    .background(SurfaceElevated, RoundedCornerShape(14.dp))
                                    .padding(14.dp),
                                verticalArrangement = Arrangement.spacedBy(8.dp),
                            ) {
                                Row(
                                    modifier = Modifier.fillMaxWidth(),
                                    horizontalArrangement = Arrangement.SpaceBetween,
                                ) {
                                    Text(
                                        text = "深度解答 · ${deep.channel}",
                                        color = AccentAmber,
                                        fontSize = 13.sp,
                                        fontWeight = FontWeight.Bold,
                                    )
                                    OutlinedButton(onClick = { deepAssistResult = null }) {
                                        Text("收起", fontSize = 12.sp)
                                    }
                                }
                                Text(
                                    text = deep.headline,
                                    color = TextPrimary,
                                    fontSize = 15.sp,
                                    fontWeight = FontWeight.SemiBold,
                                )
                                if (deep.conceptBreakdown.isNotBlank()) {
                                    Text(
                                        text = deep.conceptBreakdown,
                                        color = TextMuted,
                                        fontSize = 13.sp,
                                    )
                                }
                                deep.keyPoints.forEach { pt ->
                                    Text(
                                        text = "• $pt",
                                        color = TextPrimary,
                                        fontSize = 13.sp,
                                    )
                                }
                                if (deep.suggestedReply.isNotBlank()) {
                                    Text(
                                        text = "可直接说：${deep.suggestedReply}",
                                        color = AccentCyan,
                                        fontSize = 13.sp,
                                        fontWeight = FontWeight.Medium,
                                    )
                                }
                            }
                        }
                        Column(
                            modifier = Modifier
                                .fillMaxWidth()
                                .background(SurfaceElevated, RoundedCornerShape(14.dp))
                                .padding(14.dp),
                            verticalArrangement = Arrangement.spacedBy(8.dp),
                        ) {
                            Row(
                                modifier = Modifier.fillMaxWidth(),
                                horizontalArrangement = Arrangement.SpaceBetween,
                            ) {
                                val voiceLabel = when {
                                    liveUi.session.status != SessionStatus.ACTIVE -> "收音待命"
                                    liveUi.powerMode == PowerMode.ACTIVE_SPEECH -> "正在收音"
                                    else -> "监听静音"
                                }
                                Text(
                                    text = "实时听写 · $voiceLabel",
                                    color = AccentCyan,
                                    fontSize = 13.sp,
                                    fontWeight = FontWeight.SemiBold,
                                )
                                Text(
                                    text = "已上传 ${liveUi.uploadedAudioChunks} 段",
                                    color = TextMuted,
                                    fontSize = 12.sp,
                                )
                            }
                            LinearProgressIndicator(
                                progress = { liveUi.micLevel.coerceIn(0f, 1f) },
                                modifier = Modifier
                                    .fillMaxWidth()
                                    .height(4.dp),
                                color = AccentCyan,
                                trackColor = AmoledBlack,
                            )
                            if (liveUi.liveTranscriptLines.isEmpty() && liveUi.livePartialText == null) {
                                Text(
                                    text = if (liveUi.session.status == SessionStatus.ACTIVE) {
                                        "正在监听，请对着手机说话（停顿约 1 秒后出字）…"
                                    } else {
                                        "点击「开始监听」后，这里会实时显示语音转写。"
                                    },
                                    color = TextMuted,
                                    fontSize = 13.sp,
                                )
                            } else {
                                liveUi.liveTranscriptLines.takeLast(6).forEach { line ->
                                    Text(
                                        text = line,
                                        color = TextPrimary,
                                        fontSize = 14.sp,
                                    )
                                }
                                liveUi.livePartialText?.let { partial ->
                                    Text(
                                        text = partial,
                                        color = AccentCyan,
                                        fontSize = 14.sp,
                                    )
                                }
                            }
                        }
                        Text(
                            text = "商业事实护栏：${sellerProfile.pricingBoundaries.firstOrNull() ?: "未配置"}",
                            color = TextMuted,
                            fontSize = 13.sp,
                        )
                        Spacer(modifier = Modifier.height(8.dp))
                    }
                }
                TelecueTab.REVIEW -> {
                    val activeReview = reviewData
                    Column(
                        modifier = Modifier
                            .fillMaxWidth()
                            .weight(1f),
                        verticalArrangement = Arrangement.spacedBy(12.dp),
                    ) {
                        Row(
                            modifier = Modifier.fillMaxWidth(),
                            horizontalArrangement = Arrangement.spacedBy(8.dp),
                        ) {
                            OutlinedButton(
                                onClick = { showKnowledgeSubTab = false },
                                modifier = Modifier.weight(1f),
                            ) {
                                Text(if (!showKnowledgeSubTab) "• 会话复盘" else "会话复盘")
                            }
                            OutlinedButton(
                                onClick = { showKnowledgeSubTab = true },
                                modifier = Modifier.weight(1f),
                            ) {
                                Text(
                                    if (showKnowledgeSubTab) {
                                        "• 第二大脑 (${secondBrainMemories.size})"
                                    } else {
                                        "第二大脑 (${secondBrainMemories.size})"
                                    },
                                )
                            }
                        }
                        if (showKnowledgeSubTab) {
                            Row(
                                modifier = Modifier.fillMaxWidth(),
                                horizontalArrangement = Arrangement.SpaceBetween,
                            ) {
                                Text(
                                    text = "电脑端统一记忆库（自动提炼 + 手动知识卡）",
                                    color = TextMuted,
                                    fontSize = 12.sp,
                                )
                                OutlinedButton(
                                    onClick = {
                                        uiScope.launch {
                                            memorySyncing = true
                                            container.syncSecondBrainWithGateway()
                                            memorySyncing = false
                                        }
                                    },
                                    enabled = !memorySyncing,
                                ) {
                                    Text(if (memorySyncing) "同步中…" else "同步记忆", fontSize = 11.sp)
                                }
                            }
                            if (secondBrainMemories.isEmpty()) {
                                Text(
                                    text = "还没有第二大脑记忆。开启常驻思考进行客户沟通、语音发问或点「记为知识」后，会自动去重归档并同步至电脑 Markdown 知识库。",
                                    color = TextMuted,
                                    fontSize = 14.sp,
                                )
                            } else {
                                Column(
                                    modifier = Modifier
                                        .fillMaxWidth()
                                        .weight(1f)
                                        .verticalScroll(rememberScrollState()),
                                    verticalArrangement = Arrangement.spacedBy(10.dp),
                                ) {
                                    secondBrainMemories.forEach { note ->
                                        Column(
                                            modifier = Modifier
                                                .fillMaxWidth()
                                                .background(SurfaceElevated, RoundedCornerShape(12.dp))
                                                .padding(12.dp),
                                            verticalArrangement = Arrangement.spacedBy(6.dp),
                                        ) {
                                            Row(
                                                modifier = Modifier.fillMaxWidth(),
                                                horizontalArrangement = Arrangement.SpaceBetween,
                                            ) {
                                                Text(
                                                    text = if (note.scopeId == "second_brain") "自动沉淀记忆" else "手动知识卡片",
                                                    color = AccentCyan,
                                                    fontSize = 11.sp,
                                                    fontWeight = FontWeight.Bold,
                                                )
                                                OutlinedButton(
                                                    onClick = {
                                                        uiScope.launch {
                                                            container.revokeSecondBrainMemory(note.factId)
                                                        }
                                                    },
                                                ) {
                                                    Text("撤销", fontSize = 11.sp)
                                                }
                                            }
                                            Text(
                                                text = note.summary,
                                                color = TextPrimary,
                                                fontSize = 14.sp,
                                            )
                                            if (note.sourceRefsJson.isNotBlank()) {
                                                Text(
                                                    text = "原文证据：${note.sourceRefsJson}",
                                                    color = TextMuted,
                                                    fontSize = 12.sp,
                                                )
                                            }
                                        }
                                    }
                                }
                            }
                        } else if (activeReview == null) {
                            Text(
                                text = "尚未产生可复盘的 Session，请先在「实时」页开始并结束一次会话。",
                                color = TextMuted,
                                fontSize = 14.sp,
                            )
                        } else {
                            SellerReviewScreen(
                                review = activeReview,
                                dismissedCues = dismissedCues,
                                canUndoProfileUpdate = lastApprovedTopicForUndo != null,
                                onCommitmentDecision = { id, status ->
                                    uiScope.launch {
                                        reviewData = container.reviewRepository.updateCommitmentStatus(
                                            activeReview.sessionId,
                                            id,
                                            status,
                                        )
                                    }
                                },
                                onApproveDismissedCue = { cue ->
                                    uiScope.launch {
                                        val addedTopic = container.reviewRepository.approveDismissedCueIntoProfile(
                                            cue.cueId,
                                            cue.topicKey,
                                        )
                                        if (addedTopic != null) {
                                            lastApprovedTopicForUndo = addedTopic
                                        }
                                        sellerProfile = container.profileRepository.loadOrDefault()
                                        dismissedCues = container.reviewRepository.listUnreviewedDismissedCues(
                                            activeReview.sessionId,
                                        )
                                    }
                                },
                                onSkipDismissedCue = { cue ->
                                    uiScope.launch {
                                        container.reviewRepository.skipDismissedCue(cue.cueId)
                                        dismissedCues = container.reviewRepository.listUnreviewedDismissedCues(
                                            activeReview.sessionId,
                                        )
                                    }
                                },
                                onUndoProfileUpdate = {
                                    val topicToUndo = lastApprovedTopicForUndo ?: return@SellerReviewScreen
                                    uiScope.launch {
                                        container.reviewRepository.undoApprovedTopic(topicToUndo)
                                        lastApprovedTopicForUndo = null
                                        sellerProfile = container.profileRepository.loadOrDefault()
                                    }
                                },
                                onExportMarkdown = {
                                    val md = renderSellerReviewMarkdown(activeReview, "Session ${activeReview.sessionId}")
                                    val shareIntent = Intent(Intent.ACTION_SEND).apply {
                                        type = "text/plain"
                                        putExtra(Intent.EXTRA_TEXT, md)
                                    }
                                    runCatching {
                                        context.startActivity(Intent.createChooser(shareIntent, "分享 Telecue 复盘"))
                                    }
                                },
                            )
                        }
                    }
                }
                TelecueTab.PROFILE -> {
                    SellerProfileAndGatewayEditor(
                        profile = sellerProfile,
                        endpointConfig = endpointCfg,
                        enrollmentState = enrollment,
                        onSaveProfile = { updated ->
                            uiScope.launch {
                                val versioned = container.profileRepository.save(updated)
                                sellerProfile = versioned
                                container.sessionController.onSellerProfileUpdated(versioned)
                                activeTab = TelecueTab.LIVE
                            }
                        },
                        onSaveEndpoint = { ws, http, token ->
                            container.updateEndpointConfig(ws, http, token)
                        },
                        onStartEnrollment = {
                            onEnsurePermissions { container.startVoiceprintEnrollment() }
                        },
                        onCancelEnrollment = { container.cancelVoiceprintEnrollment() },
                    )
                }
            }
        }
    }
}

@Composable
private fun SessionControlsBar(
    state: SessionState,
    canManuallyResume: Boolean,
    onStart: () -> Unit,
    onPause: () -> Unit,
    onResume: () -> Unit,
    onEnd: () -> Unit,
) {
    Row(
        modifier = Modifier.fillMaxWidth(),
        horizontalArrangement = Arrangement.spacedBy(12.dp),
    ) {
        when (state.status) {
            SessionStatus.IDLE, SessionStatus.ENDED -> {
                Button(
                    onClick = onStart,
                    modifier = Modifier.weight(1f),
                    colors = ButtonDefaults.buttonColors(containerColor = AccentCyan),
                ) {
                    Text("开始会话", color = AmoledBlack, fontWeight = FontWeight.Bold)
                }
            }
            SessionStatus.ACTIVE -> {
                OutlinedButton(onClick = onPause, modifier = Modifier.weight(1f)) {
                    Text("暂停")
                }
                Button(
                    onClick = onEnd,
                    modifier = Modifier.weight(1f),
                    colors = ButtonDefaults.buttonColors(containerColor = DangerRed),
                ) {
                    Text("结束会话", color = AmoledBlack, fontWeight = FontWeight.Bold)
                }
            }
            SessionStatus.PAUSED -> {
                Button(
                    onClick = onResume,
                    enabled = canManuallyResume,
                    modifier = Modifier.weight(1f),
                    colors = ButtonDefaults.buttonColors(containerColor = AccentCyan),
                ) {
                    Text(
                        if (canManuallyResume) "恢复监听" else "通话占用中",
                        color = AmoledBlack,
                        fontWeight = FontWeight.Bold,
                    )
                }
                Button(
                    onClick = onEnd,
                    modifier = Modifier.weight(1f),
                    colors = ButtonDefaults.buttonColors(containerColor = DangerRed),
                ) {
                    Text("结束会话", color = AmoledBlack, fontWeight = FontWeight.Bold)
                }
            }
        }
    }
}

@Composable
private fun SellerProfileAndGatewayEditor(
    profile: SellerProfile,
    endpointConfig: GatewayEndpointConfig,
    enrollmentState: EnrollmentUiState,
    onSaveProfile: (SellerProfile) -> Unit,
    onSaveEndpoint: (String, String, String) -> Unit,
    onStartEnrollment: () -> Unit,
    onCancelEnrollment: () -> Unit,
) {
    var ownerName by remember(profile) { mutableStateOf(profile.ownerName) }
    var productSummary by remember(profile) { mutableStateOf(profile.productSummary) }
    var pricing by remember(profile) { mutableStateOf(profile.pricingBoundaries.joinToString("\n")) }
    var delivery by remember(profile) { mutableStateOf(profile.deliveryBoundaries.joinToString("\n")) }
    var wsUrl by remember(endpointConfig) { mutableStateOf(endpointConfig.wsUrl) }
    var httpUrl by remember(endpointConfig) { mutableStateOf(endpointConfig.httpUrl) }
    var authToken by remember(endpointConfig) { mutableStateOf(endpointConfig.authToken) }

    Column(
        modifier = Modifier
            .fillMaxWidth()
            .verticalScroll(rememberScrollState())
            .background(SurfaceElevated)
            .padding(16.dp),
        verticalArrangement = Arrangement.spacedBy(10.dp),
    ) {
        Text("Seller Profile 与商业护栏", color = AccentCyan, fontWeight = FontWeight.Bold)
        OutlinedTextField(
            value = ownerName,
            onValueChange = { ownerName = it },
            label = { Text("Owner 名称") },
            modifier = Modifier.fillMaxWidth(),
        )
        OutlinedTextField(
            value = productSummary,
            onValueChange = { productSummary = it },
            label = { Text("产品概述") },
            modifier = Modifier.fillMaxWidth(),
        )
        OutlinedTextField(
            value = pricing,
            onValueChange = { pricing = it },
            label = { Text("报价红线（每行一条）") },
            modifier = Modifier.fillMaxWidth(),
        )
        OutlinedTextField(
            value = delivery,
            onValueChange = { delivery = it },
            label = { Text("交付边界（每行一条）") },
            modifier = Modifier.fillMaxWidth(),
        )
        Button(
            onClick = {
                onSaveProfile(
                    profile.copy(
                        ownerName = ownerName.trim().ifEmpty { "Owner" },
                        productSummary = productSummary.trim(),
                        pricingBoundaries = pricing.lines().map { it.trim() }.filter { it.isNotEmpty() },
                        deliveryBoundaries = delivery.lines().map { it.trim() }.filter { it.isNotEmpty() },
                    ),
                )
            },
            modifier = Modifier.fillMaxWidth(),
        ) {
            Text("保存 Seller Profile（持久化到 Room）")
        }

        Text("本地 Owner 声纹录入（Shadow 模式）", color = AccentCyan, fontWeight = FontWeight.Bold)
        Text(enrollmentState.statusMessage, color = TextMuted, fontSize = 13.sp)
        if (enrollmentState.enrolling) {
            LinearProgressIndicator(
                progress = { enrollmentState.progressFraction },
                modifier = Modifier.fillMaxWidth(),
                color = AccentCyan,
            )
            OutlinedButton(onClick = onCancelEnrollment, modifier = Modifier.fillMaxWidth()) {
                Text("取消录入")
            }
        } else {
            OutlinedButton(onClick = onStartEnrollment, modifier = Modifier.fillMaxWidth()) {
                Text(if (enrollmentState.enrolled) "重新录入 30 秒本地声纹" else "开始 30 秒本地声纹录入")
            }
        }

        Text("FastAPI Gateway 连接配置", color = AccentCyan, fontWeight = FontWeight.Bold)
        Text(
            text = "USB 直连用 ws://127.0.0.1:8000；拔线出门用 Tailscale 推荐 wss://你的电脑名.ts.net（Debug 包也支持 ws://100.x.x.x:8000）。",
            color = TextMuted,
            fontSize = 12.sp,
        )
        OutlinedTextField(
            value = wsUrl,
            onValueChange = { wsUrl = it },
            label = { Text("Gateway WebSocket URL (ws://...)") },
            modifier = Modifier.fillMaxWidth(),
        )
        OutlinedTextField(
            value = httpUrl,
            onValueChange = { httpUrl = it },
            label = { Text("Gateway HTTP URL (http://...)") },
            modifier = Modifier.fillMaxWidth(),
        )
        OutlinedTextField(
            value = authToken,
            onValueChange = { authToken = it },
            label = { Text("Gateway Auth Token（局域网访问必填）") },
            modifier = Modifier.fillMaxWidth(),
        )
        OutlinedButton(
            onClick = { onSaveEndpoint(wsUrl, httpUrl, authToken) },
            modifier = Modifier.fillMaxWidth(),
        ) {
            Text("保存 Gateway 配置")
        }
    }
}

fun statusBanner(state: SessionState): String =
    when (state.status) {
        SessionStatus.IDLE -> "待命（手机麦优先，兼容蓝牙耳机）"
        SessionStatus.ACTIVE -> "监听中 · Session Active"
        SessionStatus.PAUSED -> when (state.pauseReason) {
            PauseReason.SYSTEM_INTERRUPTED -> "系统通话/语音占用已自动暂停 · 请手动恢复"
            else -> "已手动暂停"
        }
        SessionStatus.ENDED -> "会话已结束 · 可查看复盘"
    }
