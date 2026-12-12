package com.telecue.app

import android.content.Intent
import android.os.Bundle
import androidx.activity.ComponentActivity
import androidx.activity.compose.setContent
import androidx.compose.foundation.background
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.padding
import androidx.compose.material3.Button
import androidx.compose.material3.ButtonDefaults
import androidx.compose.material3.OutlinedButton
import androidx.compose.material3.OutlinedTextField
import androidx.compose.material3.Surface
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Modifier
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import com.telecue.app.cue.CueArbiter
import com.telecue.app.cue.CueSlotState
import com.telecue.app.cue.LiveCue
import com.telecue.app.data.db.CueEntity
import com.telecue.app.domain.CommitmentCandidate
import com.telecue.app.domain.CommitmentStatus
import com.telecue.app.domain.CueCategory
import com.telecue.app.domain.CueFeedback
import com.telecue.app.domain.CueSource
import com.telecue.app.domain.PauseReason
import com.telecue.app.domain.SellerProfile
import com.telecue.app.domain.SessionLifecycleReducer
import com.telecue.app.domain.SessionState
import com.telecue.app.domain.SessionStatus
import com.telecue.app.review.SessionReviewData
import com.telecue.app.review.renderSellerReviewMarkdown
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
import java.util.UUID

private enum class TelecueTab {
    LIVE,
    REVIEW,
    PROFILE,
}

class MainActivity : ComponentActivity() {
    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        setContent {
            TelecueTheme {
                TelecueShellScreen()
            }
        }
    }
}

@Composable
fun TelecueShellScreen() {
    val context = LocalContext.current
    var activeTab by remember { mutableStateOf(TelecueTab.LIVE) }
    var sessionState by remember { mutableStateOf(SessionState()) }
    val arbiter = remember { CueArbiter() }
    var slotState by remember { mutableStateOf<CueSlotState>(CueSlotState.Idle) }

    var sellerProfile by remember {
        mutableStateOf(
            SellerProfile(
                ownerName = "Owner",
                productSummary = "Telecue Seller Co-pilot",
                capabilities = listOf("标准云端版本", "实时提词与复盘"),
                pricingBoundaries = listOf("仅按标准报价，不口头特批折扣"),
                deliveryBoundaries = listOf("按正式排期交付，不口头承诺加急"),
            ),
        )
    }
    var previousProfileSnapshot by remember { mutableStateOf<SellerProfile?>(null) }
    var dismissedCues by remember { mutableStateOf<List<CueEntity>>(emptyList()) }
    var reviewData by remember {
        mutableStateOf(
            SessionReviewData(
                sessionId = "sess_preview",
                newKnowledgeAndBlindSpots = listOf("结束一次 Session 后这里会展示自动复盘结果。"),
                requirementGapsAndNextSteps = listOf("补齐客户上线时间、预算区间与验收指标。"),
                commitmentCandidates = listOf(
                    CommitmentCandidate(
                        commitmentId = "cm_demo_1",
                        summary = "示例：周五前补发产品能力清单",
                        sourceUtteranceId = "utt_demo",
                        sourceQuote = "周五下班前我把能力清单发给你核对",
                        confidence = 0.72f,
                        status = CommitmentStatus.UNCONFIRMED,
                    ),
                ),
                sellerCommunicationUpgrades = listOf("遇到超出边界的商务问题时，先反问锁定约束再会后核实。"),
                channel = "offline_local_fallback",
            ),
        )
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
            Row(
                modifier = Modifier.fillMaxWidth(),
                horizontalArrangement = Arrangement.SpaceBetween,
            ) {
                Column {
                    Text(
                        text = "TELECUE",
                        color = AccentCyan,
                        fontSize = 14.sp,
                        fontWeight = FontWeight.Bold,
                    )
                    Text(
                        text = statusBanner(sessionState),
                        color = if (sessionState.pauseReason == PauseReason.SYSTEM_INTERRUPTED) {
                            AccentAmber
                        } else {
                            TextPrimary
                        },
                        fontSize = 18.sp,
                        fontWeight = FontWeight.SemiBold,
                    )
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
                    SessionControlsBar(
                        state = sessionState,
                        onStart = {
                            sessionState = SessionLifecycleReducer.start(
                                sessionId = "sess_${UUID.randomUUID().toString().take(8)}",
                                nowMs = System.currentTimeMillis(),
                            )
                            arbiter.advanceContextVersion(sessionState.contextVersion)
                            slotState = arbiter.slotState
                        },
                        onPause = { sessionState = SessionLifecycleReducer.pauseManual(sessionState) },
                        onResume = { sessionState = SessionLifecycleReducer.resumeManual(sessionState) },
                        onEnd = {
                            sessionState = SessionLifecycleReducer.end(sessionState)
                            activeTab = TelecueTab.REVIEW
                        },
                    )
                    GlanceableCueSection(
                        slotState = slotState,
                        canTriggerRescue = sessionState.status == SessionStatus.ACTIVE,
                        onManualRescue = {
                            val now = System.currentTimeMillis()
                            val cue = LiveCue(
                                cueId = "cue_${UUID.randomUUID().toString().take(8)}",
                                traceId = "tr_${UUID.randomUUID().toString().take(8)}",
                                triggerUtteranceId = "utt_manual",
                                topicKey = "commercial_boundary",
                                category = CueCategory.BLIND_SPOT_RESCUE,
                                priority = 90,
                                contextVersion = sessionState.contextVersion,
                                expiresAtMs = now + 15_000L,
                                line1 = "先守住边界：${sellerProfile.pricingBoundaries.firstOrNull() ?: "不口头承诺未确认事项"}",
                                line2 = "反问：贵司当前最关键的验收指标和上线时间是什么？",
                                source = CueSource.MANUAL,
                            )
                            arbiter.offer(cue, now)
                            slotState = arbiter.slotState
                        },
                        onSwipeDismiss = {
                            val ev = arbiter.dismissActive("swiped_left", System.currentTimeMillis())
                            if (ev != null) {
                                dismissedCues = dismissedCues + CueEntity(
                                    cueId = ev.cue.cueId,
                                    sessionId = sessionState.sessionId ?: "sess_preview",
                                    traceId = ev.cue.traceId,
                                    triggerUtteranceId = ev.cue.triggerUtteranceId,
                                    topicKey = ev.cue.topicKey,
                                    category = ev.cue.category.name,
                                    priority = ev.cue.priority,
                                    contextVersion = ev.cue.contextVersion,
                                    expiresAtMs = ev.cue.expiresAtMs,
                                    line1 = ev.cue.line1,
                                    line2 = ev.cue.line2,
                                    dismissed = true,
                                    dismissReason = ev.reason,
                                )
                            }
                            slotState = arbiter.slotState
                        },
                        onToggleBookmark = {
                            arbiter.toggleBookmark()
                            slotState = arbiter.slotState
                        },
                        onFeedback = { fb: CueFeedback ->
                            arbiter.setFeedback(fb)
                            slotState = arbiter.slotState
                        },
                    )
                    Text(
                        text = "商业事实护栏：${sellerProfile.pricingBoundaries.firstOrNull() ?: "未配置"}",
                        color = TextMuted,
                        fontSize = 13.sp,
                    )
                }
                TelecueTab.REVIEW -> {
                    SellerReviewScreen(
                        review = reviewData,
                        dismissedCues = dismissedCues,
                        canUndoProfileUpdate = previousProfileSnapshot != null,
                        onCommitmentDecision = { id, status ->
                            reviewData = reviewData.copy(
                                commitmentCandidates = reviewData.commitmentCandidates.map { item ->
                                    if (item.commitmentId == id) item.copy(status = status) else item
                                },
                            )
                        },
                        onApproveDismissedCue = { cue ->
                            previousProfileSnapshot = sellerProfile
                            sellerProfile = sellerProfile.copy(
                                knownTopics = (sellerProfile.knownTopics + cue.topicKey).distinct(),
                            )
                            dismissedCues = dismissedCues.filterNot { it.cueId == cue.cueId }
                        },
                        onSkipDismissedCue = { cue ->
                            dismissedCues = dismissedCues.filterNot { it.cueId == cue.cueId }
                        },
                        onUndoProfileUpdate = {
                            previousProfileSnapshot?.let { prev ->
                                sellerProfile = prev
                                previousProfileSnapshot = null
                            }
                        },
                        onExportMarkdown = {
                            val md = renderSellerReviewMarkdown(reviewData, "Telecue Session")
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
                TelecueTab.PROFILE -> {
                    SellerProfileEditor(
                        profile = sellerProfile,
                        onSave = { updated ->
                            sellerProfile = updated
                            activeTab = TelecueTab.LIVE
                        },
                    )
                }
            }
        }
    }
}

@Composable
private fun SessionControlsBar(
    state: SessionState,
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
                    modifier = Modifier.weight(1f),
                    colors = ButtonDefaults.buttonColors(containerColor = AccentCyan),
                ) {
                    Text("恢复监听", color = AmoledBlack, fontWeight = FontWeight.Bold)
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
private fun SellerProfileEditor(
    profile: SellerProfile,
    onSave: (SellerProfile) -> Unit,
) {
    var ownerName by remember(profile) { mutableStateOf(profile.ownerName) }
    var productSummary by remember(profile) { mutableStateOf(profile.productSummary) }
    var pricing by remember(profile) { mutableStateOf(profile.pricingBoundaries.joinToString("\n")) }
    var delivery by remember(profile) { mutableStateOf(profile.deliveryBoundaries.joinToString("\n")) }

    Column(
        modifier = Modifier
            .fillMaxWidth()
            .background(SurfaceElevated)
            .padding(16.dp),
        verticalArrangement = Arrangement.spacedBy(10.dp),
    ) {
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
                onSave(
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
            Text("保存 Seller Profile")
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
