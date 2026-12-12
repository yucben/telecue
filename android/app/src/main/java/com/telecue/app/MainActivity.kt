package com.telecue.app

import android.os.Bundle
import androidx.activity.ComponentActivity
import androidx.activity.compose.setContent
import androidx.compose.foundation.background
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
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
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import com.telecue.app.domain.PauseReason
import com.telecue.app.domain.SellerProfile
import com.telecue.app.domain.SessionLifecycleReducer
import com.telecue.app.domain.SessionState
import com.telecue.app.domain.SessionStatus
import com.telecue.app.ui.theme.AccentAmber
import com.telecue.app.ui.theme.AccentCyan
import com.telecue.app.ui.theme.AmoledBlack
import com.telecue.app.ui.theme.DangerRed
import com.telecue.app.ui.theme.SurfaceElevated
import com.telecue.app.ui.theme.TelecueTheme
import com.telecue.app.ui.theme.TextMuted
import com.telecue.app.ui.theme.TextPrimary
import java.util.UUID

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
    var sessionState by remember { mutableStateOf(SessionState()) }
    var sellerProfile by remember {
        mutableStateOf(
            SellerProfile(
                ownerName = "Owner",
                productSummary = "Telecue Seller Co-pilot",
                pricingBoundaries = listOf("仅按标准报价，不口头特批折扣"),
                deliveryBoundaries = listOf("按正式排期交付，不口头承诺加急"),
            ),
        )
    }
    var editingProfile by remember { mutableStateOf(false) }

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
                        fontSize = 20.sp,
                        fontWeight = FontWeight.SemiBold,
                    )
                }
                OutlinedButton(onClick = { editingProfile = !editingProfile }) {
                    Text(if (editingProfile) "返回会话" else "Seller Profile")
                }
            }

            if (editingProfile) {
                SellerProfileEditor(
                    profile = sellerProfile,
                    onSave = { updated ->
                        sellerProfile = updated
                        editingProfile = false
                    },
                )
            } else {
                Spacer(modifier = Modifier.height(12.dp))
                SessionControlsBar(
                    state = sessionState,
                    onStart = {
                        sessionState = SessionLifecycleReducer.start(
                            sessionId = "sess_${UUID.randomUUID().toString().take(8)}",
                            nowMs = System.currentTimeMillis(),
                        )
                    },
                    onPause = { sessionState = SessionLifecycleReducer.pauseManual(sessionState) },
                    onResume = { sessionState = SessionLifecycleReducer.resumeManual(sessionState) },
                    onEnd = { sessionState = SessionLifecycleReducer.end(sessionState) },
                )
                Text(
                    text = "商业事实护栏已启用：${sellerProfile.pricingBoundaries.firstOrNull() ?: "未配置"}",
                    color = TextMuted,
                    fontSize = 13.sp,
                )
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
