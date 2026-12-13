package com.telecue.app.ui

import androidx.compose.foundation.background
import androidx.compose.foundation.border
import androidx.compose.foundation.gestures.detectHorizontalDragGestures
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material3.Button
import androidx.compose.material3.ButtonDefaults
import androidx.compose.material3.LinearProgressIndicator
import androidx.compose.material3.OutlinedButton
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableFloatStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.input.pointer.pointerInput
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import com.telecue.app.cue.CueSlotState
import com.telecue.app.cue.LiveCue
import com.telecue.app.domain.AssistedSuggestion
import com.telecue.app.domain.CueCategory
import com.telecue.app.domain.CueFeedback
import com.telecue.app.ui.theme.AccentAmber
import com.telecue.app.ui.theme.AccentCyan
import com.telecue.app.ui.theme.AmoledBlack
import com.telecue.app.ui.theme.SurfaceBorder
import com.telecue.app.ui.theme.SurfaceElevated
import com.telecue.app.ui.theme.TextMuted
import com.telecue.app.ui.theme.TextPrimary

@Composable
fun GlanceableCueSection(
    slotState: CueSlotState,
    canTriggerRescue: Boolean,
    onManualRescue: () -> Unit,
    onSwipeDismiss: () -> Unit,
    onToggleBookmark: () -> Unit,
    onFeedback: (CueFeedback) -> Unit,
    onCueDisplayed: (String) -> Unit = {},
    onAdvanceTopic: (() -> Unit)? = null,
    assistedSuggestion: AssistedSuggestion? = null,
    onExpandAssisted: (() -> Unit)? = null,
) {
    Column(
        modifier = Modifier.fillMaxWidth(),
        verticalArrangement = Arrangement.spacedBy(14.dp),
    ) {
        when (slotState) {
            CueSlotState.Idle -> {
                Box(
                    modifier = Modifier
                        .fillMaxWidth()
                        .clip(RoundedCornerShape(16.dp))
                        .background(SurfaceElevated)
                        .border(1.dp, SurfaceBorder, RoundedCornerShape(16.dp))
                        .padding(20.dp),
                ) {
                    Text(
                        text = "单槽位静默待命 · 遇知识盲区、异议或需求追问时点下方「帮我想」",
                        color = TextMuted,
                        fontSize = 15.sp,
                        lineHeight = 22.sp,
                    )
                }
            }
            is CueSlotState.Loading -> {
                Column(
                    modifier = Modifier
                        .fillMaxWidth()
                        .clip(RoundedCornerShape(16.dp))
                        .background(SurfaceElevated)
                        .border(1.dp, AccentCyan, RoundedCornerShape(16.dp))
                        .padding(20.dp),
                    verticalArrangement = Arrangement.spacedBy(12.dp),
                ) {
                    Text(
                        text = "正在生成 1–2 行救急话术…",
                        color = AccentCyan,
                        fontSize = 14.sp,
                        fontWeight = FontWeight.SemiBold,
                    )
                    if (slotState.streamingPreview.isNotBlank()) {
                        Text(
                            text = slotState.streamingPreview,
                            color = TextPrimary,
                            fontSize = 16.sp,
                            maxLines = 2,
                            overflow = TextOverflow.Ellipsis,
                        )
                    }
                    LinearProgressIndicator(
                        modifier = Modifier.fillMaxWidth(),
                        color = AccentCyan,
                    )
                }
            }
            is CueSlotState.Showing -> {
                LaunchedEffect(slotState.cue.cueId) {
                    onCueDisplayed(slotState.cue.cueId)
                }
                ActiveCueCard(
                    cue = slotState.cue,
                    onSwipeDismiss = onSwipeDismiss,
                    onToggleBookmark = onToggleBookmark,
                    onFeedback = onFeedback,
                )
            }
        }

        if (assistedSuggestion != null && slotState == CueSlotState.Idle && onExpandAssisted != null) {
            OutlinedButton(
                onClick = onExpandAssisted,
                modifier = Modifier.fillMaxWidth(),
                shape = RoundedCornerShape(12.dp),
            ) {
                Text(
                    text = "检测到潜在盲区（${assistedSuggestion.topicKey}）· 点击展开提词",
                    color = AccentAmber,
                    fontSize = 13.sp,
                )
            }
        }

        Row(
            modifier = Modifier.fillMaxWidth(),
            horizontalArrangement = Arrangement.spacedBy(8.dp),
        ) {
            Button(
                onClick = onManualRescue,
                enabled = canTriggerRescue,
                modifier = Modifier
                    .weight(1f)
                    .height(58.dp),
                shape = RoundedCornerShape(14.dp),
                colors = ButtonDefaults.buttonColors(containerColor = AccentCyan),
            ) {
                Text(
                    text = "帮我想 · 立即提词",
                    color = AmoledBlack,
                    fontSize = 18.sp,
                    fontWeight = FontWeight.Bold,
                )
            }
            if (onAdvanceTopic != null) {
                OutlinedButton(
                    onClick = onAdvanceTopic,
                    enabled = canTriggerRescue,
                    modifier = Modifier.height(58.dp),
                    shape = RoundedCornerShape(14.dp),
                ) {
                    Text(text = "换话题", fontSize = 14.sp)
                }
            }
        }
    }
}

@Composable
private fun ActiveCueCard(
    cue: LiveCue,
    onSwipeDismiss: () -> Unit,
    onToggleBookmark: () -> Unit,
    onFeedback: (CueFeedback) -> Unit,
) {
    var dragAccum by remember(cue.cueId) { mutableFloatStateOf(0f) }

    Column(
        modifier = Modifier
            .fillMaxWidth()
            .clip(RoundedCornerShape(16.dp))
            .background(SurfaceElevated)
            .border(1.5.dp, AccentCyan, RoundedCornerShape(16.dp))
            .pointerInput(cue.cueId) {
                detectHorizontalDragGestures(
                    onDragEnd = {
                        if (dragAccum < -120f) {
                            onSwipeDismiss()
                        }
                        dragAccum = 0f
                    },
                    onHorizontalDrag = { _, dragAmount ->
                        dragAccum += dragAmount
                    },
                )
            }
            .padding(20.dp),
        verticalArrangement = Arrangement.spacedBy(10.dp),
    ) {
        Row(
            modifier = Modifier.fillMaxWidth(),
            horizontalArrangement = Arrangement.SpaceBetween,
        ) {
            Text(
                text = categoryLabel(cue.category),
                color = AccentAmber,
                fontSize = 13.sp,
                fontWeight = FontWeight.Bold,
            )
            Text(
                text = "左滑忽略（仅记录，不改 Profile）",
                color = TextMuted,
                fontSize = 12.sp,
            )
        }

        Text(
            text = cue.line1,
            color = TextPrimary,
            fontSize = 19.sp,
            fontWeight = FontWeight.Bold,
            lineHeight = 26.sp,
            maxLines = 1,
            overflow = TextOverflow.Ellipsis,
        )
        if (cue.line2.isNotBlank()) {
            Text(
                text = cue.line2,
                color = AccentCyan,
                fontSize = 16.sp,
                fontWeight = FontWeight.Medium,
                lineHeight = 22.sp,
                maxLines = 1,
                overflow = TextOverflow.Ellipsis,
            )
        }

        Spacer(modifier = Modifier.height(4.dp))
        Row(
            modifier = Modifier.fillMaxWidth(),
            horizontalArrangement = Arrangement.spacedBy(8.dp),
        ) {
            OutlinedButton(onClick = onToggleBookmark, modifier = Modifier.weight(1f)) {
                Text(if (cue.bookmarked) "已收藏" else "收藏")
            }
            OutlinedButton(
                onClick = { onFeedback(CueFeedback.UP) },
                modifier = Modifier.weight(1f),
            ) {
                Text(if (cue.feedback == CueFeedback.UP) "有用 ✓" else "有用")
            }
            OutlinedButton(
                onClick = { onFeedback(CueFeedback.DOWN) },
                modifier = Modifier.weight(1f),
            ) {
                Text(if (cue.feedback == CueFeedback.DOWN) "无用 ✓" else "无用")
            }
            OutlinedButton(onClick = onSwipeDismiss) {
                Text("忽略")
            }
        }
    }
}

private fun categoryLabel(category: CueCategory): String =
    when (category) {
        CueCategory.BLIND_SPOT_RESCUE -> "盲区 / 异议急救"
        CueCategory.CONCEPT_DECODE -> "概念 / 竞品速解"
        CueCategory.REQUIREMENT_PROBE -> "需求缺口 / 追问"
    }
