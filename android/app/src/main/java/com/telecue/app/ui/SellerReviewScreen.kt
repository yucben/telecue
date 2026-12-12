package com.telecue.app.ui

import androidx.compose.foundation.background
import androidx.compose.foundation.border
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.foundation.verticalScroll
import androidx.compose.material3.Button
import androidx.compose.material3.ButtonDefaults
import androidx.compose.material3.OutlinedButton
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import com.telecue.app.data.db.CueEntity
import com.telecue.app.domain.CommitmentStatus
import com.telecue.app.review.SessionReviewData
import com.telecue.app.ui.theme.AccentAmber
import com.telecue.app.ui.theme.AccentCyan
import com.telecue.app.ui.theme.AmoledBlack
import com.telecue.app.ui.theme.SurfaceBorder
import com.telecue.app.ui.theme.SurfaceElevated
import com.telecue.app.ui.theme.TextMuted
import com.telecue.app.ui.theme.TextPrimary
import kotlin.math.roundToInt

@Composable
fun SellerReviewScreen(
    review: SessionReviewData,
    dismissedCues: List<CueEntity>,
    canUndoProfileUpdate: Boolean,
    onCommitmentDecision: (String, CommitmentStatus) -> Unit,
    onApproveDismissedCue: (CueEntity) -> Unit,
    onSkipDismissedCue: (CueEntity) -> Unit,
    onUndoProfileUpdate: () -> Unit,
    onExportMarkdown: () -> Unit,
) {
    Column(
        modifier = Modifier
            .fillMaxWidth()
            .verticalScroll(rememberScrollState()),
        verticalArrangement = Arrangement.spacedBy(14.dp),
    ) {
        if (canUndoProfileUpdate) {
            Row(
                modifier = Modifier
                    .fillMaxWidth()
                    .clip(RoundedCornerShape(12.dp))
                    .background(SurfaceElevated)
                    .border(1.dp, AccentAmber, RoundedCornerShape(12.dp))
                    .padding(12.dp),
                horizontalArrangement = Arrangement.SpaceBetween,
            ) {
                Text("已更新 Seller Profile 已知话题", color = AccentAmber, fontSize = 14.sp)
                OutlinedButton(onClick = onUndoProfileUpdate) {
                    Text("撤销")
                }
            }
        }

        ReviewCard("新知识与盲区", review.newKnowledgeAndBlindSpots)
        ReviewCard("需求缺口与下一步", review.requirementGapsAndNextSteps)

        Column(
            modifier = Modifier
                .fillMaxWidth()
                .clip(RoundedCornerShape(14.dp))
                .background(SurfaceElevated)
                .border(1.dp, SurfaceBorder, RoundedCornerShape(14.dp))
                .padding(16.dp),
            verticalArrangement = Arrangement.spacedBy(10.dp),
        ) {
            Text("Owner 口头承诺候选（需手动确认）", color = AccentCyan, fontWeight = FontWeight.Bold)
            if (review.commitmentCandidates.isEmpty()) {
                Text("本次会话未提取到口头承诺候选。", color = TextMuted, fontSize = 14.sp)
            } else {
                review.commitmentCandidates.forEach { item ->
                    Column(
                        modifier = Modifier
                            .fillMaxWidth()
                            .background(AmoledBlack)
                            .padding(12.dp),
                        verticalArrangement = Arrangement.spacedBy(6.dp),
                    ) {
                        val pct = (item.confidence * 100f).roundToInt()
                        Text(
                            text = "[${item.status.name}] ($pct%) ${item.summary}",
                            color = TextPrimary,
                            fontWeight = FontWeight.SemiBold,
                        )
                        Text(
                            text = "原话：${item.sourceQuote}",
                            color = TextMuted,
                            fontSize = 13.sp,
                        )
                        Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                            OutlinedButton(
                                onClick = { onCommitmentDecision(item.commitmentId, CommitmentStatus.CONFIRMED) },
                            ) {
                                Text("确认承诺")
                            }
                            OutlinedButton(
                                onClick = { onCommitmentDecision(item.commitmentId, CommitmentStatus.REJECTED) },
                            ) {
                                Text("不是我的承诺")
                            }
                        }
                    }
                }
            }
        }

        if (dismissedCues.isNotEmpty()) {
            Column(
                modifier = Modifier
                    .fillMaxWidth()
                    .clip(RoundedCornerShape(14.dp))
                    .background(SurfaceElevated)
                    .border(1.dp, AccentAmber, RoundedCornerShape(14.dp))
                    .padding(16.dp),
                verticalArrangement = Arrangement.spacedBy(10.dp),
            ) {
                Text("已忽略提词复核（确认后才写入 Seller Profile）", color = AccentAmber, fontWeight = FontWeight.Bold)
                dismissedCues.forEach { cue ->
                    Column(
                        modifier = Modifier
                            .fillMaxWidth()
                            .background(AmoledBlack)
                            .padding(10.dp),
                        verticalArrangement = Arrangement.spacedBy(6.dp),
                    ) {
                        Text("[${cue.topicKey}] ${cue.line1}", color = TextPrimary, fontSize = 14.sp)
                        Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                            OutlinedButton(onClick = { onApproveDismissedCue(cue) }) {
                                Text("加入已知话题")
                            }
                            OutlinedButton(onClick = { onSkipDismissedCue(cue) }) {
                                Text("仅跳过")
                            }
                        }
                    }
                }
            }
        }

        ReviewCard("Seller 表达优化建议", review.sellerCommunicationUpgrades)

        Button(
            onClick = onExportMarkdown,
            modifier = Modifier.fillMaxWidth(),
            colors = ButtonDefaults.buttonColors(containerColor = AccentCyan),
        ) {
            Text("导出 / 分享 Markdown 复盘", color = AmoledBlack, fontWeight = FontWeight.Bold)
        }
    }
}

@Composable
private fun ReviewCard(title: String, items: List<String>) {
    Column(
        modifier = Modifier
            .fillMaxWidth()
            .clip(RoundedCornerShape(14.dp))
            .background(SurfaceElevated)
            .border(1.dp, SurfaceBorder, RoundedCornerShape(14.dp))
            .padding(16.dp),
        verticalArrangement = Arrangement.spacedBy(6.dp),
    ) {
        Text(title, color = AccentCyan, fontWeight = FontWeight.Bold)
        if (items.isEmpty()) {
            Text("暂无记录", color = TextMuted, fontSize = 14.sp)
        } else {
            items.forEach { line ->
                Text("• $line", color = TextPrimary, fontSize = 14.sp, lineHeight = 20.sp)
            }
        }
    }
}
