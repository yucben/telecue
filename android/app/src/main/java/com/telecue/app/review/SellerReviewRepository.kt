package com.telecue.app.review

import com.telecue.app.data.SellerProfileRepository
import com.telecue.app.data.db.CueDao
import com.telecue.app.data.db.CueEntity
import com.telecue.app.data.db.SessionReviewDao
import com.telecue.app.data.db.SessionReviewEntity
import com.telecue.app.data.db.UtteranceDao
import com.telecue.app.data.db.UtteranceEntity
import com.telecue.app.domain.CommitmentCandidate
import com.telecue.app.domain.CommitmentStatus
import com.telecue.app.domain.SellerProfile
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.add
import kotlinx.serialization.json.buildJsonArray
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.floatOrNull
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.put
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import kotlin.math.roundToInt

data class SessionReviewData(
    val sessionId: String,
    val newKnowledgeAndBlindSpots: List<String>,
    val requirementGapsAndNextSteps: List<String>,
    val commitmentCandidates: List<CommitmentCandidate>,
    val sellerCommunicationUpgrades: List<String>,
    val channel: String,
)

interface ReviewGatewayApi {
    suspend fun fetchReview(
        sessionId: String,
        utterances: List<UtteranceEntity>,
        cues: List<CueEntity>,
        profile: SellerProfile,
    ): SessionReviewData?
}

class OkHttpReviewGatewayApi(
    private val baseHttpUrl: String,
    private val httpClient: OkHttpClient = OkHttpClient(),
) : ReviewGatewayApi {
    private val json = Json { ignoreUnknownKeys = true }

    override suspend fun fetchReview(
        sessionId: String,
        utterances: List<UtteranceEntity>,
        cues: List<CueEntity>,
        profile: SellerProfile,
    ): SessionReviewData? = withContext(Dispatchers.IO) {
        val bodyJson = buildJsonObject {
            put("session_id", sessionId)
            put(
                "utterances",
                buildJsonArray {
                    utterances.forEach { u ->
                        add(
                            buildJsonObject {
                                put("utterance_id", u.utteranceId)
                                put("session_id", u.sessionId)
                                put("text", u.text)
                                put("speaker", u.speakerRole.lowercase())
                                put("start_ms", u.startMs)
                                put("end_ms", u.endMs)
                                put("is_final", u.isFinal)
                            },
                        )
                    }
                },
            )
            put(
                "seller_profile",
                buildJsonObject {
                    put("owner_name", profile.ownerName)
                    put("product_summary", profile.productSummary)
                    put("capabilities", buildJsonArray { profile.capabilities.forEach { add(it) } })
                    put("pricing_boundaries", buildJsonArray { profile.pricingBoundaries.forEach { add(it) } })
                    put("delivery_boundaries", buildJsonArray { profile.deliveryBoundaries.forEach { add(it) } })
                    put("known_topics", buildJsonArray { profile.knownTopics.forEach { add(it) } })
                    put("blind_spots", buildJsonArray { profile.blindSpots.forEach { add(it) } })
                },
            )
        }.toString()

        val req = Request.Builder()
            .url("${baseHttpUrl.trimEnd('/')}/api/v1/sessions/$sessionId/review")
            .post(bodyJson.toRequestBody("application/json; charset=utf-8".toMediaType()))
            .build()

        runCatching {
            httpClient.newCall(req).execute().use { resp ->
                if (!resp.isSuccessful) return@use null
                val raw = resp.body?.string() ?: return@use null
                parseReviewPayload(sessionId, raw)
            }
        }.getOrNull()
    }

    internal fun parseReviewPayload(sessionId: String, raw: String): SessionReviewData? {
        val obj = runCatching { json.parseToJsonElement(raw).jsonObject }.getOrNull() ?: return null
        val commitments = obj["commitment_candidates"]?.jsonArray?.mapIndexed { idx, el ->
            val item = el.jsonObject
            CommitmentCandidate(
                commitmentId = item["commitment_id"]?.jsonPrimitive?.content ?: "cm_${idx + 1}",
                summary = item["summary"]?.jsonPrimitive?.content.orEmpty(),
                sourceUtteranceId = item["source_utterance_id"]?.jsonPrimitive?.content.orEmpty(),
                sourceQuote = item["source_quote"]?.jsonPrimitive?.content.orEmpty(),
                confidence = item["confidence"]?.jsonPrimitive?.floatOrNull ?: 0.5f,
                status = CommitmentStatus.UNCONFIRMED,
            )
        } ?: emptyList()

        return SessionReviewData(
            sessionId = sessionId,
            newKnowledgeAndBlindSpots = obj["new_knowledge_and_blind_spots"]?.jsonArray?.map { it.jsonPrimitive.content }
                ?: emptyList(),
            requirementGapsAndNextSteps = obj["requirement_gaps_and_next_steps"]?.jsonArray?.map { it.jsonPrimitive.content }
                ?: emptyList(),
            commitmentCandidates = commitments,
            sellerCommunicationUpgrades = obj["seller_communication_upgrades"]?.jsonArray?.map { it.jsonPrimitive.content }
                ?: emptyList(),
            channel = obj["channel"]?.jsonPrimitive?.content ?: "slow_llm",
        )
    }
}

class SellerReviewRepository(
    private val reviewDao: SessionReviewDao,
    private val utteranceDao: UtteranceDao,
    private val cueDao: CueDao,
    private val profileRepository: SellerProfileRepository,
    private val clockMs: () -> Long = { System.currentTimeMillis() },
) {
    private val json = Json { ignoreUnknownKeys = true }

    suspend fun loadOfflineOrRefresh(
        sessionId: String,
        onlineApi: ReviewGatewayApi? = null,
    ): SessionReviewData {
        val cached = reviewDao.getBySessionId(sessionId)?.let { entityToDomain(it) }
        if (onlineApi != null) {
            val utterances = utteranceDao.listForSession(sessionId)
            val cues = cueDao.listForSession(sessionId)
            val profile = profileRepository.loadOrDefault()
            val refreshed = onlineApi.fetchReview(sessionId, utterances, cues, profile)
            if (refreshed != null) {
                persist(refreshed)
                return refreshed
            }
        }
        if (cached != null) return cached

        val localFallback = buildLocalFallback(
            sessionId = sessionId,
            utterances = utteranceDao.listForSession(sessionId),
            cues = cueDao.listForSession(sessionId),
        )
        persist(localFallback)
        return localFallback
    }

    suspend fun updateCommitmentStatus(
        sessionId: String,
        commitmentId: String,
        status: CommitmentStatus,
    ): SessionReviewData? {
        val current = reviewDao.getBySessionId(sessionId)?.let { entityToDomain(it) } ?: return null
        val updated = current.copy(
            commitmentCandidates = current.commitmentCandidates.map { item ->
                if (item.commitmentId == commitmentId) item.copy(status = status) else item
            },
        )
        persist(updated)
        return updated
    }

    suspend fun listUnreviewedDismissedCues(sessionId: String): List<CueEntity> =
        cueDao.listUnreviewedDismissed(sessionId)

    /**
     * Approves a dismissed Cue suggestion into SellerProfile.knownTopics AFTER explicit Owner confirmation,
     * returning the prior SellerProfile snapshot to support immediate one-tap undo.
     */
    suspend fun approveDismissedCueIntoProfile(cueId: String, topicKey: String): SellerProfile {
        val before = profileRepository.loadOrDefault()
        val updatedTopics = (before.knownTopics + topicKey.trim()).filter { it.isNotBlank() }.distinct()
        profileRepository.save(before.copy(knownTopics = updatedTopics), nowMs = clockMs())
        cueDao.markDismissedReviewed(cueId)
        return before
    }

    suspend fun skipDismissedCue(cueId: String) {
        cueDao.markDismissedReviewed(cueId)
    }

    suspend fun undoProfileUpdate(previousSnapshot: SellerProfile) {
        profileRepository.save(previousSnapshot, nowMs = clockMs())
    }

    private suspend fun persist(review: SessionReviewData) {
        reviewDao.upsert(
            SessionReviewEntity(
                sessionId = review.sessionId,
                newKnowledgeJson = json.encodeToString(review.newKnowledgeAndBlindSpots),
                requirementGapsJson = json.encodeToString(review.requirementGapsAndNextSteps),
                commitmentsJson = json.encodeToString(review.commitmentCandidates),
                upgradesJson = json.encodeToString(review.sellerCommunicationUpgrades),
                channel = review.channel,
                updatedAtMs = clockMs(),
            ),
        )
    }

    private fun entityToDomain(entity: SessionReviewEntity): SessionReviewData =
        SessionReviewData(
            sessionId = entity.sessionId,
            newKnowledgeAndBlindSpots = runCatching { json.decodeFromString<List<String>>(entity.newKnowledgeJson) }.getOrDefault(emptyList()),
            requirementGapsAndNextSteps = runCatching { json.decodeFromString<List<String>>(entity.requirementGapsJson) }.getOrDefault(emptyList()),
            commitmentCandidates = runCatching { json.decodeFromString<List<CommitmentCandidate>>(entity.commitmentsJson) }.getOrDefault(emptyList()),
            sellerCommunicationUpgrades = runCatching { json.decodeFromString<List<String>>(entity.upgradesJson) }.getOrDefault(emptyList()),
            channel = entity.channel,
        )

    private fun buildLocalFallback(
        sessionId: String,
        utterances: List<UtteranceEntity>,
        cues: List<CueEntity>,
    ): SessionReviewData {
        val blindSpots = cues
            .filter { it.category == "BLIND_SPOT_RESCUE" || it.category == "CONCEPT_DECODE" }
            .map { "[${it.topicKey}] ${it.line1}" }
            .ifEmpty { listOf("离线模式：本次会话暂无盲区提词记录。") }

        val gaps = cues
            .filter { it.category == "REQUIREMENT_PROBE" }
            .map { "[${it.topicKey}] ${it.line1}" }
            .ifEmpty { listOf("下次跟进前补齐对方预算、时间线与验收标准。") }

        val commitmentRegex = Regex("(发你|发给您|周五|明天|下周|给你报价|安排演示|follow up|send you)", RegexOption.IGNORE_CASE)
        val candidates = utterances.mapIndexedNotNull { idx, u ->
            if (commitmentRegex.containsMatchIn(u.text)) {
                CommitmentCandidate(
                    commitmentId = "cm_local_${idx + 1}",
                    summary = u.text.take(90),
                    sourceUtteranceId = u.utteranceId,
                    sourceQuote = u.text,
                    confidence = if (u.speakerRole == "OWNER") 0.72f else 0.45f,
                    status = CommitmentStatus.UNCONFIRMED,
                )
            } else {
                null
            }
        }

        return SessionReviewData(
            sessionId = sessionId,
            newKnowledgeAndBlindSpots = blindSpots,
            requirementGapsAndNextSteps = gaps,
            commitmentCandidates = candidates,
            sellerCommunicationUpgrades = listOf("遇到超出边界的商务问题时，先反问锁定约束再会后确认。"),
            channel = "offline_local_fallback",
        )
    }
}

fun renderSellerReviewMarkdown(review: SessionReviewData, sessionTitle: String = ""): String {
    val heading = sessionTitle.trim().ifEmpty { "Session ${review.sessionId}" }
    val sb = StringBuilder()
    sb.appendLine("# Telecue Seller Review: $heading")
    sb.appendLine()
    sb.appendLine("- Session ID: `${review.sessionId}`")
    sb.appendLine("- Synthesis Channel: `${review.channel}`")
    sb.appendLine()
    sb.appendLine("## New Knowledge & Blind Spots")
    if (review.newKnowledgeAndBlindSpots.isEmpty()) {
        sb.appendLine("- None recorded.")
    } else {
        review.newKnowledgeAndBlindSpots.forEach { sb.appendLine("- $it") }
    }
    sb.appendLine()
    sb.appendLine("## Requirement Gaps & Next Steps")
    if (review.requirementGapsAndNextSteps.isEmpty()) {
        sb.appendLine("- None recorded.")
    } else {
        review.requirementGapsAndNextSteps.forEach { sb.appendLine("- $it") }
    }
    sb.appendLine()
    sb.appendLine("## Owner Commitments")
    if (review.commitmentCandidates.isEmpty()) {
        sb.appendLine("- No commitment candidates extracted.")
    } else {
        review.commitmentCandidates.forEach { item ->
            val badge = when (item.status) {
                CommitmentStatus.CONFIRMED -> "[x] Confirmed"
                CommitmentStatus.UNCONFIRMED -> "[ ] Unconfirmed"
                CommitmentStatus.REJECTED -> "[-] Rejected"
            }
            val pct = (item.confidence * 100f).roundToInt()
            sb.appendLine("- $badge ($pct% confidence) ${item.summary}")
            sb.appendLine("  > Source (`${item.sourceUtteranceId}`): ${item.sourceQuote}")
        }
    }
    sb.appendLine()
    sb.appendLine("## Seller Communication Upgrades")
    if (review.sellerCommunicationUpgrades.isEmpty()) {
        sb.appendLine("- None recorded.")
    } else {
        review.sellerCommunicationUpgrades.forEach { sb.appendLine("- $it") }
    }
    return sb.toString()
}
