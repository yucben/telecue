package com.telecue.app.review

import com.telecue.app.data.SellerProfileRepository
import com.telecue.app.data.db.CueDao
import com.telecue.app.data.db.CueEntity
import com.telecue.app.data.db.SessionDao
import com.telecue.app.data.db.SessionReviewDao
import com.telecue.app.data.db.SessionReviewEntity
import com.telecue.app.data.db.UtteranceDao
import com.telecue.app.data.db.UtteranceEntity
import com.telecue.app.domain.CommitmentCandidate
import com.telecue.app.domain.CommitmentStatus
import com.telecue.app.domain.SellerProfile
import com.telecue.app.network.GatewayMemorySyncBatch
import com.telecue.app.network.SecondBrainInsightCard
import com.telecue.app.network.SyncedInsightCardDelta
import com.telecue.app.network.SyncedSecondBrainMemory
import com.telecue.app.network.buildTunSafeOkHttpClient
import com.telecue.app.network.parseSyncedMemoryJsonObject
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.add
import kotlinx.serialization.json.booleanOrNull
import kotlinx.serialization.json.buildJsonArray
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.floatOrNull
import kotlinx.serialization.json.intOrNull
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.longOrNull
import kotlinx.serialization.json.put
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import java.security.MessageDigest
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit
import kotlin.math.roundToInt

private fun stableCommitmentId(
    sourceUtteranceId: String,
    sourceQuote: String,
    summary: String = "",
): String {
    // Preserve case-sensitive commercial units (e.g., 100 Mb/s vs 100 MB/s) in commitment identity (P1-5).
    val normQuote = sourceQuote.trim().replace(Regex("\\s+"), " ")
    val normSummary = summary.trim().replace(Regex("\\s+"), " ")
    val norm = "${sourceUtteranceId.trim()}::$normQuote::$normSummary"
    val digest = MessageDigest.getInstance("SHA-256").digest(norm.toByteArray(Charsets.UTF_8))
    val hex = digest.take(6).joinToString("") { "%02x".format(it) }
    return "cm_$hex"
}

data class SessionReviewData(
    val sessionId: String,
    val newKnowledgeAndBlindSpots: List<String>,
    val requirementGapsAndNextSteps: List<String>,
    val commitmentCandidates: List<CommitmentCandidate>,
    val sellerCommunicationUpgrades: List<String>,
    val channel: String,
)

data class DeepAssistResult(
    val headline: String,
    val conceptBreakdown: String,
    val keyPoints: List<String>,
    val suggestedReply: String,
    val channel: String,
)

data class KnowledgeNoteResult(
    val title: String,
    val summary: String,
    val keyPoints: List<String>,
    val tags: List<String>,
    val sourceExcerpt: String,
    val channel: String,
    val memoryId: String = "",
    val vaultId: String = "",
    val cursorSeq: Long = 0L,
    val category: String = "knowledge_insight",
    val trustLevel: String = "session_memory",
    val sourceTrack: String = "mic",
)

interface ReviewGatewayApi {
    suspend fun fetchReview(
        sessionId: String,
        utterances: List<UtteranceEntity>,
        cues: List<CueEntity>,
        profile: SellerProfile,
    ): SessionReviewData?

    suspend fun fetchReview(
        sessionId: String,
        utterances: List<UtteranceEntity>,
        cues: List<CueEntity>,
        profile: SellerProfile,
        expectedVaultId: String?,
    ): SessionReviewData? = fetchReview(sessionId, utterances, cues, profile)

    suspend fun fetchDeepAssist(
        sessionId: String,
        utterances: List<UtteranceEntity>,
        profile: SellerProfile,
        currentCueLines: List<String> = emptyList(),
    ): DeepAssistResult? = null

    suspend fun fetchDeepAssist(
        sessionId: String,
        utterances: List<UtteranceEntity>,
        profile: SellerProfile,
        currentCueLines: List<String> = emptyList(),
        expectedVaultId: String?,
    ): DeepAssistResult? = fetchDeepAssist(sessionId, utterances, profile, currentCueLines)

    suspend fun captureKnowledgeNote(
        sessionId: String,
        utterances: List<UtteranceEntity>,
        profile: SellerProfile,
    ): KnowledgeNoteResult? = null

    suspend fun captureKnowledgeNote(
        sessionId: String,
        utterances: List<UtteranceEntity>,
        profile: SellerProfile,
        expectedVaultId: String?,
    ): KnowledgeNoteResult? = captureKnowledgeNote(sessionId, utterances, profile)

    suspend fun fetchMemorySync(
        afterCursor: Long = 0L,
        limit: Int = 100,
    ): GatewayMemorySyncBatch? = null

    suspend fun revokeMemory(memoryId: String): Boolean = false

    suspend fun revokeMemoryReturningUpdated(
        memoryId: String,
        sessionId: String? = null,
    ): Pair<Boolean, SyncedSecondBrainMemory?> = revokeMemory(memoryId) to null

    suspend fun revokeMemoryReturningUpdated(
        memoryId: String,
        sessionId: String?,
        expectedVaultId: String?,
    ): Pair<Boolean, SyncedSecondBrainMemory?> = revokeMemoryReturningUpdated(memoryId, sessionId)

    suspend fun deleteGatewaySession(sessionId: String): Boolean = false

    suspend fun deleteGatewaySession(
        sessionId: String,
        expectedVaultId: String?,
    ): Boolean = deleteGatewaySession(sessionId)

    suspend fun enrollSpeakerVoiceprint(
        embedding: List<Float>,
        modelId: String = "logmel-prosody-v3",
    ): Boolean = enrollSpeakerVoiceprintReturningVaultId(embedding, modelId) != null

    suspend fun enrollSpeakerVoiceprintReturningVaultId(
        embedding: List<Float>,
        modelId: String = "logmel-prosody-v3",
    ): String? = null
}

class OkHttpReviewGatewayApi(
    private val baseHttpUrlProvider: () -> String,
    private val authTokenProvider: () -> String = { "" },
    private val httpClient: OkHttpClient = buildTunSafeOkHttpClient(
        connectTimeoutSeconds = 10L,
        readTimeoutSeconds = 25L,
        writeTimeoutSeconds = 15L,
    ),
    private val defaultExpectedVaultId: String? = null,
) : ReviewGatewayApi {
    constructor(
        baseHttpUrl: String,
        authToken: String = "",
        httpClient: OkHttpClient = buildTunSafeOkHttpClient(
            connectTimeoutSeconds = 10L,
            readTimeoutSeconds = 25L,
            writeTimeoutSeconds = 15L,
        ),
    ) : this({ baseHttpUrl }, { authToken }, httpClient)

    fun pinnedTo(
        fixedHttpUrl: String,
        fixedAuthToken: String,
        fixedExpectedVaultId: String? = defaultExpectedVaultId,
    ): OkHttpReviewGatewayApi = OkHttpReviewGatewayApi(
        baseHttpUrlProvider = { fixedHttpUrl },
        authTokenProvider = { fixedAuthToken },
        httpClient = httpClient,
        defaultExpectedVaultId = fixedExpectedVaultId,
    )

    private fun resolveExpectedVaultHeader(explicitExpectedVaultId: String?): String =
        (explicitExpectedVaultId ?: defaultExpectedVaultId)?.trim().orEmpty()

    private val json = Json { ignoreUnknownKeys = true }

    suspend fun checkHealth(): Boolean = withContext(Dispatchers.IO) {
        val base = baseHttpUrlProvider().trim().trimEnd('/')
        if (base.isEmpty()) return@withContext false
        runCatching {
            httpClient.newBuilder()
                .callTimeout(4, TimeUnit.SECONDS)
                .connectTimeout(4, TimeUnit.SECONDS)
                .readTimeout(4, TimeUnit.SECONDS)
                .build()
                .newCall(Request.Builder().url("$base/health").get().build())
                .execute()
                .use { resp -> resp.isSuccessful }
        }.getOrDefault(false)
    }

    override suspend fun fetchReview(
        sessionId: String,
        utterances: List<UtteranceEntity>,
        cues: List<CueEntity>,
        profile: SellerProfile,
    ): SessionReviewData? = fetchReview(sessionId, utterances, cues, profile, expectedVaultId = null)

    override suspend fun fetchReview(
        sessionId: String,
        utterances: List<UtteranceEntity>,
        cues: List<CueEntity>,
        profile: SellerProfile,
        expectedVaultId: String?,
    ): SessionReviewData? = withContext(Dispatchers.IO) {
        val bodyJson = buildReviewRequestJson(sessionId, utterances, cues, profile)
        val reqBuilder = Request.Builder()
            .url("${baseHttpUrlProvider().trim().trimEnd('/')}/api/v1/sessions/$sessionId/review")
            .post(bodyJson.toRequestBody("application/json; charset=utf-8".toMediaType()))
        val cleanExpectedVid = resolveExpectedVaultHeader(expectedVaultId)
        if (cleanExpectedVid.isNotEmpty()) {
            reqBuilder.addHeader("X-Telecue-Vault-Id", cleanExpectedVid)
        }
        val token = authTokenProvider().trim()
        if (token.isNotEmpty()) {
            reqBuilder.addHeader("Authorization", "Bearer $token")
        }

        runCatching {
            httpClient.newCall(reqBuilder.build()).execute().use { resp ->
                if (!resp.isSuccessful) return@use null
                val raw = resp.body?.string() ?: return@use null
                parseReviewPayload(sessionId, raw, utterances)
            }
        }.getOrNull()
    }

    override suspend fun fetchDeepAssist(
        sessionId: String,
        utterances: List<UtteranceEntity>,
        profile: SellerProfile,
        currentCueLines: List<String>,
    ): DeepAssistResult? = fetchDeepAssist(sessionId, utterances, profile, currentCueLines, expectedVaultId = null)

    override suspend fun fetchDeepAssist(
        sessionId: String,
        utterances: List<UtteranceEntity>,
        profile: SellerProfile,
        currentCueLines: List<String>,
        expectedVaultId: String?,
    ): DeepAssistResult? = withContext(Dispatchers.IO) {
        val bodyJson = buildJsonObject {
            put("session_id", sessionId)
            put(
                "recent_utterances",
                buildJsonArray {
                    utterances.takeLast(16).forEach { u ->
                        add(
                            buildJsonObject {
                                put("utterance_id", u.utteranceId)
                                put("session_id", u.sessionId)
                                put("text", u.text)
                                put("speaker", u.speakerRole.lowercase())
                                put("track", if (u.track == "playback") "playback" else "mic")
                                put("start_ms", u.startMs)
                                put("end_ms", u.endMs)
                                put("is_final", u.isFinal)
                            },
                        )
                    }
                },
            )
            put(
                "current_cue_lines",
                buildJsonArray { currentCueLines.forEach { add(it) } },
            )
            put(
                "seller_profile",
                buildJsonObject {
                    put("owner_name", profile.ownerName)
                    put("product_summary", profile.productSummary)
                    put("pricing_boundaries", buildJsonArray { profile.pricingBoundaries.forEach { add(it) } })
                    put("delivery_boundaries", buildJsonArray { profile.deliveryBoundaries.forEach { add(it) } })
                    put("capabilities", buildJsonArray { profile.capabilities.forEach { add(it) } })
                },
            )
        }.toString()

        val reqBuilder = Request.Builder()
            .url("${baseHttpUrlProvider().trim().trimEnd('/')}/api/v1/sessions/$sessionId/deep-assist")
            .post(bodyJson.toRequestBody("application/json; charset=utf-8".toMediaType()))
        val cleanExpectedVid = resolveExpectedVaultHeader(expectedVaultId)
        if (cleanExpectedVid.isNotEmpty()) {
            reqBuilder.addHeader("X-Telecue-Vault-Id", cleanExpectedVid)
        }
        val token = authTokenProvider().trim()
        if (token.isNotEmpty()) {
            reqBuilder.addHeader("Authorization", "Bearer $token")
        }
        runCatching {
            httpClient.newCall(reqBuilder.build()).execute().use { resp ->
                if (!resp.isSuccessful) return@use null
                val raw = resp.body?.string() ?: return@use null
                val root = json.parseToJsonElement(raw).jsonObject
                DeepAssistResult(
                    headline = root["headline"]?.jsonPrimitive?.content.orEmpty(),
                    conceptBreakdown = root["concept_breakdown"]?.jsonPrimitive?.content.orEmpty(),
                    keyPoints = root["key_points"]?.jsonArray?.mapNotNull { it.jsonPrimitive.content } ?: emptyList(),
                    suggestedReply = root["suggested_reply"]?.jsonPrimitive?.content.orEmpty(),
                    channel = root["channel"]?.jsonPrimitive?.content ?: "slow",
                )
            }
        }.getOrNull()
    }

    override suspend fun captureKnowledgeNote(
        sessionId: String,
        utterances: List<UtteranceEntity>,
        profile: SellerProfile,
    ): KnowledgeNoteResult? = captureKnowledgeNote(sessionId, utterances, profile, expectedVaultId = null)

    override suspend fun captureKnowledgeNote(
        sessionId: String,
        utterances: List<UtteranceEntity>,
        profile: SellerProfile,
        expectedVaultId: String?,
    ): KnowledgeNoteResult? = withContext(Dispatchers.IO) {
        val bodyJson = buildJsonObject {
            put("session_id", sessionId)
            put(
                "recent_utterances",
                buildJsonArray {
                    utterances.takeLast(16).forEach { u ->
                        add(
                            buildJsonObject {
                                put("utterance_id", u.utteranceId)
                                put("session_id", u.sessionId)
                                put("text", u.text)
                                put("speaker", u.speakerRole.lowercase())
                                put("track", if (u.track == "playback") "playback" else "mic")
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
                },
            )
        }.toString()

        val reqBuilder = Request.Builder()
            .url("${baseHttpUrlProvider().trim().trimEnd('/')}/api/v1/sessions/$sessionId/knowledge-note")
            .post(bodyJson.toRequestBody("application/json; charset=utf-8".toMediaType()))
        val cleanExpectedVid = resolveExpectedVaultHeader(expectedVaultId)
        if (cleanExpectedVid.isNotEmpty()) {
            reqBuilder.addHeader("X-Telecue-Vault-Id", cleanExpectedVid)
        }
        val token = authTokenProvider().trim()
        if (token.isNotEmpty()) {
            reqBuilder.addHeader("Authorization", "Bearer $token")
        }
        runCatching {
            httpClient.newCall(reqBuilder.build()).execute().use { resp ->
                if (!resp.isSuccessful) return@use null
                val raw = resp.body?.string() ?: return@use null
                val root = json.parseToJsonElement(raw).jsonObject
                KnowledgeNoteResult(
                    title = root["title"]?.jsonPrimitive?.content.orEmpty(),
                    summary = root["summary"]?.jsonPrimitive?.content.orEmpty(),
                    keyPoints = root["key_points"]?.jsonArray?.mapNotNull { it.jsonPrimitive.content } ?: emptyList(),
                    tags = root["tags"]?.jsonArray?.mapNotNull { it.jsonPrimitive.content } ?: emptyList(),
                    sourceExcerpt = root["source_excerpt"]?.jsonPrimitive?.content.orEmpty(),
                    channel = root["channel"]?.jsonPrimitive?.content ?: "slow",
                    memoryId = root["memory_id"]?.jsonPrimitive?.content.orEmpty(),
                    vaultId = root["vault_id"]?.jsonPrimitive?.content.orEmpty(),
                    cursorSeq = root["cursor_seq"]?.jsonPrimitive?.longOrNull ?: 0L,
                    category = root["category"]?.jsonPrimitive?.content ?: "knowledge_insight",
                    trustLevel = root["trust_level"]?.jsonPrimitive?.content ?: "session_memory",
                    sourceTrack = root["source_track"]?.jsonPrimitive?.content ?: "mic",
                )
            }
        }.getOrNull()
    }

    override suspend fun fetchMemorySync(
        afterCursor: Long,
        limit: Int,
    ): GatewayMemorySyncBatch? = withContext(Dispatchers.IO) {
        val base = baseHttpUrlProvider().trim().trimEnd('/')
        if (base.isEmpty()) return@withContext null
        val safeAfter = afterCursor.coerceAtLeast(0L)
        val safeLimit = limit.coerceIn(1, 250)
        val reqBuilder = Request.Builder()
            .url("$base/api/v1/memories/sync?after_cursor=$safeAfter&limit=$safeLimit")
            .get()
        val token = authTokenProvider().trim()
        if (token.isNotEmpty()) {
            reqBuilder.addHeader("Authorization", "Bearer $token")
        }
        runCatching {
            httpClient.newCall(reqBuilder.build()).execute().use { resp ->
                if (!resp.isSuccessful) return@use null
                val raw = resp.body?.string() ?: return@use null
                parseMemorySyncBatch(raw, safeAfter)
            }
        }.getOrNull()
    }

    override suspend fun revokeMemory(memoryId: String): Boolean =
        revokeMemoryReturningUpdated(memoryId, sessionId = null, expectedVaultId = null).first

    override suspend fun revokeMemoryReturningUpdated(
        memoryId: String,
        sessionId: String?,
    ): Pair<Boolean, SyncedSecondBrainMemory?> =
        revokeMemoryReturningUpdated(memoryId, sessionId, expectedVaultId = null)

    override suspend fun revokeMemoryReturningUpdated(
        memoryId: String,
        sessionId: String?,
        expectedVaultId: String?,
    ): Pair<Boolean, SyncedSecondBrainMemory?> = withContext(Dispatchers.IO) {
        val cleanId = memoryId.trim()
        val cleanSid = sessionId?.trim().orEmpty()
        val cleanExpectedVid = resolveExpectedVaultHeader(expectedVaultId)
        val base = baseHttpUrlProvider().trim().trimEnd('/')
        if (cleanId.isEmpty() || base.isEmpty()) return@withContext (false to null)
        val payloadJson = if (cleanSid.isNotEmpty()) {
            buildJsonObject { put("session_id", cleanSid) }.toString()
        } else {
            "{}"
        }
        val reqBuilder = Request.Builder()
            .url("$base/api/v1/memories/$cleanId/revoke")
            .post(payloadJson.toRequestBody("application/json; charset=utf-8".toMediaType()))
        if (cleanExpectedVid.isNotEmpty()) {
            reqBuilder.addHeader("X-Telecue-Vault-Id", cleanExpectedVid)
        }
        val token = authTokenProvider().trim()
        if (token.isNotEmpty()) {
            reqBuilder.addHeader("Authorization", "Bearer $token")
        }
        runCatching {
            httpClient.newCall(reqBuilder.build()).execute().use { resp ->
                if (!resp.isSuccessful) return@use (false to null)
                val raw = resp.body?.string().orEmpty()
                val root = runCatching { json.parseToJsonElement(raw).jsonObject }.getOrNull()
                val respVid = root?.get("vault_id")?.jsonPrimitive?.content?.trim().orEmpty()
                if (cleanExpectedVid.isNotEmpty() && respVid.isNotEmpty() && respVid != cleanExpectedVid) {
                    return@use (false to null)
                }
                val updatedMem = runCatching {
                    val memObj = root?.get("memory")?.jsonObject
                    if (memObj != null) parseSyncedMemoryJsonObject(memObj) else null
                }.getOrNull()
                true to updatedMem
            }
        }.getOrDefault(false to null)
    }

    override suspend fun deleteGatewaySession(sessionId: String): Boolean =
        deleteGatewaySession(sessionId, expectedVaultId = null)

    override suspend fun deleteGatewaySession(
        sessionId: String,
        expectedVaultId: String?,
    ): Boolean = withContext(Dispatchers.IO) {
        val cleanSid = sessionId.trim()
        val cleanExpectedVid = resolveExpectedVaultHeader(expectedVaultId)
        val base = baseHttpUrlProvider().trim().trimEnd('/')
        if (cleanSid.isEmpty() || base.isEmpty()) return@withContext false
        val reqBuilder = Request.Builder()
            .url("$base/api/v1/sessions/$cleanSid")
            .delete()
        if (cleanExpectedVid.isNotEmpty()) {
            reqBuilder.addHeader("X-Telecue-Vault-Id", cleanExpectedVid)
        }
        val token = authTokenProvider().trim()
        if (token.isNotEmpty()) {
            reqBuilder.addHeader("Authorization", "Bearer $token")
        }
        runCatching {
            httpClient.newCall(reqBuilder.build()).execute().use { resp ->
                if (!resp.isSuccessful) return@use false
                if (cleanExpectedVid.isNotEmpty()) {
                    val raw = resp.body?.string().orEmpty()
                    val respVid = runCatching {
                        json.parseToJsonElement(raw).jsonObject["vault_id"]?.jsonPrimitive?.content?.trim()
                    }.getOrNull().orEmpty()
                    if (respVid.isNotEmpty() && respVid != cleanExpectedVid) {
                        return@use false
                    }
                }
                true
            }
        }.getOrDefault(false)
    }

    override suspend fun enrollSpeakerVoiceprint(
        embedding: List<Float>,
        modelId: String,
    ): Boolean = enrollSpeakerVoiceprintReturningVaultId(embedding, modelId) != null

    override suspend fun enrollSpeakerVoiceprintReturningVaultId(
        embedding: List<Float>,
        modelId: String,
    ): String? = withContext(Dispatchers.IO) {
        val base = baseHttpUrlProvider().trim().trimEnd('/')
        if (base.isEmpty() || embedding.isEmpty() || embedding.any { !it.isFinite() }) {
            return@withContext null
        }
        val bodyJson = buildJsonObject {
            put("embedding", buildJsonArray { embedding.forEach { add(it) } })
            put("model_id", modelId.trim().ifEmpty { "logmel-prosody-v3" })
        }.toString()
        val reqBuilder = Request.Builder()
            .url("$base/api/v1/speaker/enroll")
            .post(bodyJson.toRequestBody("application/json; charset=utf-8".toMediaType()))
        val cleanExpectedVid = resolveExpectedVaultHeader(null)
        if (cleanExpectedVid.isNotEmpty()) {
            reqBuilder.addHeader("X-Telecue-Vault-Id", cleanExpectedVid)
        }
        val token = authTokenProvider().trim()
        if (token.isNotEmpty()) {
            reqBuilder.addHeader("Authorization", "Bearer $token")
        }
        runCatching {
            httpClient.newCall(reqBuilder.build()).execute().use { resp ->
                if (!resp.isSuccessful) return@use null
                val raw = resp.body?.string().orEmpty()
                val respVid = runCatching {
                    json.parseToJsonElement(raw).jsonObject["vault_id"]?.jsonPrimitive?.content?.trim()
                }.getOrNull().orEmpty()
                // R2-P1-04: Reject incomplete enrollment responses with missing/blank vault_id!
                if (respVid.isBlank()) {
                    return@use null
                }
                if (cleanExpectedVid.isNotEmpty() && respVid != cleanExpectedVid) {
                    return@use null
                }
                respVid
            }
        }.getOrNull()
    }

    internal fun parseMemorySyncBatch(raw: String, fallbackCursor: Long = 0L): GatewayMemorySyncBatch? {
        val root = runCatching { json.parseToJsonElement(raw).jsonObject }.getOrNull() ?: return null
        val memories = root["memories"]?.jsonArray?.mapNotNull { el ->
            val obj = runCatching { el.jsonObject }.getOrNull() ?: return@mapNotNull null
            val parsed = parseSyncedMemoryJsonObject(obj)
            if (parsed.memoryId.isBlank()) null else parsed
        } ?: emptyList()

        val cards = root["cards"]?.jsonArray?.mapNotNull { el ->
            val c = runCatching { el.jsonObject }.getOrNull() ?: return@mapNotNull null
            val cardId = c["card_id"]?.jsonPrimitive?.content.orEmpty()
            val sessionId = c["session_id"]?.jsonPrimitive?.content.orEmpty()
            if (cardId.isBlank() || sessionId.isBlank()) return@mapNotNull null
            val pts = c["key_points"]?.jsonArray?.mapNotNull { it.jsonPrimitive.content } ?: emptyList()
            val cSeq = c["cursor_seq"]?.jsonPrimitive?.longOrNull ?: 0L
            SyncedInsightCardDelta(
                card = SecondBrainInsightCard(
                    cardId = cardId,
                    traceId = c["trace_id"]?.jsonPrimitive?.content.orEmpty(),
                    sessionId = sessionId,
                    triggerTurnId = c["trigger_turn_id"]?.jsonPrimitive?.content.orEmpty(),
                    kind = c["kind"]?.jsonPrimitive?.content ?: "voice_answer",
                    headline = c["headline"]?.jsonPrimitive?.content.orEmpty(),
                    summary = c["summary"]?.jsonPrimitive?.content.orEmpty(),
                    keyPoints = pts,
                    suggestedAction = c["suggested_action"]?.jsonPrimitive?.content.orEmpty(),
                    contextVersion = c["context_version"]?.jsonPrimitive?.intOrNull ?: 1,
                    createdAtMs = c["created_at_ms"]?.jsonPrimitive?.longOrNull ?: 0L,
                    channel = c["channel"]?.jsonPrimitive?.content ?: "slow",
                    vaultId = c["vault_id"]?.jsonPrimitive?.content?.takeIf { it.isNotBlank() }
                        ?: root["vault_id"]?.jsonPrimitive?.content.orEmpty(),
                    cursorSeq = cSeq,
                ),
                cursorSeq = cSeq,
                status = c["status"]?.jsonPrimitive?.content ?: "active",
                updatedAtMs = c["updated_at_ms"]?.jsonPrimitive?.longOrNull ?: 0L,
            )
        } ?: emptyList()

        return GatewayMemorySyncBatch(
            vaultId = root["vault_id"]?.jsonPrimitive?.content.orEmpty(),
            memories = memories,
            cards = cards,
            nextCursor = root["next_cursor"]?.jsonPrimitive?.longOrNull ?: fallbackCursor,
            hasMore = root["has_more"]?.jsonPrimitive?.booleanOrNull ?: false,
        )
    }

    internal fun buildReviewRequestJson(
        sessionId: String,
        utterances: List<UtteranceEntity>,
        cues: List<CueEntity>,
        profile: SellerProfile,
    ): String =
        buildJsonObject {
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
                                put("track", if (u.track == "playback") "playback" else "mic")
                                put("start_ms", u.startMs)
                                put("end_ms", u.endMs)
                                put("is_final", u.isFinal)
                            },
                        )
                    }
                },
            )
            put(
                "cues",
                buildJsonArray {
                    cues.forEach { c ->
                        val cat = when (c.category) {
                            "CONCEPT_DECODE" -> "concept_decode"
                            "REQUIREMENT_PROBE" -> "requirement_probe"
                            else -> "blind_spot_rescue"
                        }
                        val src = when (c.source) {
                            "AUTO_SHADOW" -> "auto_shadow"
                            "AUTO_LIVE" -> "auto_live"
                            else -> "manual"
                        }
                        add(
                            buildJsonObject {
                                put("trace_id", c.traceId)
                                put("cue_id", c.cueId)
                                put("trigger_utterance_id", c.triggerUtteranceId)
                                put("topic_key", c.topicKey)
                                put("category", cat)
                                put("priority", c.priority.coerceIn(1, 100))
                                put("context_version", c.contextVersion)
                                put("expires_at_ms", c.expiresAtMs)
                                put(
                                    "lines",
                                    buildJsonArray {
                                        add(c.line1.ifBlank { "Cue" })
                                        if (c.line2.isNotBlank()) add(c.line2)
                                    },
                                )
                                put("source", src)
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

    internal fun parseReviewPayload(
        sessionId: String,
        raw: String,
        utterances: List<UtteranceEntity> = emptyList(),
    ): SessionReviewData? {
        val obj = runCatching { json.parseToJsonElement(raw).jsonObject }.getOrNull() ?: return null
        val byId = utterances.associateBy { it.utteranceId }
        val seenIds = mutableSetOf<String>()
        val commitments = obj["commitment_candidates"]?.jsonArray?.mapNotNull { el ->
            val item = el.jsonObject
            val uttId = item["source_utterance_id"]?.jsonPrimitive?.content.orEmpty().trim()
            val quote = item["source_quote"]?.jsonPrimitive?.content.orEmpty().trim()
            val summary = item["summary"]?.jsonPrimitive?.content.orEmpty().trim()
            if (summary.isEmpty() || quote.isEmpty()) return@mapNotNull null
            if (byId.isNotEmpty()) {
                val src = byId[uttId] ?: return@mapNotNull null
                if (src.track == "playback" || src.speakerRole.equals("MEDIA", ignoreCase = true)) {
                    return@mapNotNull null
                }
                val normQuote = quote.replace(Regex("\\s+"), " ").lowercase()
                val normText = src.text.trim().replace(Regex("\\s+"), " ").lowercase()
                if (normQuote.length < 2 || !normText.contains(normQuote)) return@mapNotNull null
            }
            val uniqueId = stableCommitmentId(uttId, quote, summary)
            if (!seenIds.add(uniqueId)) return@mapNotNull null
            CommitmentCandidate(
                commitmentId = uniqueId,
                summary = summary,
                sourceUtteranceId = uttId,
                sourceQuote = quote,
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
    private val sessionDao: SessionDao? = null,
    private val clockMs: () -> Long = { System.currentTimeMillis() },
) {
    private val json = Json { ignoreUnknownKeys = true }
    private val reviewMutex = Mutex()
    private val sessionFetchMutexes = ConcurrentHashMap<String, Mutex>()

    suspend fun loadOfflineOrRefresh(
        sessionId: String,
        onlineApi: ReviewGatewayApi? = null,
        preferCachedOnline: Boolean = false,
        expectedVaultId: String? = null,
    ): SessionReviewData {
        val sessionLock = sessionFetchMutexes.computeIfAbsent(sessionId) { Mutex() }
        return sessionLock.withLock {
            val allUtterances = utteranceDao.listForSession(sessionId)
            val cues = cueDao.listForSession(sessionId)
            val profile = profileRepository.loadOrDefault()
            val sessionStatus = sessionDao?.getById(sessionId)?.status.orEmpty()
            val inputFp = computeReviewInputFingerprint(sessionStatus, allUtterances, cues, profile)
            if (preferCachedOnline) {
                val cachedOnline = reviewMutex.withLock {
                    reviewDao.getBySessionId(sessionId)
                        ?.takeIf {
                            it.channel.isNotBlank() &&
                                !it.channel.startsWith("offline_local_fallback") &&
                                it.channel.substringAfter("#fp_", "") == inputFp
                        }
                        ?.let { entityToDomain(it) }
                }
                if (cachedOnline != null) {
                    return@withLock cachedOnline
                }
            }
            val mediaUtteranceIds = allUtterances
                .filter { it.track == "playback" || it.speakerRole.equals("MEDIA", ignoreCase = true) }
                .mapTo(mutableSetOf()) { it.utteranceId }
            val refreshed = if (onlineApi != null) {
                onlineApi.fetchReview(sessionId, allUtterances, cues, profile, expectedVaultId)?.let { online ->
                    // N17: Reject any online commitment referencing a playback/MEDIA utterance!
                    online.copy(
                        commitmentCandidates = online.commitmentCandidates.filter { cand ->
                            cand.sourceUtteranceId !in mediaUtteranceIds
                        },
                    )
                }
            } else {
                null
            }

            // Re-read the latest persisted decisions atomically under mutex so clicks during network I/O are never lost (P1-5).
            reviewMutex.withLock {
                // Never recreate a review row for a session deleted while online fetch was in flight (P0-12A).
                val sessionDeleted = sessionDao != null && sessionDao.getById(sessionId) == null
                val latestUtterances = utteranceDao.listForSession(sessionId)
                val latestCues = cueDao.listForSession(sessionId)
                val latestProfile = profileRepository.loadOrDefault()
                val latestFp = computeReviewInputFingerprint(
                    sessionDao?.getById(sessionId)?.status.orEmpty(),
                    latestUtterances,
                    latestCues,
                    latestProfile,
                )
                val latestCached = reviewDao.getBySessionId(sessionId)?.let { entityToDomain(it) }
                if (refreshed != null) {
                    val merged = mergePreservingDecisions(latestCached, refreshed)
                    if (!sessionDeleted) {
                        // R6-P2-1: Tag online review strictly with the fingerprint of the inputs it actually processed!
                        persist(merged, inputFp)
                    }
                    return@withLock merged
                }
                if (latestCached != null) return@withLock latestCached

                val localFallback = buildLocalFallback(
                    sessionId = sessionId,
                    utterances = latestUtterances,
                    cues = latestCues,
                )
                if (!sessionDeleted) {
                    persist(localFallback, latestFp)
                }
                localFallback
            }
        }
    }

    suspend fun updateCommitmentStatus(
        sessionId: String,
        commitmentId: String,
        status: CommitmentStatus,
    ): SessionReviewData? = reviewMutex.withLock {
        val existingRow = reviewDao.getBySessionId(sessionId) ?: return@withLock null
        val preservedFp = existingRow.channel.substringAfter("#fp_", "")
        val current = entityToDomain(existingRow)
        val updated = current.copy(
            commitmentCandidates = current.commitmentCandidates.map { item ->
                if (item.commitmentId == commitmentId) item.copy(status = status) else item
            },
        )
        persist(updated, preservedFp)
        updated
    }

    suspend fun listUnreviewedDismissedCues(sessionId: String): List<CueEntity> =
        cueDao.listUnreviewedDismissed(sessionId)

    /**
     * Approves a dismissed Cue topic into SellerProfile.knownTopics AFTER explicit Owner confirmation.
     * Returns the added topic key (or null if already present) so undo removes ONLY that topic without
     * clobbering unrelated later manual edits to SellerProfile.
     */
    suspend fun approveDismissedCueIntoProfile(cueId: String, topicKey: String): String? {
        val cleanTopic = topicKey.trim()
        val before = profileRepository.loadOrDefault()
        val alreadyPresent = before.knownTopics.contains(cleanTopic)
        if (cleanTopic.isNotBlank() && !alreadyPresent) {
            profileRepository.save(before.copy(knownTopics = before.knownTopics + cleanTopic), nowMs = clockMs())
        }
        cueDao.markDismissedReviewed(cueId)
        return if (cleanTopic.isNotBlank() && !alreadyPresent) cleanTopic else null
    }

    suspend fun skipDismissedCue(cueId: String) {
        cueDao.markDismissedReviewed(cueId)
    }

    suspend fun undoApprovedTopic(topicKey: String) {
        val current = profileRepository.loadOrDefault()
        profileRepository.save(
            current.copy(knownTopics = current.knownTopics.filterNot { it == topicKey }),
            nowMs = clockMs(),
        )
    }

    private fun mergePreservingDecisions(
        cached: SessionReviewData?,
        refreshed: SessionReviewData,
    ): SessionReviewData {
        // Normalize refreshed candidate IDs using source evidence AND distinct promise summary (P1-5).
        val normalizedRefreshed = refreshed.commitmentCandidates.map { candidate ->
            candidate.copy(
                commitmentId = stableCommitmentId(
                    candidate.sourceUtteranceId,
                    candidate.sourceQuote,
                    candidate.summary,
                ),
            )
        }.distinctBy { it.commitmentId }

        if (cached == null) return refreshed.copy(commitmentCandidates = normalizedRefreshed)

        val decidedCached = cached.commitmentCandidates
            .filter { it.status != CommitmentStatus.UNCONFIRMED }
            .associateBy {
                stableCommitmentId(it.sourceUtteranceId, it.sourceQuote, it.summary)
            }
        if (decidedCached.isEmpty()) return refreshed.copy(commitmentCandidates = normalizedRefreshed)

        val matchedIds = mutableSetOf<String>()
        val merged = normalizedRefreshed.map { candidate ->
            val prior = decidedCached[candidate.commitmentId]
            if (prior != null) {
                matchedIds.add(candidate.commitmentId)
                candidate.copy(status = prior.status)
            } else {
                candidate
            }
        }
        // Retain prior Owner Confirmed/Rejected decisions even when omitted or re-quoted by a later refresh.
        val retainedUnmatched = decidedCached
            .filterKeys { it !in matchedIds }
            .values
            .toList()

        return refreshed.copy(commitmentCandidates = merged + retainedUnmatched)
    }

    private fun computeReviewInputFingerprint(
        sessionStatus: String,
        utterances: List<UtteranceEntity>,
        cues: List<CueEntity>,
        profile: SellerProfile,
    ): String {
        val raw = buildString {
            append(sessionStatus).append("::")
            utterances.forEach { u ->
                append(u.utteranceId).append('|')
                    .append(u.track).append('|')
                    .append(u.speakerRole).append('|')
                    .append(u.text).append('\n')
            }
            append("::")
            cues.forEach { c ->
                append(c.cueId).append('|')
                    .append(c.dismissed).append('|')
                    .append(c.topicKey).append('|')
                    .append(c.category).append('|')
                    .append(c.line1).append('|')
                    .append(c.line2).append('\n')
            }
            append("::")
            append(profile.ownerName).append('|')
                .append(profile.productSummary).append('|')
                .append(profile.profileRevision).append('\n')
            append(profile.pricingBoundaries.joinToString("\u001f")).append('\n')
            append(profile.deliveryBoundaries.joinToString("\u001f")).append('\n')
            append(profile.capabilities.joinToString("\u001f")).append('\n')
            append(profile.knownTopics.joinToString("\u001f")).append('\n')
            append(profile.blindSpots.joinToString("\u001f"))
        }
        val digest = MessageDigest.getInstance("SHA-256").digest(raw.toByteArray(Charsets.UTF_8))
        return digest.take(8).joinToString("") { "%02x".format(it) }
    }

    private suspend fun persist(review: SessionReviewData, inputFingerprint: String = "") {
        val baseChannel = review.channel.substringBefore("#fp_")
        val storedChannel = if (inputFingerprint.isNotEmpty()) "$baseChannel#fp_$inputFingerprint" else baseChannel
        reviewDao.upsert(
            SessionReviewEntity(
                sessionId = review.sessionId,
                newKnowledgeJson = json.encodeToString(review.newKnowledgeAndBlindSpots),
                requirementGapsJson = json.encodeToString(review.requirementGapsAndNextSteps),
                commitmentsJson = json.encodeToString(review.commitmentCandidates),
                upgradesJson = json.encodeToString(review.sellerCommunicationUpgrades),
                channel = storedChannel,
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
            channel = entity.channel.substringBefore("#fp_"),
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
        val candidates = utterances.mapNotNull { u ->
            if (u.track == "playback" || u.speakerRole.equals("MEDIA", ignoreCase = true)) {
                return@mapNotNull null
            }
            if (commitmentRegex.containsMatchIn(u.text)) {
                val summary = u.text.take(90)
                CommitmentCandidate(
                    commitmentId = stableCommitmentId(u.utteranceId, u.text, summary),
                    summary = summary,
                    sourceUtteranceId = u.utteranceId,
                    sourceQuote = u.text,
                    confidence = if (u.speakerRole == "OWNER") 0.72f else 0.45f,
                    status = CommitmentStatus.UNCONFIRMED,
                )
            } else {
                null
            }
        }.distinctBy { it.commitmentId }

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
