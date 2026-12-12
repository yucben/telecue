package com.telecue.app.network

import com.telecue.app.cue.LiveCue
import com.telecue.app.domain.CueCategory
import com.telecue.app.domain.CueSource
import com.telecue.app.domain.SellerProfile
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.asSharedFlow
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.add
import kotlinx.serialization.json.booleanOrNull
import kotlinx.serialization.json.buildJsonArray
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.doubleOrNull
import kotlinx.serialization.json.intOrNull
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.longOrNull
import kotlinx.serialization.json.put
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import okio.ByteString.Companion.toByteString
import kotlin.math.min

sealed interface GatewayEvent {
    data object Connected : GatewayEvent
    data class Disconnected(val reason: String) : GatewayEvent
    data class SessionAck(val sessionId: String, val contextVersion: Int) : GatewayEvent
    data class UtteranceReceived(
        val utteranceId: String,
        val text: String,
        val startMs: Long,
        val endMs: Long,
        val isFinal: Boolean,
    ) : GatewayEvent

    data class CueDelta(
        val traceId: String,
        val cueId: String,
        val contextVersion: Int,
        val delta: String,
    ) : GatewayEvent

    data class CueFinal(val cue: LiveCue) : GatewayEvent
    data class CueCancelled(
        val traceId: String,
        val reason: String,
        val contextVersion: Int,
    ) : GatewayEvent

    data class TelemetryReceived(
        val traceId: String,
        val stage: String,
        val tsMs: Long,
        val elapsedMs: Double?,
    ) : GatewayEvent
}

interface GatewayClient {
    val events: Flow<GatewayEvent>
    suspend fun connect(sessionId: String, sellerProfile: SellerProfile, contextVersion: Int)
    suspend fun sendAudio(pcm16: ByteArray): Boolean
    suspend fun triggerManualCue(traceId: String, triggerUtteranceId: String?, contextVersion: Int)
    suspend fun updateContextVersion(contextVersion: Int)
    suspend fun endSession()
    fun disconnect()
}

/**
 * Bounded in-memory PCM buffer preventing OOM during weak mobile networks or elevators.
 * Drops oldest chunks when maxBytes capacity is exceeded.
 */
class BoundedPcmRingBuffer(
    val maxBytes: Int = 512 * 1024,
) {
    private val queue = ArrayDeque<ByteArray>()
    var bufferedBytes: Int = 0
        private set
    var droppedChunks: Int = 0
        private set

    fun enqueue(chunk: ByteArray) {
        if (chunk.isEmpty()) return
        if (chunk.size > maxBytes) {
            queue.clear()
            bufferedBytes = 0
            droppedChunks += 1
            queue.addLast(chunk.copyOfRange(chunk.size - maxBytes, chunk.size))
            bufferedBytes = maxBytes
            return
        }
        while (bufferedBytes + chunk.size > maxBytes && queue.isNotEmpty()) {
            val evicted = queue.removeFirst()
            bufferedBytes -= evicted.size
            droppedChunks += 1
        }
        queue.addLast(chunk)
        bufferedBytes += chunk.size
    }

    fun drainAll(): List<ByteArray> {
        val items = queue.toList()
        queue.clear()
        bufferedBytes = 0
        return items
    }

    fun clear() {
        queue.clear()
        bufferedBytes = 0
    }
}

class ExponentialBackoffPolicy(
    private val initialDelayMs: Long = 500L,
    private val maxDelayMs: Long = 15_000L,
) {
    private var attempt = 0

    fun nextDelayMs(): Long {
        val factor = 1L shl min(attempt, 10)
        attempt += 1
        return min(initialDelayMs * factor, maxDelayMs)
    }

    fun reset() {
        attempt = 0
    }
}

class OkHttpGatewayClient(
    private val baseWsUrl: String,
    private val httpClient: OkHttpClient = OkHttpClient(),
) : GatewayClient {
    private val json = Json { ignoreUnknownKeys = true }
    private val _events = MutableSharedFlow<GatewayEvent>(extraBufferCapacity = 64)
    override val events: Flow<GatewayEvent> = _events.asSharedFlow()

    @Volatile
    private var socket: WebSocket? = null

    @Volatile
    private var isConnected: Boolean = false

    override suspend fun connect(
        sessionId: String,
        sellerProfile: SellerProfile,
        contextVersion: Int,
    ) {
        disconnect()
        val url = "${baseWsUrl.trimEnd('/')}/ws/sessions/$sessionId"
        val request = Request.Builder().url(url).build()
        val startPayload = buildSessionStartJson(sellerProfile, contextVersion)
        socket = httpClient.newWebSocket(
            request,
            object : WebSocketListener() {
                override fun onOpen(webSocket: WebSocket, response: Response) {
                    isConnected = true
                    webSocket.send(startPayload)
                    _events.tryEmit(GatewayEvent.Connected)
                }

                override fun onMessage(webSocket: WebSocket, text: String) {
                    parseGatewayMessage(text)?.let { _events.tryEmit(it) }
                }

                override fun onClosed(webSocket: WebSocket, code: Int, reason: String) {
                    isConnected = false
                    _events.tryEmit(GatewayEvent.Disconnected(reason.ifBlank { "closed_$code" }))
                }

                override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) {
                    isConnected = false
                    _events.tryEmit(GatewayEvent.Disconnected(t.javaClass.simpleName))
                }
            },
        )
    }

    override suspend fun sendAudio(pcm16: ByteArray): Boolean {
        val ws = socket
        if (!isConnected || ws == null) return false
        return ws.send(pcm16.toByteString())
    }

    override suspend fun triggerManualCue(
        traceId: String,
        triggerUtteranceId: String?,
        contextVersion: Int,
    ) {
        val payload = buildJsonObject {
            put("type", "manual_cue")
            put("trace_id", traceId)
            if (triggerUtteranceId != null) put("trigger_utterance_id", triggerUtteranceId)
            put("context_version", contextVersion)
        }.toString()
        socket?.send(payload)
    }

    override suspend fun updateContextVersion(contextVersion: Int) {
        val payload = buildJsonObject {
            put("type", "context_update")
            put("context_version", contextVersion)
        }.toString()
        socket?.send(payload)
    }

    override suspend fun endSession() {
        val payload = buildJsonObject { put("type", "session_end") }.toString()
        socket?.send(payload)
    }

    override fun disconnect() {
        isConnected = false
        socket?.close(1000, "client_disconnect")
        socket = null
    }

    private fun buildSessionStartJson(profile: SellerProfile, contextVersion: Int): String =
        buildJsonObject {
            put("type", "session_start")
            put("context_version", contextVersion)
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

    internal fun parseGatewayMessage(raw: String): GatewayEvent? {
        val obj = runCatching { json.parseToJsonElement(raw).jsonObject }.getOrNull() ?: return null
        return when (obj["type"]?.jsonPrimitive?.content) {
            "session_ack" -> GatewayEvent.SessionAck(
                sessionId = obj["session_id"]?.jsonPrimitive?.content.orEmpty(),
                contextVersion = obj["context_version"]?.jsonPrimitive?.intOrNull ?: 0,
            )
            "utterance" -> {
                val u = obj["utterance"]?.jsonObject ?: return null
                GatewayEvent.UtteranceReceived(
                    utteranceId = u["utterance_id"]?.jsonPrimitive?.content.orEmpty(),
                    text = u["text"]?.jsonPrimitive?.content.orEmpty(),
                    startMs = u["start_ms"]?.jsonPrimitive?.longOrNull ?: 0L,
                    endMs = u["end_ms"]?.jsonPrimitive?.longOrNull ?: 0L,
                    isFinal = u["is_final"]?.jsonPrimitive?.booleanOrNull ?: true,
                )
            }
            "cue_delta" -> GatewayEvent.CueDelta(
                traceId = obj["trace_id"]?.jsonPrimitive?.content.orEmpty(),
                cueId = obj["cue_id"]?.jsonPrimitive?.content.orEmpty(),
                contextVersion = obj["context_version"]?.jsonPrimitive?.intOrNull ?: 0,
                delta = obj["delta"]?.jsonPrimitive?.content.orEmpty(),
            )
            "cue_final" -> parseCueFinal(obj["cue"]?.jsonObject ?: return null)
            "cue_cancelled" -> GatewayEvent.CueCancelled(
                traceId = obj["trace_id"]?.jsonPrimitive?.content.orEmpty(),
                reason = obj["reason"]?.jsonPrimitive?.content.orEmpty(),
                contextVersion = obj["context_version"]?.jsonPrimitive?.intOrNull ?: 0,
            )
            "telemetry" -> GatewayEvent.TelemetryReceived(
                traceId = obj["trace_id"]?.jsonPrimitive?.content.orEmpty(),
                stage = obj["stage"]?.jsonPrimitive?.content.orEmpty(),
                tsMs = obj["ts_ms"]?.jsonPrimitive?.longOrNull ?: 0L,
                elapsedMs = obj["elapsed_ms"]?.jsonPrimitive?.doubleOrNull,
            )
            else -> null
        }
    }

    private fun parseCueFinal(cueObj: JsonObject): GatewayEvent.CueFinal {
        val lines = cueObj["lines"]?.jsonArray?.map { it.jsonPrimitive.content } ?: emptyList()
        val category = when (cueObj["category"]?.jsonPrimitive?.content) {
            "concept_decode" -> CueCategory.CONCEPT_DECODE
            "requirement_probe" -> CueCategory.REQUIREMENT_PROBE
            else -> CueCategory.BLIND_SPOT_RESCUE
        }
        val source = when (cueObj["source"]?.jsonPrimitive?.content) {
            "auto_shadow" -> CueSource.AUTO_SHADOW
            "auto_live" -> CueSource.AUTO_LIVE
            else -> CueSource.MANUAL
        }
        val cue = LiveCue(
            cueId = cueObj["cue_id"]?.jsonPrimitive?.content.orEmpty(),
            traceId = cueObj["trace_id"]?.jsonPrimitive?.content.orEmpty(),
            triggerUtteranceId = cueObj["trigger_utterance_id"]?.jsonPrimitive?.content.orEmpty(),
            topicKey = cueObj["topic_key"]?.jsonPrimitive?.content ?: "general",
            category = category,
            priority = cueObj["priority"]?.jsonPrimitive?.intOrNull ?: 75,
            contextVersion = cueObj["context_version"]?.jsonPrimitive?.intOrNull ?: 0,
            expiresAtMs = cueObj["expires_at_ms"]?.jsonPrimitive?.longOrNull ?: 0L,
            line1 = lines.getOrElse(0) { "" },
            line2 = lines.getOrElse(1) { "" },
            source = source,
        )
        return GatewayEvent.CueFinal(cue)
    }
}
