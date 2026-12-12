package com.telecue.app.network

import com.telecue.app.cue.LiveCue
import com.telecue.app.domain.CueCategory
import com.telecue.app.domain.CueSource
import com.telecue.app.domain.SellerProfile
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.receiveAsFlow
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
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong
import kotlin.math.min

sealed interface GatewayEvent {
    data object Connected : GatewayEvent
    data class Disconnected(val reason: String) : GatewayEvent
    data class SessionAck(val sessionId: String, val contextVersion: Int) : GatewayEvent
    data class SessionEnded(val sessionId: String) : GatewayEvent
    data class UtteranceReceived(
        val utteranceId: String,
        val text: String,
        val startMs: Long,
        val endMs: Long,
        val isFinal: Boolean,
        val revision: Int = 1,
        val stability: Double = 1.0,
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

    data class GatewayError(val code: String, val message: String) : GatewayEvent
}

/**
 * Per-connection scoped event stream handle preventing any cross-session or stale-socket contamination (P0-2).
 */
data class GatewayConnectionHandle(
    val sessionId: String,
    val generation: Long,
    val events: Flow<GatewayEvent>,
)

interface GatewayClient {
    suspend fun connect(
        sessionId: String,
        sellerProfile: SellerProfile,
        contextVersion: Int,
    ): GatewayConnectionHandle

    suspend fun sendAudio(pcm16: ByteArray): Boolean
    suspend fun triggerManualCue(traceId: String, triggerUtteranceId: String?, contextVersion: Int)
    suspend fun updateContextVersion(contextVersion: Int)
    suspend fun endSession()
    fun disconnect()
}

data class BufferedAudioChunk(
    val pcm16: ByteArray,
    val captureStartMs: Long,
    val captureEndMs: Long,
)

/**
 * Bounded in-memory PCM buffer preventing OOM during weak mobile networks or elevators.
 * Supports non-destructive peek/remove and preserves original capture timestamps across flushes.
 */
class BoundedPcmRingBuffer(
    val maxBytes: Int = 512 * 1024,
) {
    private val queue = ArrayDeque<BufferedAudioChunk>()
    var bufferedBytes: Int = 0
        private set
    var droppedChunks: Int = 0
        private set

    fun enqueue(chunk: ByteArray, captureStartMs: Long = 0L, captureEndMs: Long = 0L) {
        if (chunk.isEmpty()) return
        if (chunk.size > maxBytes) {
            queue.clear()
            bufferedBytes = 0
            droppedChunks += 1
            queue.addLast(
                BufferedAudioChunk(
                    pcm16 = chunk.copyOfRange(chunk.size - maxBytes, chunk.size),
                    captureStartMs = captureStartMs,
                    captureEndMs = captureEndMs,
                ),
            )
            bufferedBytes = maxBytes
            return
        }
        while (bufferedBytes + chunk.size > maxBytes && queue.isNotEmpty()) {
            val evicted = queue.removeFirst()
            bufferedBytes -= evicted.pcm16.size
            droppedChunks += 1
        }
        queue.addLast(BufferedAudioChunk(chunk, captureStartMs, captureEndMs))
        bufferedBytes += chunk.size
    }

    fun peekFirst(): BufferedAudioChunk? = queue.firstOrNull()

    fun removeFirst(): BufferedAudioChunk? {
        if (queue.isEmpty()) return null
        val item = queue.removeFirst()
        bufferedBytes = maxOf(0, bufferedBytes - item.pcm16.size)
        return item
    }

    fun isNotEmpty(): Boolean = queue.isNotEmpty()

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
    private val baseWsUrlProvider: () -> String,
    private val authTokenProvider: () -> String = { "" },
    private val httpClient: OkHttpClient = OkHttpClient(),
) : GatewayClient {
    constructor(
        baseWsUrl: String,
        authToken: String = "",
        httpClient: OkHttpClient = OkHttpClient(),
    ) : this({ baseWsUrl }, { authToken }, httpClient)

    private val json = Json { ignoreUnknownKeys = true }
    private val generationSeq = AtomicLong(0L)

    @Volatile
    private var socket: WebSocket? = null

    @Volatile
    private var activeChannel: Channel<GatewayEvent>? = null

    @Volatile
    private var activeGeneration: Long = 0L

    @Volatile
    private var isConnected: Boolean = false

    override suspend fun connect(
        sessionId: String,
        sellerProfile: SellerProfile,
        contextVersion: Int,
    ): GatewayConnectionHandle {
        disconnect()
        val generation = generationSeq.incrementAndGet()
        val channel = Channel<GatewayEvent>(capacity = Channel.UNLIMITED)
        activeGeneration = generation
        activeChannel = channel

        val base = baseWsUrlProvider().trim().trimEnd('/')
        val url = "$base/ws/sessions/$sessionId"
        val reqBuilder = Request.Builder().url(url)
        val token = authTokenProvider().trim()
        if (token.isNotEmpty()) {
            reqBuilder.addHeader("Authorization", "Bearer $token")
        }
        val request = reqBuilder.build()
        val startPayload = buildSessionStartJson(sellerProfile, contextVersion)

        val disconnectEmitted = AtomicBoolean(false)
        lateinit var createdSocket: WebSocket
        createdSocket = httpClient.newWebSocket(
            request,
            object : WebSocketListener() {
                override fun onOpen(webSocket: WebSocket, response: Response) {
                    if (socket !== webSocket || activeGeneration != generation) return
                    isConnected = true
                    webSocket.send(startPayload)
                    channel.trySend(GatewayEvent.Connected)
                }

                override fun onMessage(webSocket: WebSocket, text: String) {
                    if (socket !== webSocket || activeGeneration != generation) return
                    parseGatewayMessage(text)?.let { channel.trySend(it) }
                }

                override fun onClosing(webSocket: WebSocket, code: Int, reason: String) {
                    if (socket !== webSocket || activeGeneration != generation) return
                    isConnected = false
                    webSocket.close(code, reason)
                    if (disconnectEmitted.compareAndSet(false, true)) {
                        channel.trySend(GatewayEvent.Disconnected(reason.ifBlank { "closing_$code" }))
                    }
                }

                override fun onClosed(webSocket: WebSocket, code: Int, reason: String) {
                    if (socket !== webSocket || activeGeneration != generation) return
                    isConnected = false
                    if (disconnectEmitted.compareAndSet(false, true)) {
                        channel.trySend(GatewayEvent.Disconnected(reason.ifBlank { "closed_$code" }))
                    }
                }

                override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) {
                    if (socket !== webSocket || activeGeneration != generation) return
                    isConnected = false
                    if (disconnectEmitted.compareAndSet(false, true)) {
                        channel.trySend(GatewayEvent.Disconnected(t.javaClass.simpleName))
                    }
                }
            },
        )
        socket = createdSocket
        return GatewayConnectionHandle(
            sessionId = sessionId,
            generation = generation,
            events = channel.receiveAsFlow(),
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
        val oldSocket = socket
        val oldChannel = activeChannel
        socket = null
        activeChannel = null
        isConnected = false
        oldSocket?.close(1000, "client_disconnect")
        oldChannel?.close()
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
            "session_ended" -> GatewayEvent.SessionEnded(
                sessionId = obj["session_id"]?.jsonPrimitive?.content.orEmpty(),
            )
            "utterance" -> {
                val u = obj["utterance"]?.jsonObject ?: return null
                GatewayEvent.UtteranceReceived(
                    utteranceId = u["utterance_id"]?.jsonPrimitive?.content.orEmpty(),
                    text = u["text"]?.jsonPrimitive?.content.orEmpty(),
                    startMs = u["start_ms"]?.jsonPrimitive?.longOrNull ?: 0L,
                    endMs = u["end_ms"]?.jsonPrimitive?.longOrNull ?: 0L,
                    isFinal = u["is_final"]?.jsonPrimitive?.booleanOrNull ?: true,
                    revision = u["revision"]?.jsonPrimitive?.intOrNull ?: 1,
                    stability = u["stability"]?.jsonPrimitive?.doubleOrNull ?: 1.0,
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
            "error" -> GatewayEvent.GatewayError(
                code = obj["code"]?.jsonPrimitive?.content.orEmpty(),
                message = obj["message"]?.jsonPrimitive?.content.orEmpty(),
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
