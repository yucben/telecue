package com.telecue.app.network

import com.telecue.app.audio.AudioTrackKind
import com.telecue.app.cue.LiveCue
import com.telecue.app.data.EncryptedAudioDiskSpool
import com.telecue.app.data.db.UtteranceEntity
import com.telecue.app.domain.CueCategory
import com.telecue.app.domain.CueSource
import com.telecue.app.domain.SellerProfile
import java.io.IOException
import java.net.Proxy
import java.net.ProxySelector
import java.net.SocketAddress
import java.net.URI
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.util.concurrent.TimeUnit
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
import kotlinx.serialization.json.floatOrNull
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
    data class SessionAck(
        val sessionId: String,
        val contextVersion: Int,
        val protocolVersion: Int = 1,
        val streamEpoch: Int = 0,
        val vaultId: String = "",
        val capabilities: Set<String> = emptySet(),
    ) : GatewayEvent

    data class SessionEnded(
        val sessionId: String,
        val lastAckedSeq: Long = 0L,
        val audioGapCount: Int = 0,
    ) : GatewayEvent

    data class AudioAck(
        val streamEpoch: Int,
        val ackedSeq: Long,
    ) : GatewayEvent

    data class AudioGap(
        val streamEpoch: Int,
        val fromSeq: Long,
        val toSeq: Long,
        val reason: String,
    ) : GatewayEvent
    data class UtteranceReceived(
        val utteranceId: String,
        val text: String,
        val startMs: Long,
        val endMs: Long,
        val isFinal: Boolean,
        val revision: Int = 1,
        val stability: Double = 1.0,
        val track: String = "mic",
        val speaker: String = "uncertain",
        val speakerConfidence: Float = 0f,
        val captureStartWallMs: Long = 0L,
        val captureWallMs: Long = 0L,
        val topicEpoch: Int = 0,
        val isBackfill: Boolean = false,
    ) : GatewayEvent

    data class InsightLoading(
        val traceId: String,
        val turnId: String,
        val contextVersion: Int,
        val message: String,
    ) : GatewayEvent

    data class InsightCardReceived(
        val card: SecondBrainInsightCard,
    ) : GatewayEvent

    data class MemorySavedReceived(
        val memory: SyncedSecondBrainMemory,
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

data class SecondBrainInsightCard(
    val cardId: String,
    val traceId: String,
    val sessionId: String,
    val triggerTurnId: String,
    val kind: String,
    val headline: String,
    val summary: String,
    val keyPoints: List<String> = emptyList(),
    val suggestedAction: String = "",
    val contextVersion: Int = 1,
    val createdAtMs: Long = 0L,
    val channel: String = "slow",
    val vaultId: String = "",
    val cursorSeq: Long = 0L,
)

data class SyncedSecondBrainMemory(
    val memoryId: String,
    val vaultId: String = "",
    val cursorSeq: Long = 0L,
    val sessionId: String,
    val triggerSessionId: String = "",
    val contributingSessionIds: List<String> = emptyList(),
    val category: String = "knowledge_insight",
    val title: String = "",
    val summary: String = "",
    val tags: List<String> = emptyList(),
    val sourceTrack: String = "mic",
    val sourceUtteranceIds: List<String> = emptyList(),
    val sourceQuote: String = "",
    val trustLevel: String = "session_memory",
    val status: String = "active",
    val createdAtMs: Long = 0L,
    val updatedAtMs: Long = 0L,
)

data class SyncedInsightCardDelta(
    val card: SecondBrainInsightCard,
    val cursorSeq: Long = 0L,
    val status: String = "active",
    val updatedAtMs: Long = 0L,
)

data class GatewayMemorySyncBatch(
    val vaultId: String = "",
    val memories: List<SyncedSecondBrainMemory> = emptyList(),
    val cards: List<SyncedInsightCardDelta> = emptyList(),
    val nextCursor: Long = 0L,
    val hasMore: Boolean = false,
)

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

    suspend fun connectV2(
        sessionId: String,
        sellerProfile: SellerProfile,
        contextVersion: Int,
        streamEpoch: Int = 1,
        recentUtterances: List<UtteranceEntity> = emptyList(),
        profileRevision: Int = 1,
    ): GatewayConnectionHandle = connect(sessionId, sellerProfile, contextVersion)

    suspend fun connectV3(
        sessionId: String,
        sellerProfile: SellerProfile,
        contextVersion: Int,
        streamEpoch: Int = 1,
        recentUtterances: List<UtteranceEntity> = emptyList(),
        profileRevision: Int = 1,
        protocolVersion: Int = 3,
        topicEpoch: Int = 1,
        ambientAuto: Boolean = true,
    ): GatewayConnectionHandle = connectV2(
        sessionId = sessionId,
        sellerProfile = sellerProfile,
        contextVersion = contextVersion,
        streamEpoch = streamEpoch,
        recentUtterances = recentUtterances,
        profileRevision = profileRevision,
    )

    suspend fun connectV3(
        sessionId: String,
        sellerProfile: SellerProfile,
        contextVersion: Int,
        streamEpoch: Int,
        recentUtterances: List<UtteranceEntity>,
        profileRevision: Int,
        protocolVersion: Int,
        topicEpoch: Int,
        ambientAuto: Boolean,
        expectedVaultId: String?,
        overrideWsUrl: String? = null,
    ): GatewayConnectionHandle = connectV3(
        sessionId = sessionId,
        sellerProfile = sellerProfile,
        contextVersion = contextVersion,
        streamEpoch = streamEpoch,
        recentUtterances = recentUtterances,
        profileRevision = profileRevision,
        protocolVersion = protocolVersion,
        topicEpoch = topicEpoch,
        ambientAuto = ambientAuto,
    )

    suspend fun connectV3(
        sessionId: String,
        sellerProfile: SellerProfile,
        contextVersion: Int,
        streamEpoch: Int,
        recentUtterances: List<UtteranceEntity>,
        profileRevision: Int,
        protocolVersion: Int,
        topicEpoch: Int,
        ambientAuto: Boolean,
        expectedVaultId: String?,
        overrideWsUrl: String? = null,
        ownerVoiceprint: List<Float>? = null,
        ownerVoiceprintModel: String = "",
    ): GatewayConnectionHandle = connectV3(
        sessionId = sessionId,
        sellerProfile = sellerProfile,
        contextVersion = contextVersion,
        streamEpoch = streamEpoch,
        recentUtterances = recentUtterances,
        profileRevision = profileRevision,
        protocolVersion = protocolVersion,
        topicEpoch = topicEpoch,
        ambientAuto = ambientAuto,
        expectedVaultId = expectedVaultId,
        overrideWsUrl = overrideWsUrl,
    )

    suspend fun sendAudio(pcm16: ByteArray): Boolean
    suspend fun sendSequencedAudio(streamEpoch: Int, audioSeq: Long, pcm16: ByteArray): Boolean =
        sendAudio(pcm16)
    suspend fun sendDualTrackAudio(
        streamEpoch: Int,
        audioSeq: Long,
        pcm16: ByteArray,
        track: AudioTrackKind = AudioTrackKind.MIC,
        captureWallMs: Long = 0L,
    ): Boolean = sendSequencedAudio(streamEpoch, audioSeq, pcm16)

    suspend fun sendDualTrackAudio(
        streamEpoch: Int,
        audioSeq: Long,
        pcm16: ByteArray,
        track: AudioTrackKind,
        captureWallMs: Long,
        isBackfill: Boolean,
    ): Boolean = sendDualTrackAudio(streamEpoch, audioSeq, pcm16, track, captureWallMs)

    suspend fun triggerManualCue(traceId: String, triggerUtteranceId: String?, contextVersion: Int)
    suspend fun triggerAutoCue(
        traceId: String,
        triggerUtteranceId: String?,
        contextVersion: Int,
        mode: String = "auto_shadow",
    ) {}
    suspend fun updateContextVersion(contextVersion: Int)
    suspend fun updateContextVersion(contextVersion: Int, resetTopic: Boolean) =
        updateContextVersion(contextVersion)
    suspend fun updateContextVersion(contextVersion: Int, resetTopic: Boolean, topicEpoch: Int) =
        updateContextVersion(contextVersion, resetTopic)
    suspend fun setAmbientAutoMode(enabled: Boolean) {}
    suspend fun updateSellerProfile(profile: SellerProfile) {}
    suspend fun endSession()
    fun disconnect()
}

fun encodeV2AudioFrame(streamEpoch: Int, audioSeq: Long, pcm16: ByteArray): ByteArray {
    val sampleCount = pcm16.size / 2
    val out = ByteArray(20 + pcm16.size)
    val buf = ByteBuffer.wrap(out).order(ByteOrder.BIG_ENDIAN)
    buf.put('T'.code.toByte())
    buf.put('C'.code.toByte())
    buf.put('Q'.code.toByte())
    buf.put('2'.code.toByte())
    buf.putInt(streamEpoch.coerceAtLeast(0))
    buf.putLong(audioSeq.coerceAtLeast(0L))
    buf.putInt(sampleCount.coerceAtLeast(0))
    buf.put(pcm16)
    return out
}

const val TRACK_FLAG_BACKFILL: Int = 0x80

fun encodeV3AudioFrame(
    streamEpoch: Int,
    audioSeq: Long,
    pcm16: ByteArray,
    track: AudioTrackKind = AudioTrackKind.MIC,
    captureWallMs: Long = 0L,
    isBackfill: Boolean = false,
): ByteArray {
    val sampleCount = pcm16.size / 2
    val out = ByteArray(29 + pcm16.size)
    val buf = ByteBuffer.wrap(out).order(ByteOrder.BIG_ENDIAN)
    buf.put('T'.code.toByte())
    buf.put('C'.code.toByte())
    buf.put('Q'.code.toByte())
    buf.put('3'.code.toByte())
    buf.putInt(streamEpoch.coerceAtLeast(0))
    buf.putLong(audioSeq.coerceAtLeast(0L))
    buf.putInt(sampleCount.coerceAtLeast(0))
    val wireTrackByte = if (isBackfill) {
        (track.wireId.toInt() or TRACK_FLAG_BACKFILL).toByte()
    } else {
        track.wireId
    }
    buf.put(wireTrackByte)
    buf.putLong(captureWallMs.coerceAtLeast(0L))
    buf.put(pcm16)
    return out
}

data class BufferedAudioChunk(
    val pcm16: ByteArray,
    val captureStartMs: Long,
    val captureEndMs: Long,
    val audioSeq: Long = 0L,
    val track: AudioTrackKind = AudioTrackKind.MIC,
    val topicEpoch: Int = 1,
    val contextVersion: Int = 1,
    val ambientEnabled: Boolean = true,
    val ambientGeneration: Int = 1,
    val bufferedAtClockMs: Long = 0L,
)

/**
 * Bounded PCM buffer preventing OOM during weak mobile networks, tunnels, or elevators.
 * Supports volatile RAM mode (default 512 KB, or fail-closed fallback when Keystore is unavailable)
 * and Android Keystore AES-256-GCM encrypted disk spool mode (strict <= 64 MB physical disk cap).
 */
class BoundedPcmRingBuffer(
    maxBytes: Int = 512 * 1024,
    private val diskSpool: EncryptedAudioDiskSpool? = null,
    private val fallbackRamMaxBytes: Int = 512 * 1024,
) {
    private data class ChunkEntry(
        val pcmByteSize: Int,
        val captureStartMs: Long,
        val captureEndMs: Long,
        val audioSeq: Long,
        val track: AudioTrackKind,
        val topicEpoch: Int,
        val contextVersion: Int,
        val ambientEnabled: Boolean,
        val ambientGeneration: Int,
        val bufferedAtClockMs: Long,
        val ramPcm: ByteArray? = null,
        val spoolHandle: EncryptedAudioDiskSpool.SpoolRecordHandle? = null,
    )

    private val configuredMaxBytes: Int = maxBytes

    val usingDiskSpool: Boolean
        get() = diskSpool?.isAvailable == true

    // R1-P1-5: Resolve effective capacity dynamically so any runtime Keystore/disk-spool failure
    // immediately clamps plaintext RAM retention to fallbackRamMaxBytes (512 KB)!
    val maxBytes: Int
        get() = if (diskSpool != null && !diskSpool.isAvailable) {
            minOf(configuredMaxBytes, fallbackRamMaxBytes)
        } else {
            configuredMaxBytes
        }

    val diskSpoolBytes: Long
        get() = if (usingDiskSpool) diskSpool!!.physicalDiskBytes else 0L

    private val queue = ArrayDeque<ChunkEntry>()
    private var cachedHead: BufferedAudioChunk? = null

    var bufferedBytes: Int = 0
        private set
    var droppedChunks: Int = 0
        private set
    var evictedAudioMs: Long = 0L
        private set
    var corruptedChunks: Int = 0
        private set

    @Synchronized
    fun enqueue(
        chunk: ByteArray,
        captureStartMs: Long = 0L,
        captureEndMs: Long = 0L,
        audioSeq: Long = 0L,
        track: AudioTrackKind = AudioTrackKind.MIC,
        topicEpoch: Int = 1,
        contextVersion: Int = 1,
        ambientEnabled: Boolean = true,
        ambientGeneration: Int = 1,
        bufferedAtClockMs: Long = 0L,
    ) {
        if (chunk.isEmpty()) return
        val currentCap = maxBytes
        val effectiveChunk = if (chunk.size > currentCap) {
            evictedAudioMs += (bufferedBytes + (chunk.size - currentCap)) / 32L
            releaseAllEntriesLocked()
            droppedChunks += 1
            chunk.copyOfRange(chunk.size - currentCap, chunk.size)
        } else {
            chunk
        }

        if (usingDiskSpool) {
            val spool = diskSpool!!
            val wireNeeded = effectiveChunk.size + EncryptedAudioDiskSpool.RECORD_OVERHEAD_BYTES
            if (wireNeeded.toLong() + 4096L > spool.maxDiskBytes) {
                droppedChunks += 1
                evictedAudioMs += effectiveChunk.size / 32L
                return
            }
            while (queue.isNotEmpty() &&
                (bufferedBytes.toLong() + effectiveChunk.size.toLong() > maxBytes.toLong() ||
                    spool.wouldExceedCap(wireNeeded, isPrepend = false))
            ) {
                evictOldestLocked()
            }
            val meta = EncryptedAudioDiskSpool.SpoolRecordMeta(
                audioSeq = audioSeq,
                trackWireId = track.wireId,
                captureStartMs = captureStartMs,
                captureEndMs = captureEndMs,
                topicEpoch = topicEpoch,
                contextVersion = contextVersion,
                pcmByteSize = effectiveChunk.size,
            )
            val handle = spool.writeRecord(effectiveChunk, meta, isPrepend = false)
            if (handle != null) {
                queue.addLast(
                    ChunkEntry(
                        pcmByteSize = effectiveChunk.size,
                        captureStartMs = captureStartMs,
                        captureEndMs = captureEndMs,
                        audioSeq = audioSeq,
                        track = track,
                        topicEpoch = topicEpoch,
                        contextVersion = contextVersion,
                        ambientEnabled = ambientEnabled,
                        ambientGeneration = ambientGeneration,
                        bufferedAtClockMs = bufferedAtClockMs,
                        spoolHandle = handle,
                    ),
                )
                bufferedBytes += effectiveChunk.size
                return
            }
            // If writeRecord failed closed at runtime, fall through ONLY if !usingDiskSpool under clamped 512KB RAM cap;
            // otherwise account drop without leaking above cap.
            if (usingDiskSpool) {
                droppedChunks += 1
                evictedAudioMs += effectiveChunk.size / 32L
                return
            }
        }

        val fallbackCap = maxBytes
        if (effectiveChunk.size > fallbackCap) {
            evictedAudioMs += (bufferedBytes + (effectiveChunk.size - fallbackCap)) / 32L
            releaseAllEntriesLocked()
            droppedChunks += 1
            val trimmed = effectiveChunk.copyOfRange(effectiveChunk.size - fallbackCap, effectiveChunk.size)
            queue.addLast(
                ChunkEntry(
                    pcmByteSize = trimmed.size,
                    captureStartMs = captureStartMs,
                    captureEndMs = captureEndMs,
                    audioSeq = audioSeq,
                    track = track,
                    topicEpoch = topicEpoch,
                    contextVersion = contextVersion,
                    ambientEnabled = ambientEnabled,
                    ambientGeneration = ambientGeneration,
                    bufferedAtClockMs = bufferedAtClockMs,
                    ramPcm = trimmed,
                ),
            )
            bufferedBytes += trimmed.size
            return
        }
        while (bufferedBytes.toLong() + effectiveChunk.size.toLong() > fallbackCap.toLong() && queue.isNotEmpty()) {
            evictOldestLocked()
        }
        queue.addLast(
            ChunkEntry(
                pcmByteSize = effectiveChunk.size,
                captureStartMs = captureStartMs,
                captureEndMs = captureEndMs,
                audioSeq = audioSeq,
                track = track,
                topicEpoch = topicEpoch,
                contextVersion = contextVersion,
                ambientEnabled = ambientEnabled,
                ambientGeneration = ambientGeneration,
                bufferedAtClockMs = bufferedAtClockMs,
                ramPcm = effectiveChunk,
            ),
        )
        bufferedBytes += effectiveChunk.size
    }

    @Synchronized
    fun prepend(chunk: BufferedAudioChunk) {
        if (chunk.pcm16.isEmpty()) return
        val currentCap = maxBytes
        if (bufferedBytes.toLong() + chunk.pcm16.size.toLong() > currentCap.toLong()) {
            droppedChunks += 1
            evictedAudioMs += chunk.pcm16.size / 32L
            return
        }
        if (usingDiskSpool) {
            val spool = diskSpool!!
            val wireNeeded = chunk.pcm16.size + EncryptedAudioDiskSpool.RECORD_OVERHEAD_BYTES
            if (spool.wouldExceedCap(wireNeeded, isPrepend = true)) {
                droppedChunks += 1
                evictedAudioMs += chunk.pcm16.size / 32L
                return
            }
            val meta = EncryptedAudioDiskSpool.SpoolRecordMeta(
                audioSeq = chunk.audioSeq,
                trackWireId = chunk.track.wireId,
                captureStartMs = chunk.captureStartMs,
                captureEndMs = chunk.captureEndMs,
                topicEpoch = chunk.topicEpoch,
                contextVersion = chunk.contextVersion,
                pcmByteSize = chunk.pcm16.size,
            )
            val handle = spool.writeRecord(chunk.pcm16, meta, isPrepend = true)
            if (handle != null) {
                cachedHead = null
                queue.addFirst(
                    ChunkEntry(
                        pcmByteSize = chunk.pcm16.size,
                        captureStartMs = chunk.captureStartMs,
                        captureEndMs = chunk.captureEndMs,
                        audioSeq = chunk.audioSeq,
                        track = chunk.track,
                        topicEpoch = chunk.topicEpoch,
                        contextVersion = chunk.contextVersion,
                        ambientEnabled = chunk.ambientEnabled,
                        ambientGeneration = chunk.ambientGeneration,
                        bufferedAtClockMs = chunk.bufferedAtClockMs,
                        spoolHandle = handle,
                    ),
                )
                bufferedBytes += chunk.pcm16.size
                return
            }
            if (usingDiskSpool || bufferedBytes.toLong() + chunk.pcm16.size.toLong() > maxBytes.toLong()) {
                droppedChunks += 1
                evictedAudioMs += chunk.pcm16.size / 32L
                return
            }
        }
        cachedHead = chunk
        queue.addFirst(
            ChunkEntry(
                pcmByteSize = chunk.pcm16.size,
                captureStartMs = chunk.captureStartMs,
                captureEndMs = chunk.captureEndMs,
                audioSeq = chunk.audioSeq,
                track = chunk.track,
                topicEpoch = chunk.topicEpoch,
                contextVersion = chunk.contextVersion,
                ambientEnabled = chunk.ambientEnabled,
                ambientGeneration = chunk.ambientGeneration,
                bufferedAtClockMs = chunk.bufferedAtClockMs,
                ramPcm = chunk.pcm16,
            ),
        )
        bufferedBytes += chunk.pcm16.size
    }

    @Synchronized
    fun peekFirst(): BufferedAudioChunk? {
        cachedHead?.let { return it }
        while (queue.isNotEmpty()) {
            val head = queue.first()
            val pcm = materializePcmLocked(head)
            if (pcm != null) {
                val built = BufferedAudioChunk(
                    pcm16 = pcm,
                    captureStartMs = head.captureStartMs,
                    captureEndMs = head.captureEndMs,
                    audioSeq = head.audioSeq,
                    track = head.track,
                    topicEpoch = head.topicEpoch,
                    contextVersion = head.contextVersion,
                    ambientEnabled = head.ambientEnabled,
                    ambientGeneration = head.ambientGeneration,
                    bufferedAtClockMs = head.bufferedAtClockMs,
                )
                cachedHead = built
                return built
            }
            // Tampered or unreadable encrypted record on disk: fail closed, account loss, and advance.
            val bad = queue.removeFirst()
            bad.spoolHandle?.let { diskSpool?.releaseRecord(it) }
            bufferedBytes = maxOf(0, bufferedBytes - bad.pcmByteSize)
            corruptedChunks += 1
            droppedChunks += 1
            evictedAudioMs += bad.pcmByteSize / 32L
        }
        return null
    }

    @Synchronized
    fun removeFirst(): BufferedAudioChunk? {
        val materialized = peekFirst() ?: return null
        cachedHead = null
        if (queue.isNotEmpty()) {
            val removed = queue.removeFirst()
            removed.spoolHandle?.let { diskSpool?.releaseRecord(it) }
            bufferedBytes = maxOf(0, bufferedBytes - removed.pcmByteSize)
        }
        return materialized
    }

    @Synchronized
    fun isNotEmpty(): Boolean = queue.isNotEmpty()

    @Synchronized
    fun minTopicMetadata(): Pair<Int, Int>? =
        queue.minByOrNull { it.topicEpoch }?.let { it.topicEpoch to it.contextVersion }

    @Synchronized
    fun clear() {
        queue.clear()
        cachedHead = null
        bufferedBytes = 0
        diskSpool?.clear()
    }

    private fun materializePcmLocked(entry: ChunkEntry): ByteArray? {
        entry.ramPcm?.let { return it }
        val handle = entry.spoolHandle ?: return null
        return diskSpool?.readRecord(handle)
    }

    private fun evictOldestLocked() {
        if (queue.isEmpty()) return
        cachedHead = null
        val evicted = queue.removeFirst()
        evicted.spoolHandle?.let { diskSpool?.releaseRecord(it) }
        bufferedBytes = maxOf(0, bufferedBytes - evicted.pcmByteSize)
        droppedChunks += 1
        evictedAudioMs += evicted.pcmByteSize / 32L
    }

    private fun releaseAllEntriesLocked() {
        cachedHead = null
        queue.clear()
        bufferedBytes = 0
        diskSpool?.clear()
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

/**
 * Bypasses Android VPN-injected system HTTP proxies (e.g. FlClash/Mihomo 127.0.0.1:7890) for
 * Tailscale (*.ts.net, 100.64.0.0/10), loopback, and RFC1918 LAN endpoints so OkHttp dials directly
 * through the OS/TUN routing table instead of sending an unroutable HTTP CONNECT domain tunnel.
 */
object TailscaleTunDirectProxySelector : ProxySelector() {
    override fun select(uri: URI?): List<Proxy> {
        val rawHost = uri?.host?.trim()?.trim('[', ']')?.lowercase().orEmpty()
        if (rawHost.isEmpty() || shouldBypassSystemHttpProxy(rawHost)) {
            return listOf(Proxy.NO_PROXY)
        }
        val fallback = runCatching { getDefault()?.select(uri) }.getOrNull()
        return if (fallback.isNullOrEmpty()) listOf(Proxy.NO_PROXY) else fallback
    }

    override fun connectFailed(uri: URI?, sa: SocketAddress?, ioe: IOException?) = Unit

    internal fun shouldBypassSystemHttpProxy(host: String): Boolean {
        val h = host.trim().trim('[', ']').lowercase()
        if (h == "localhost" || h == "::1" || h.endsWith(".ts.net") || h.endsWith(".local")) {
            return true
        }
        if (h.startsWith("fd7a:115c:a1e0:")) {
            return true
        }
        val parts = h.split('.')
        if (parts.size == 4 && parts.all { p -> p.isNotEmpty() && p.all { it.isDigit() } }) {
            val o0 = parts[0].toIntOrNull() ?: return false
            val o1 = parts[1].toIntOrNull() ?: return false
            if (o0 == 127 || o0 == 10) return true
            if (o0 == 192 && o1 == 168) return true
            if (o0 == 172 && o1 in 16..31) return true
            if (o0 == 100 && o1 in 64..127) return true
        }
        return false
    }
}

fun buildTunSafeOkHttpClient(
    connectTimeoutSeconds: Long = 10L,
    readTimeoutSeconds: Long = 10L,
    writeTimeoutSeconds: Long = 15L,
    pingIntervalSeconds: Long = 0L,
): OkHttpClient = OkHttpClient.Builder()
    .proxySelector(TailscaleTunDirectProxySelector)
    .connectTimeout(connectTimeoutSeconds, TimeUnit.SECONDS)
    .readTimeout(readTimeoutSeconds, TimeUnit.SECONDS)
    .writeTimeout(writeTimeoutSeconds, TimeUnit.SECONDS)
    .apply {
        if (pingIntervalSeconds > 0L) {
            pingInterval(pingIntervalSeconds, TimeUnit.SECONDS)
        }
    }
    .build()

class OkHttpGatewayClient(
    private val baseWsUrlProvider: () -> String,
    private val authTokenProvider: () -> String = { "" },
    private val httpClient: OkHttpClient = buildTunSafeOkHttpClient(pingIntervalSeconds = 20L),
) : GatewayClient {
    constructor(
        baseWsUrl: String,
        authToken: String = "",
        httpClient: OkHttpClient = buildTunSafeOkHttpClient(pingIntervalSeconds = 20L),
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
    ): GatewayConnectionHandle = connectV2(
        sessionId = sessionId,
        sellerProfile = sellerProfile,
        contextVersion = contextVersion,
        streamEpoch = 1,
        recentUtterances = emptyList(),
        profileRevision = 1,
    )

    override suspend fun connectV2(
        sessionId: String,
        sellerProfile: SellerProfile,
        contextVersion: Int,
        streamEpoch: Int,
        recentUtterances: List<UtteranceEntity>,
        profileRevision: Int,
    ): GatewayConnectionHandle = connectV3(
        sessionId = sessionId,
        sellerProfile = sellerProfile,
        contextVersion = contextVersion,
        streamEpoch = streamEpoch,
        recentUtterances = recentUtterances,
        profileRevision = profileRevision,
        protocolVersion = 2,
        topicEpoch = 1,
    )

    override suspend fun connectV3(
        sessionId: String,
        sellerProfile: SellerProfile,
        contextVersion: Int,
        streamEpoch: Int,
        recentUtterances: List<UtteranceEntity>,
        profileRevision: Int,
        protocolVersion: Int,
        topicEpoch: Int,
        ambientAuto: Boolean,
    ): GatewayConnectionHandle = connectV3(
        sessionId = sessionId,
        sellerProfile = sellerProfile,
        contextVersion = contextVersion,
        streamEpoch = streamEpoch,
        recentUtterances = recentUtterances,
        profileRevision = profileRevision,
        protocolVersion = protocolVersion,
        topicEpoch = topicEpoch,
        ambientAuto = ambientAuto,
        expectedVaultId = null,
        overrideWsUrl = null,
    )

    override suspend fun connectV3(
        sessionId: String,
        sellerProfile: SellerProfile,
        contextVersion: Int,
        streamEpoch: Int,
        recentUtterances: List<UtteranceEntity>,
        profileRevision: Int,
        protocolVersion: Int,
        topicEpoch: Int,
        ambientAuto: Boolean,
        expectedVaultId: String?,
        overrideWsUrl: String?,
    ): GatewayConnectionHandle = connectV3(
        sessionId = sessionId,
        sellerProfile = sellerProfile,
        contextVersion = contextVersion,
        streamEpoch = streamEpoch,
        recentUtterances = recentUtterances,
        profileRevision = profileRevision,
        protocolVersion = protocolVersion,
        topicEpoch = topicEpoch,
        ambientAuto = ambientAuto,
        expectedVaultId = expectedVaultId,
        overrideWsUrl = overrideWsUrl,
        ownerVoiceprint = null,
        ownerVoiceprintModel = "",
    )

    override suspend fun connectV3(
        sessionId: String,
        sellerProfile: SellerProfile,
        contextVersion: Int,
        streamEpoch: Int,
        recentUtterances: List<UtteranceEntity>,
        profileRevision: Int,
        protocolVersion: Int,
        topicEpoch: Int,
        ambientAuto: Boolean,
        expectedVaultId: String?,
        overrideWsUrl: String?,
        ownerVoiceprint: List<Float>?,
        ownerVoiceprintModel: String,
    ): GatewayConnectionHandle {
        disconnect()
        val generation = generationSeq.incrementAndGet()
        // R1-P2-15: Bounded primary event channel + overflow control reserve so non-essential streaming
        // partials/telemetry never grow unbounded while essential ACKs, finals, and disconnects always survive!
        val channel = Channel<GatewayEvent>(capacity = 512)
        val pendingCount = java.util.concurrent.atomic.AtomicInteger(0)
        activeGeneration = generation
        activeChannel = channel

        val disconnectEmitted = AtomicBoolean(false)

        fun emitGuaranteedDisconnect(reason: String, ws: WebSocket? = null) {
            if (!disconnectEmitted.compareAndSet(false, true)) return
            isConnected = false
            ws?.close(1001, reason.take(64))
            val ev = GatewayEvent.Disconnected(reason)
            if (channel.trySend(ev).isSuccess) {
                pendingCount.incrementAndGet()
                return
            }
            // R2-P1-06: Evict stale queued items if saturated at 512 so terminal Disconnected is NEVER dropped!
            repeat(32) {
                if (channel.tryReceive().isSuccess) {
                    pendingCount.decrementAndGet()
                }
                if (channel.trySend(ev).isSuccess) {
                    pendingCount.incrementAndGet()
                    return
                }
            }
        }

        fun deliverBounded(ev: GatewayEvent, ws: WebSocket? = null) {
            val isDroppableWhenSaturated = when (ev) {
                is GatewayEvent.UtteranceReceived -> !ev.isFinal
                is GatewayEvent.TelemetryReceived -> true
                is GatewayEvent.CueDelta -> true
                is GatewayEvent.InsightLoading -> true
                else -> false
            }
            if (isDroppableWhenSaturated && pendingCount.get() >= 384) {
                return
            }
            if (channel.trySend(ev).isSuccess) {
                pendingCount.incrementAndGet()
                return
            }
            if (!isDroppableWhenSaturated) {
                // R2-P1-06: Never silently drop essential events (finals/ACKs/SessionEnded) at 512 capacity;
                // initiate deterministic disconnect + replay recovery!
                emitGuaranteedDisconnect("event_channel_overflow", ws)
            }
        }

        val base = (overrideWsUrl?.takeIf { it.isNotBlank() } ?: baseWsUrlProvider()).trim().trimEnd('/')
        val url = "$base/ws/sessions/$sessionId"
        val reqBuilder = Request.Builder().url(url)
        val token = authTokenProvider().trim()
        if (token.isNotEmpty()) {
            reqBuilder.addHeader("Authorization", "Bearer $token")
        }
        val cleanExpectedVid = expectedVaultId?.trim().orEmpty()
        if (cleanExpectedVid.isNotEmpty()) {
            reqBuilder.addHeader("X-Telecue-Vault-Id", cleanExpectedVid)
        }
        val request = reqBuilder.build()
        val startPayload = buildSessionStartJson(
            profile = sellerProfile,
            contextVersion = contextVersion,
            streamEpoch = streamEpoch,
            recentUtterances = recentUtterances,
            profileRevision = profileRevision,
            protocolVersion = protocolVersion,
            topicEpoch = topicEpoch,
            ambientAuto = ambientAuto,
            ownerVoiceprint = ownerVoiceprint,
            ownerVoiceprintModel = ownerVoiceprintModel,
        )

        socket = httpClient.newWebSocket(
            request,
            object : WebSocketListener() {
                override fun onOpen(webSocket: WebSocket, response: Response) {
                    if (activeGeneration != generation) {
                        webSocket.close(1000, "stale_generation")
                        return
                    }
                    socket = webSocket
                    isConnected = true
                    webSocket.send(startPayload)
                    deliverBounded(GatewayEvent.Connected, webSocket)
                }

                override fun onMessage(webSocket: WebSocket, text: String) {
                    if (activeGeneration != generation) return
                    parseGatewayMessage(text)?.let { deliverBounded(it, webSocket) }
                }

                override fun onClosing(webSocket: WebSocket, code: Int, reason: String) {
                    if (activeGeneration != generation) return
                    webSocket.close(code, reason)
                    emitGuaranteedDisconnect(reason.ifBlank { "closing_$code" })
                }

                override fun onClosed(webSocket: WebSocket, code: Int, reason: String) {
                    if (activeGeneration != generation) return
                    emitGuaranteedDisconnect(reason.ifBlank { "closed_$code" })
                }

                override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) {
                    if (activeGeneration != generation) return
                    emitGuaranteedDisconnect(t.javaClass.simpleName)
                }
            },
        )
        return GatewayConnectionHandle(
            sessionId = sessionId,
            generation = generation,
            events = kotlinx.coroutines.flow.flow {
                for (ev in channel) {
                    pendingCount.updateAndGet { cur -> maxOf(0, cur - 1) }
                    emit(ev)
                }
            },
        )
    }

    override suspend fun sendAudio(pcm16: ByteArray): Boolean {
        val ws = socket
        if (!isConnected || ws == null) return false
        return ws.send(pcm16.toByteString())
    }

    override suspend fun sendSequencedAudio(
        streamEpoch: Int,
        audioSeq: Long,
        pcm16: ByteArray,
    ): Boolean {
        val ws = socket
        if (!isConnected || ws == null) return false
        val framed = encodeV2AudioFrame(streamEpoch, audioSeq, pcm16)
        return ws.send(framed.toByteString())
    }

    override suspend fun sendDualTrackAudio(
        streamEpoch: Int,
        audioSeq: Long,
        pcm16: ByteArray,
        track: AudioTrackKind,
        captureWallMs: Long,
    ): Boolean = sendDualTrackAudio(
        streamEpoch = streamEpoch,
        audioSeq = audioSeq,
        pcm16 = pcm16,
        track = track,
        captureWallMs = captureWallMs,
        isBackfill = false,
    )

    override suspend fun sendDualTrackAudio(
        streamEpoch: Int,
        audioSeq: Long,
        pcm16: ByteArray,
        track: AudioTrackKind,
        captureWallMs: Long,
        isBackfill: Boolean,
    ): Boolean {
        val ws = socket
        if (!isConnected || ws == null) return false
        val framed = encodeV3AudioFrame(streamEpoch, audioSeq, pcm16, track, captureWallMs, isBackfill)
        return ws.send(framed.toByteString())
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

    override suspend fun triggerAutoCue(
        traceId: String,
        triggerUtteranceId: String?,
        contextVersion: Int,
        mode: String,
    ) {
        val payload = buildJsonObject {
            put("type", "auto_cue")
            put("trace_id", traceId)
            if (triggerUtteranceId != null) put("trigger_utterance_id", triggerUtteranceId)
            put("context_version", contextVersion)
            put("mode", mode)
        }.toString()
        socket?.send(payload)
    }

    override suspend fun updateContextVersion(contextVersion: Int) =
        updateContextVersion(contextVersion, resetTopic = true)

    override suspend fun updateContextVersion(contextVersion: Int, resetTopic: Boolean) {
        val payload = buildJsonObject {
            put("type", "context_update")
            put("context_version", contextVersion)
            put("reset_topic", resetTopic)
        }.toString()
        socket?.send(payload)
    }

    override suspend fun updateContextVersion(contextVersion: Int, resetTopic: Boolean, topicEpoch: Int) {
        val payload = buildJsonObject {
            put("type", "context_update")
            put("context_version", contextVersion)
            put("reset_topic", resetTopic)
            put("topic_epoch", topicEpoch.coerceAtLeast(1))
        }.toString()
        socket?.send(payload)
    }

    override suspend fun setAmbientAutoMode(enabled: Boolean) {
        val payload = buildJsonObject {
            put("type", "ambient_mode")
            put("enabled", enabled)
        }.toString()
        socket?.send(payload)
    }

    override suspend fun updateSellerProfile(profile: SellerProfile) {
        val payload = buildJsonObject {
            put("type", "profile_update")
            put("seller_profile", buildSellerProfileJsonObject(profile))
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

    private fun buildSellerProfileJsonObject(profile: SellerProfile): JsonObject =
        buildJsonObject {
            put("owner_name", profile.ownerName)
            put("product_summary", profile.productSummary)
            put("profile_revision", profile.profileRevision)
            put("capabilities", buildJsonArray { profile.capabilities.forEach { add(it) } })
            put("pricing_boundaries", buildJsonArray { profile.pricingBoundaries.forEach { add(it) } })
            put("delivery_boundaries", buildJsonArray { profile.deliveryBoundaries.forEach { add(it) } })
            put("known_topics", buildJsonArray { profile.knownTopics.forEach { add(it) } })
            put("blind_spots", buildJsonArray { profile.blindSpots.forEach { add(it) } })
            put(
                "commercial_facts",
                buildJsonArray {
                    profile.commercialFacts.forEach { fact ->
                        add(
                            buildJsonObject {
                                put("fact_id", fact.factId)
                                put("kind", fact.kind)
                                put("approved_value", fact.approvedValue)
                                put("conditions", fact.conditions)
                                fact.validUntilMs?.let { put("valid_until_ms", it) }
                                put("approved", fact.approved)
                            },
                        )
                    }
                },
            )
        }

    internal fun buildSessionStartJson(
        profile: SellerProfile,
        contextVersion: Int,
        streamEpoch: Int = 1,
        recentUtterances: List<UtteranceEntity> = emptyList(),
        profileRevision: Int = 1,
        protocolVersion: Int = 3,
        topicEpoch: Int = 1,
        ambientAuto: Boolean = true,
        ownerVoiceprint: List<Float>? = null,
        ownerVoiceprintModel: String = "",
    ): String {
        val cleanProto = protocolVersion.coerceIn(1, 3)
        val cleanTopicEpoch = topicEpoch.coerceAtLeast(1)
        return buildJsonObject {
            put("type", "session_start")
            put("protocol_version", cleanProto)
            put("stream_epoch", streamEpoch)
            put("context_version", contextVersion)
            if (cleanProto >= 3) {
                put("topic_epoch", cleanTopicEpoch)
                put("ambient_auto", ambientAuto)
                if (!ownerVoiceprint.isNullOrEmpty() && ownerVoiceprint.all { it.isFinite() }) {
                    put("owner_voiceprint", buildJsonArray { ownerVoiceprint.forEach { add(it) } })
                    if (ownerVoiceprintModel.isNotBlank()) {
                        put("owner_voiceprint_model", ownerVoiceprintModel.trim())
                    }
                }
            }
            put("profile_revision", maxOf(profileRevision, profile.profileRevision))
            put("seller_profile", buildSellerProfileJsonObject(profile))
            // B18: Never serialize playback/media utterances when speaking to a legacy v1/v2 Gateway!
            val eligibleUtterances = if (cleanProto >= 3) {
                recentUtterances
            } else {
                recentUtterances.filter {
                    it.track != "playback" && !it.speakerRole.equals("MEDIA", ignoreCase = true)
                }
            }
            if (eligibleUtterances.isNotEmpty()) {
                put(
                    "recent_utterances",
                    buildJsonArray {
                        eligibleUtterances.takeLast(8).forEach { u ->
                            add(
                                buildJsonObject {
                                    put("utterance_id", u.utteranceId)
                                    put("session_id", u.sessionId)
                                    put("text", u.text)
                                    val wireTrack = if (u.track == "playback") "playback" else "mic"
                                    val wireSpeaker = if (cleanProto >= 3 && wireTrack == "playback") {
                                        "media"
                                    } else {
                                        val lower = u.speakerRole.lowercase()
                                        if (lower in setOf("owner", "interlocutor", "uncertain")) lower else "uncertain"
                                    }
                                    put("speaker", wireSpeaker)
                                    if (cleanProto >= 3) {
                                        put("track", wireTrack)
                                        put("capture_wall_ms", u.captureWallMs.coerceAtLeast(0L))
                                        put("topic_epoch", u.topicEpoch.coerceAtLeast(1))
                                    }
                                    put("start_ms", u.startMs)
                                    put("end_ms", u.endMs)
                                    put("is_final", u.isFinal)
                                },
                            )
                        }
                    },
                )
            }
        }.toString()
    }

    internal fun parseGatewayMessage(raw: String): GatewayEvent? {
        val obj = runCatching { json.parseToJsonElement(raw).jsonObject }.getOrNull() ?: return null
        return when (obj["type"]?.jsonPrimitive?.content) {
            "session_ack" -> GatewayEvent.SessionAck(
                sessionId = obj["session_id"]?.jsonPrimitive?.content.orEmpty(),
                contextVersion = obj["context_version"]?.jsonPrimitive?.intOrNull ?: 0,
                protocolVersion = obj["protocol_version"]?.jsonPrimitive?.intOrNull ?: 1,
                streamEpoch = obj["stream_epoch"]?.jsonPrimitive?.intOrNull ?: 0,
                vaultId = obj["vault_id"]?.jsonPrimitive?.content.orEmpty(),
                capabilities = obj["capabilities"]?.jsonArray
                    ?.mapNotNull { runCatching { it.jsonPrimitive.content }.getOrNull()?.takeIf { s -> s.isNotBlank() } }
                    ?.toSet()
                    ?: emptySet(),
            )
            "session_ended" -> GatewayEvent.SessionEnded(
                sessionId = obj["session_id"]?.jsonPrimitive?.content.orEmpty(),
                lastAckedSeq = obj["last_acked_seq"]?.jsonPrimitive?.longOrNull ?: 0L,
                audioGapCount = obj["audio_gap_count"]?.jsonPrimitive?.intOrNull ?: 0,
            )
            "audio_ack" -> GatewayEvent.AudioAck(
                streamEpoch = obj["stream_epoch"]?.jsonPrimitive?.intOrNull ?: 0,
                ackedSeq = obj["acked_seq"]?.jsonPrimitive?.longOrNull ?: 0L,
            )
            "audio_gap" -> GatewayEvent.AudioGap(
                streamEpoch = obj["stream_epoch"]?.jsonPrimitive?.intOrNull ?: 0,
                fromSeq = obj["from_seq"]?.jsonPrimitive?.longOrNull ?: 0L,
                toSeq = obj["to_seq"]?.jsonPrimitive?.longOrNull ?: 0L,
                reason = obj["reason"]?.jsonPrimitive?.content.orEmpty(),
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
                    track = u["track"]?.jsonPrimitive?.content ?: "mic",
                    speaker = u["speaker"]?.jsonPrimitive?.content ?: "uncertain",
                    speakerConfidence = u["speaker_confidence"]?.jsonPrimitive?.floatOrNull ?: 0f,
                    captureStartWallMs = u["capture_start_wall_ms"]?.jsonPrimitive?.longOrNull ?: 0L,
                    captureWallMs = u["capture_wall_ms"]?.jsonPrimitive?.longOrNull ?: 0L,
                    topicEpoch = u["topic_epoch"]?.jsonPrimitive?.intOrNull ?: 0,
                    isBackfill = u["is_backfill"]?.jsonPrimitive?.booleanOrNull ?: false,
                )
            }
            "insight_loading" -> GatewayEvent.InsightLoading(
                traceId = obj["trace_id"]?.jsonPrimitive?.content.orEmpty(),
                turnId = obj["turn_id"]?.jsonPrimitive?.content.orEmpty(),
                contextVersion = obj["context_version"]?.jsonPrimitive?.intOrNull ?: 0,
                message = obj["message"]?.jsonPrimitive?.content ?: "第二大脑思考中…",
            )
            "insight_card" -> {
                val c = obj["card"]?.jsonObject ?: return null
                val pts = c["key_points"]?.jsonArray?.mapNotNull { it.jsonPrimitive.content } ?: emptyList()
                GatewayEvent.InsightCardReceived(
                    SecondBrainInsightCard(
                        cardId = c["card_id"]?.jsonPrimitive?.content.orEmpty(),
                        traceId = c["trace_id"]?.jsonPrimitive?.content.orEmpty(),
                        sessionId = c["session_id"]?.jsonPrimitive?.content.orEmpty(),
                        triggerTurnId = c["trigger_turn_id"]?.jsonPrimitive?.content.orEmpty(),
                        kind = c["kind"]?.jsonPrimitive?.content ?: "voice_answer",
                        headline = c["headline"]?.jsonPrimitive?.content.orEmpty(),
                        summary = c["summary"]?.jsonPrimitive?.content.orEmpty(),
                        keyPoints = pts,
                        suggestedAction = c["suggested_action"]?.jsonPrimitive?.content.orEmpty(),
                        contextVersion = c["context_version"]?.jsonPrimitive?.intOrNull ?: 1,
                        createdAtMs = c["created_at_ms"]?.jsonPrimitive?.longOrNull ?: 0L,
                        channel = c["channel"]?.jsonPrimitive?.content ?: "slow",
                        vaultId = c["vault_id"]?.jsonPrimitive?.content.orEmpty(),
                        cursorSeq = c["cursor_seq"]?.jsonPrimitive?.longOrNull ?: 0L,
                    ),
                )
            }
            "memory_saved" -> {
                val m = obj["memory"]?.jsonObject ?: return null
                val memoryId = m["memory_id"]?.jsonPrimitive?.content.orEmpty()
                if (memoryId.isBlank()) return null
                GatewayEvent.MemorySavedReceived(parseSyncedMemoryJsonObject(m))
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
            profileRevision = cueObj["profile_revision"]?.jsonPrimitive?.intOrNull ?: 1,
        )
        return GatewayEvent.CueFinal(cue)
    }
}

internal fun parseSyncedMemoryJsonObject(m: JsonObject): SyncedSecondBrainMemory =
    SyncedSecondBrainMemory(
        memoryId = m["memory_id"]?.jsonPrimitive?.content.orEmpty(),
        vaultId = m["vault_id"]?.jsonPrimitive?.content.orEmpty(),
        cursorSeq = m["cursor_seq"]?.jsonPrimitive?.longOrNull ?: 0L,
        sessionId = m["session_id"]?.jsonPrimitive?.content.orEmpty(),
        triggerSessionId = m["trigger_session_id"]?.jsonPrimitive?.content.orEmpty(),
        contributingSessionIds = m["contributing_session_ids"]?.jsonArray?.mapNotNull { it.jsonPrimitive.content }
            ?: emptyList(),
        category = m["category"]?.jsonPrimitive?.content ?: "knowledge_insight",
        title = m["title"]?.jsonPrimitive?.content.orEmpty(),
        summary = m["summary"]?.jsonPrimitive?.content.orEmpty(),
        tags = m["tags"]?.jsonArray?.mapNotNull { it.jsonPrimitive.content } ?: emptyList(),
        sourceTrack = m["source_track"]?.jsonPrimitive?.content ?: "mic",
        sourceUtteranceIds = m["source_utterance_ids"]?.jsonArray?.mapNotNull { it.jsonPrimitive.content }
            ?: emptyList(),
        sourceQuote = m["source_quote"]?.jsonPrimitive?.content.orEmpty(),
        trustLevel = m["trust_level"]?.jsonPrimitive?.content ?: "session_memory",
        status = m["status"]?.jsonPrimitive?.content ?: "active",
        createdAtMs = m["created_at_ms"]?.jsonPrimitive?.longOrNull ?: 0L,
        updatedAtMs = m["updated_at_ms"]?.jsonPrimitive?.longOrNull ?: 0L,
    )
