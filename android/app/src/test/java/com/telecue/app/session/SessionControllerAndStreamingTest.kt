package com.telecue.app.session

import androidx.room.Room
import androidx.test.core.app.ApplicationProvider
import com.telecue.app.audio.AudioCaptureConfig
import com.telecue.app.audio.AudioFrame
import com.telecue.app.audio.AudioStreamSource
import com.telecue.app.audio.RmsEnergySpeechDetector
import com.telecue.app.audio.VadConfig
import com.telecue.app.audio.VadSegmenter
import com.telecue.app.cue.CueSlotState
import com.telecue.app.cue.LiveCue
import com.telecue.app.data.SellerProfileRepository
import com.telecue.app.data.db.TelecueDatabase
import com.telecue.app.domain.CueCategory
import com.telecue.app.domain.CueSource
import com.telecue.app.domain.SellerProfile
import com.telecue.app.network.BoundedPcmRingBuffer
import com.telecue.app.network.ExponentialBackoffPolicy
import com.telecue.app.network.GatewayClient
import com.telecue.app.network.GatewayConnectionHandle
import com.telecue.app.network.GatewayEvent
import com.telecue.app.network.OkHttpGatewayClient
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.asSharedFlow
import kotlinx.coroutines.flow.receiveAsFlow
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner

private class FakeAudioStreamSource : AudioStreamSource {
    override val sourceName: String = "fake_mic"
    val frames = MutableSharedFlow<AudioFrame>(extraBufferCapacity = 32)
    override fun capture(config: AudioCaptureConfig): Flow<AudioFrame> = frames.asSharedFlow()
    override fun stop() = Unit
}

private class FakeGatewayClient : GatewayClient {
    private var activeChannel: Channel<GatewayEvent> = Channel(Channel.UNLIMITED)
    private var generation = 0L
    private var currentSessionId = ""

    var online = true
    var connectCount = 0
    val sentAudioChunks = mutableListOf<ByteArray>()
    val updatedContextVersions = mutableListOf<Int>()
    val manualTriggers = mutableListOf<String>()

    override suspend fun connect(
        sessionId: String,
        sellerProfile: SellerProfile,
        contextVersion: Int,
    ): GatewayConnectionHandle {
        connectCount += 1
        generation += 1
        currentSessionId = sessionId
        activeChannel.close()
        activeChannel = Channel(Channel.UNLIMITED)
        if (online) {
            activeChannel.trySend(GatewayEvent.Connected)
            activeChannel.trySend(GatewayEvent.SessionAck(sessionId, contextVersion))
        } else {
            activeChannel.trySend(GatewayEvent.Disconnected("offline"))
        }
        return GatewayConnectionHandle(sessionId, generation, activeChannel.receiveAsFlow())
    }

    override suspend fun sendAudio(pcm16: ByteArray): Boolean {
        if (!online) return false
        sentAudioChunks.add(pcm16)
        return true
    }

    override suspend fun triggerManualCue(traceId: String, triggerUtteranceId: String?, contextVersion: Int) {
        manualTriggers.add(traceId)
    }

    override suspend fun updateContextVersion(contextVersion: Int) {
        updatedContextVersions.add(contextVersion)
    }

    override suspend fun endSession() {
        activeChannel.trySend(GatewayEvent.SessionEnded(currentSessionId))
    }

    override fun disconnect() {
        activeChannel.close()
    }

    suspend fun emitEvent(event: GatewayEvent) {
        activeChannel.trySend(event)
    }
}

@OptIn(ExperimentalCoroutinesApi::class)
@RunWith(RobolectricTestRunner::class)
class SessionControllerAndStreamingTest {
    private lateinit var db: TelecueDatabase

    @Before
    fun setUp() {
        db = Room.inMemoryDatabaseBuilder(
            ApplicationProvider.getApplicationContext(),
            TelecueDatabase::class.java,
        )
            .allowMainThreadQueries()
            .setQueryExecutor(Runnable::run)
            .setTransactionExecutor(Runnable::run)
            .build()
    }

    @After
    fun tearDown() {
        db.close()
    }

    private fun pcmFrame(value: Short, tsMs: Long, samples: Int = 256): AudioFrame {
        val bytes = ByteArray(samples * 2)
        for (i in 0 until samples) {
            bytes[i * 2] = (value.toInt() and 0xFF).toByte()
            bytes[i * 2 + 1] = ((value.toInt() shr 8) and 0xFF).toByte()
        }
        return AudioFrame(bytes, tsMs)
    }

    @Test
    fun endToEndStreamingPersistsTelemetryCancelsStaleAndReconnectsWithBoundedBuffer() = runTest {
        val audio = FakeAudioStreamSource()
        val gateway = FakeGatewayClient()
        var now = 10_000L
        val buffer = BoundedPcmRingBuffer(maxBytes = 2048)

        val controller = SessionController(
            audioSource = audio,
            gatewayClient = gateway,
            sessionDao = db.sessionDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            sellerProfileRepository = SellerProfileRepository(db.sellerProfileDao()),
            vadSegmenter = VadSegmenter(
                detector = RmsEnergySpeechDetector(normalizationFloor = 1000f),
                config = VadConfig(speechThreshold = 0.5f, preSpeechFrames = 1, postSpeechFrames = 1, frameDurationMs = 32L),
            ),
            pcmBuffer = buffer,
            backoffPolicy = ExponentialBackoffPolicy(initialDelayMs = 100L, maxDelayMs = 500L),
            clockMs = { now },
            tickIntervalMs = 0L,
        )

        controller.startSession(this, sessionId = "sess_live_1")
        advanceUntilIdle()
        assertTrue(controller.uiState.value.connected)

        // Emit speech -> incremental VAD streaming -> sent immediately over WebSocket (U1)
        audio.frames.emit(pcmFrame(4000, tsMs = 10_000L))
        advanceUntilIdle()
        assertEquals(1, gateway.sentAudioChunks.size)
        audio.frames.emit(pcmFrame(10, tsMs = 10_032L))
        advanceUntilIdle()
        assertEquals(1024, gateway.sentAudioChunks.sumOf { it.size })

        // Gateway emits ASR final + telemetry + manual rescue cue
        gateway.emitEvent(GatewayEvent.TelemetryReceived("utt_1", "asr_final", tsMs = 10_150L, elapsedMs = 110.0))
        gateway.emitEvent(
            GatewayEvent.UtteranceReceived(
                utteranceId = "utt_1",
                text = "客户问私有化报价",
                startMs = 0L,
                endMs = 64L,
                isFinal = true,
            ),
        )
        advanceUntilIdle()

        now = 10_200L
        controller.triggerManualRescue(traceId = "tr_1")
        gateway.emitEvent(GatewayEvent.TelemetryReceived("tr_1", "llm_first_token", tsMs = 10_420L, elapsedMs = 220.0))
        now = 10_500L
        gateway.emitEvent(
            GatewayEvent.CueFinal(
                LiveCue(
                    cueId = "cue_live_1",
                    traceId = "tr_1",
                    triggerUtteranceId = "utt_1",
                    topicKey = "on_prem_price",
                    category = CueCategory.BLIND_SPOT_RESCUE,
                    priority = 90,
                    contextVersion = 1,
                    expiresAtMs = 25_000L,
                    line1 = "仅确认标准版报价，不口头承诺私有化折扣",
                    source = CueSource.MANUAL,
                ),
            ),
        )
        advanceUntilIdle()
        now = 10_540L
        controller.markCueRendered("cue_live_1")
        advanceUntilIdle()
        // Returning to the Live tab later MUST NOT overwrite the original first-presentation timestamp!
        now = 12_999L
        controller.markCueRendered("cue_live_1")
        advanceUntilIdle()

        assertTrue(controller.uiState.value.cueSlot is CueSlotState.Showing)
        val persistedCue = db.cueDao().listForSession("sess_live_1").single()
        assertEquals(10_150L, persistedCue.asrFinalMs)
        assertEquals(10_420L, persistedCue.llmFirstTokenMs)
        assertEquals(10_540L, persistedCue.uiRenderedMs)

        // Topic shift increments context_version, clears stale Cue locally, and notifies Gateway
        controller.advanceTopicContext()
        advanceUntilIdle()
        assertEquals(CueSlotState.Idle, controller.uiState.value.cueSlot)
        assertEquals(listOf(2), gateway.updatedContextVersions)

        // Simulate weak network drop: frames buffer boundedly in memory, then flush on reconnect
        gateway.online = false
        gateway.emitEvent(GatewayEvent.Disconnected("network_drop"))
        runCurrent()

        // Emit 3 speech segments (each 1024 bytes > 2048 maxBytes -> oldest evicted, bounded!)
        for (i in 0 until 3) {
            audio.frames.emit(pcmFrame(4000, tsMs = 11_000L + i * 100L))
            audio.frames.emit(pcmFrame(10, tsMs = 11_032L + i * 100L))
        }
        runCurrent()
        assertTrue(buffer.bufferedBytes <= 2048)
        assertTrue(buffer.droppedChunks >= 1)

        // First backoff attempt fails while offline, then network recovers on second attempt
        advanceTimeBy(120L)
        runCurrent()
        assertTrue(!controller.uiState.value.connected)

        gateway.online = true
        advanceTimeBy(250L)
        runCurrent()
        assertTrue(controller.uiState.value.connected)
        assertEquals(0, buffer.bufferedBytes)
        assertTrue(gateway.sentAudioChunks.size >= 3)

        controller.endSession()
        advanceUntilIdle()
    }

    @Test
    fun okHttpGatewayParserHandlesAllGatewayWireFrames() {
        val client = OkHttpGatewayClient("ws://127.0.0.1:8000")
        val cueJson = """
            {"type":"cue_final","cue":{
              "trace_id":"tr_9","cue_id":"cue_9","trigger_utterance_id":"utt_9",
              "topic_key":"sla","category":"requirement_probe","priority":88,
              "context_version":3,"expires_at_ms":99999,"lines":["先问上线节点","再确认验收指标"],
              "source":"manual"
            }}
        """.trimIndent()
        val parsed = client.parseGatewayMessage(cueJson) as? GatewayEvent.CueFinal
        assertNotNull(parsed)
        assertEquals("cue_9", parsed!!.cue.cueId)
        assertEquals("先问上线节点", parsed.cue.line1)
        assertEquals("再确认验收指标", parsed.cue.line2)
        assertEquals(CueCategory.REQUIREMENT_PROBE, parsed.cue.category)
    }
}
