package com.telecue.app

import androidx.room.Room
import androidx.test.core.app.ApplicationProvider
import com.telecue.app.audio.AudioCaptureConfig
import com.telecue.app.audio.AudioFrame
import com.telecue.app.audio.AudioStreamSource
import com.telecue.app.audio.AudioTrackKind
import com.telecue.app.audio.RmsEnergySpeechDetector
import com.telecue.app.audio.VadConfig
import com.telecue.app.audio.VadSegmenter
import com.telecue.app.cue.CueSlotState
import com.telecue.app.cue.LiveCue
import com.telecue.app.data.SellerProfileRepository
import com.telecue.app.data.db.TelecueDatabase
import com.telecue.app.data.db.UtteranceEntity
import com.telecue.app.domain.CueCategory
import com.telecue.app.domain.CueSource
import com.telecue.app.domain.SellerProfile
import com.telecue.app.network.GatewayClient
import com.telecue.app.network.GatewayConnectionHandle
import com.telecue.app.network.GatewayEvent
import com.telecue.app.network.SecondBrainInsightCard
import com.telecue.app.network.encodeV3AudioFrame
import com.telecue.app.session.SessionController
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.receiveAsFlow
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.runTest
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import java.nio.ByteBuffer
import java.nio.ByteOrder

@OptIn(ExperimentalCoroutinesApi::class)
@RunWith(RobolectricTestRunner::class)
class V2Slice1DualTrackAndInsightTest {

    private lateinit var db: TelecueDatabase

    private class DualFakeAudio : AudioStreamSource {
        override val sourceName: String = "dual_fake"
        val frames = MutableSharedFlow<AudioFrame>(extraBufferCapacity = 32)
        override fun capture(config: AudioCaptureConfig): Flow<AudioFrame> = frames
        override fun stop() {}
    }

    private data class SentDualFrame(
        val epoch: Int,
        val seq: Long,
        val track: AudioTrackKind,
        val wallMs: Long,
    )

    private class V3FakeGateway : GatewayClient {
        private var gen = 0L
        var channel: Channel<GatewayEvent>? = null
        val dualSent = mutableListOf<SentDualFrame>()
        val resetFlags = mutableListOf<Boolean>()

        override suspend fun connect(
            sessionId: String,
            sellerProfile: SellerProfile,
            contextVersion: Int,
        ): GatewayConnectionHandle = connectV2(sessionId, sellerProfile, contextVersion, 1, emptyList())

        override suspend fun connectV2(
            sessionId: String,
            sellerProfile: SellerProfile,
            contextVersion: Int,
            streamEpoch: Int,
            recentUtterances: List<UtteranceEntity>,
            profileRevision: Int,
        ): GatewayConnectionHandle {
            gen += 1
            val c = Channel<GatewayEvent>(Channel.UNLIMITED)
            channel = c
            c.trySend(GatewayEvent.Connected)
            c.trySend(GatewayEvent.SessionAck(sessionId, contextVersion, protocolVersion = 3, streamEpoch = streamEpoch))
            return GatewayConnectionHandle(sessionId, gen, c.receiveAsFlow())
        }

        override suspend fun sendAudio(pcm16: ByteArray): Boolean = true

        override suspend fun sendDualTrackAudio(
            streamEpoch: Int,
            audioSeq: Long,
            pcm16: ByteArray,
            track: AudioTrackKind,
            captureWallMs: Long,
        ): Boolean {
            dualSent.add(SentDualFrame(streamEpoch, audioSeq, track, captureWallMs))
            channel?.trySend(GatewayEvent.AudioAck(streamEpoch, audioSeq))
            return true
        }

        override suspend fun triggerManualCue(traceId: String, triggerUtteranceId: String?, contextVersion: Int) {}

        override suspend fun updateContextVersion(contextVersion: Int) {
            resetFlags.add(true)
        }

        override suspend fun updateContextVersion(contextVersion: Int, resetTopic: Boolean) {
            resetFlags.add(resetTopic)
        }

        override suspend fun endSession() {
            val last = dualSent.lastOrNull()?.seq ?: 0L
            channel?.trySend(GatewayEvent.SessionEnded("", lastAckedSeq = last, audioGapCount = 0))
        }

        override fun disconnect() {
            channel?.close()
        }
    }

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

    @Test
    fun `encodeV3AudioFrame writes 29-byte TCQ3 header with track byte and wall timestamp`() {
        val pcm = ByteArray(64) { 0x11 }
        val encoded = encodeV3AudioFrame(
            streamEpoch = 3,
            audioSeq = 99L,
            pcm16 = pcm,
            track = AudioTrackKind.PLAYBACK,
            captureWallMs = 1797128000555L,
        )
        assertEquals(29 + 64, encoded.size)
        val buf = ByteBuffer.wrap(encoded).order(ByteOrder.BIG_ENDIAN)
        val magic = ByteArray(4).also { buf.get(it) }.decodeToString()
        assertEquals("TCQ3", magic)
        assertEquals(3, buf.int)
        assertEquals(99L, buf.long)
        assertEquals(32, buf.int)
        assertEquals(AudioTrackKind.PLAYBACK.wireId, buf.get())
        assertEquals(1797128000555L, buf.long)
    }

    @Test
    fun `v3 session keeps mic and playback tracks independent, renders auto streaming delta, and fires heads-up alert`() = runTest {
        val audio = DualFakeAudio()
        val gateway = V3FakeGateway()
        val alerts = mutableListOf<Pair<String, String>>()
        val fastVadCfg = VadConfig(speechThreshold = 0.5f, preSpeechFrames = 0, postSpeechFrames = 1, streamEmitChunkFrames = 1)

        val controller = SessionController(
            audioSource = audio,
            gatewayClient = gateway,
            sessionDao = db.sessionDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            sellerProfileRepository = SellerProfileRepository(db.sellerProfileDao()),
            vadSegmenter = VadSegmenter(RmsEnergySpeechDetector(1000f), fastVadCfg),
            playbackVadSegmenter = VadSegmenter(RmsEnergySpeechDetector(1000f), fastVadCfg),
            tickIntervalMs = 0L,
            onProactiveAlert = { title, body -> alerts.add(title to body) },
        )

        controller.startSession(this, "sess_v2_dual")
        advanceUntilIdle()

        val loud = ByteArray(1024) { if (it % 2 == 1) 0x40 else 0x00 }
        audio.frames.emit(AudioFrame(loud, timestampMs = 2000L, track = AudioTrackKind.PLAYBACK))
        audio.frames.emit(AudioFrame(loud, timestampMs = 3000L, track = AudioTrackKind.MIC))
        advanceUntilIdle()

        assertEquals(2, gateway.dualSent.size)
        assertEquals(AudioTrackKind.PLAYBACK, gateway.dualSent[0].track)
        assertEquals(AudioTrackKind.MIC, gateway.dualSent[1].track)

        // Utterance tagging in live transcript
        gateway.channel?.trySend(
            GatewayEvent.UtteranceReceived(
                utteranceId = "utt_pb_1",
                text = "生死有命富贵在天",
                startMs = 0L,
                endMs = 2000L,
                isFinal = true,
                track = "playback",
                speaker = "media",
            ),
        )
        advanceUntilIdle()
        assertEquals(listOf("[耳机] 生死有命富贵在天"), controller.uiState.value.liveTranscriptLines)

        // Auto-live CueDelta transitions Idle -> Loading with streaming preview!
        gateway.channel?.trySend(GatewayEvent.CueDelta("tr_auto_1", "cue_a1", 1, "日区客户要7折"))
        advanceUntilIdle()
        val slotLoading = controller.uiState.value.cueSlot
        assertTrue(slotLoading is CueSlotState.Loading)
        assertEquals("日区客户要7折", (slotLoading as CueSlotState.Loading).streamingPreview)

        gateway.channel?.trySend(
            GatewayEvent.CueFinal(
                LiveCue(
                    cueId = "cue_a1",
                    traceId = "tr_auto_1",
                    triggerUtteranceId = "utt_mic_1",
                    topicKey = "jp_discount",
                    category = CueCategory.BLIND_SPOT_RESCUE,
                    priority = 82,
                    contextVersion = 1,
                    expiresAtMs = System.currentTimeMillis() + 15_000L,
                    line1 = "日区客户要7折",
                    line2 = "先锚定痛点换年度规模",
                    source = CueSource.AUTO_LIVE,
                ),
            ),
        )
        advanceUntilIdle()
        assertEquals(1, alerts.size)

        // Second Brain InsightLoading -> InsightCardReceived + proactive alert
        gateway.channel?.trySend(GatewayEvent.InsightLoading("tr_sb_1", "turn_1", 1, "思考中…"))
        advanceUntilIdle()
        assertEquals("思考中…", controller.uiState.value.insightLoadingMessage)

        gateway.channel?.trySend(
            GatewayEvent.InsightCardReceived(
                SecondBrainInsightCard(
                    cardId = "card_1",
                    traceId = "tr_sb_1",
                    sessionId = "sess_v2_dual",
                    triggerTurnId = "turn_1",
                    kind = "voice_answer",
                    headline = "果决破局胜过等命数",
                    summary = "故事表面讲命数，核心在果决出手。",
                    keyPoints = listOf("别拿命数当借口"),
                    suggestedAction = "先小步验证核心假设",
                    contextVersion = 1,
                    createdAtMs = 5000L,
                ),
            ),
        )
        advanceUntilIdle()
        assertNull(controller.uiState.value.insightLoadingMessage)
        assertEquals(1, controller.uiState.value.insightCards.size)
        assertEquals(2, alerts.size)
        assertTrue(alerts.last().first.contains("果决破局"))

        // Topic advance sends resetTopic=true, whereas profile update sends resetTopic=false
        controller.advanceTopicContext()
        controller.onSellerProfileUpdated(SellerProfile(ownerName = "Owner", profileRevision = 2))
        advanceUntilIdle()
        assertEquals(listOf(true, false), gateway.resetFlags)

        controller.endSession()
        advanceUntilIdle()
    }
}
