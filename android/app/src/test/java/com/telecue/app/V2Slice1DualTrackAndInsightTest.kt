package com.telecue.app

import androidx.room.Room
import androidx.sqlite.db.SupportSQLiteOpenHelper
import androidx.sqlite.db.framework.FrameworkSQLiteOpenHelperFactory
import androidx.test.core.app.ApplicationProvider
import com.telecue.app.audio.AudioCaptureConfig
import com.telecue.app.audio.AudioFrame
import com.telecue.app.audio.AudioStreamSource
import com.telecue.app.audio.AudioTrackKind
import com.telecue.app.audio.RmsEnergySpeechDetector
import com.telecue.app.audio.SpeechSegment
import com.telecue.app.audio.VadConfig
import com.telecue.app.audio.VadSegmenter
import com.telecue.app.cue.CueSlotState
import com.telecue.app.cue.LiveCue
import com.telecue.app.data.SellerProfileRepository
import com.telecue.app.data.db.SessionEntity
import com.telecue.app.data.db.TelecueDatabase
import com.telecue.app.data.db.UtteranceDao
import com.telecue.app.data.db.UtteranceEntity
import com.telecue.app.domain.CueCategory
import com.telecue.app.domain.CueSource
import com.telecue.app.domain.SellerProfile
import com.telecue.app.network.ExponentialBackoffPolicy
import com.telecue.app.network.GatewayClient
import com.telecue.app.network.GatewayConnectionHandle
import com.telecue.app.network.GatewayEvent
import com.telecue.app.network.OkHttpGatewayClient
import com.telecue.app.network.SecondBrainInsightCard
import com.telecue.app.network.encodeV3AudioFrame
import com.telecue.app.review.DailyMemoryRepository
import com.telecue.app.session.SessionController
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.receiveAsFlow
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.int
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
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
        val v2SentSeqs = mutableListOf<Long>()
        val resetFlags = mutableListOf<Boolean>()
        val connectCalls = mutableListOf<Triple<Int, Int, List<UtteranceEntity>>>()
        val ambientModesSent = mutableListOf<Boolean>()
        val wireTrace = mutableListOf<String>()
        var rejectV3Handshake: Boolean = false
        var manualHandshakeAck: Boolean = false
        var autoAckAudio: Boolean = true

        override suspend fun connect(
            sessionId: String,
            sellerProfile: SellerProfile,
            contextVersion: Int,
        ): GatewayConnectionHandle = connectV3(sessionId, sellerProfile, contextVersion)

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
        ): GatewayConnectionHandle {
            gen += 1
            connectCalls.add(Triple(protocolVersion, topicEpoch, recentUtterances))
            wireTrace.add("connect(proto=$protocolVersion,topic=$topicEpoch,ctx=$contextVersion,ambient=$ambientAuto)")
            val c = Channel<GatewayEvent>(Channel.UNLIMITED)
            channel = c
            c.trySend(GatewayEvent.Connected)
            if (!manualHandshakeAck) {
                if (rejectV3Handshake && protocolVersion >= 3) {
                    c.trySend(GatewayEvent.GatewayError("invalid_session_start", "protocol_version<=2 required"))
                } else {
                    c.trySend(
                        GatewayEvent.SessionAck(
                            sessionId = sessionId,
                            contextVersion = contextVersion,
                            protocolVersion = protocolVersion,
                            streamEpoch = streamEpoch,
                        ),
                    )
                }
            }
            return GatewayConnectionHandle(sessionId, gen, c.receiveAsFlow())
        }

        override suspend fun sendAudio(pcm16: ByteArray): Boolean = true

        override suspend fun sendSequencedAudio(streamEpoch: Int, audioSeq: Long, pcm16: ByteArray): Boolean {
            v2SentSeqs.add(audioSeq)
            wireTrace.add("audio_v2(seq=$audioSeq)")
            if (autoAckAudio) {
                channel?.trySend(GatewayEvent.AudioAck(streamEpoch, audioSeq))
            }
            return true
        }

        override suspend fun sendDualTrackAudio(
            streamEpoch: Int,
            audioSeq: Long,
            pcm16: ByteArray,
            track: AudioTrackKind,
            captureWallMs: Long,
        ): Boolean {
            dualSent.add(SentDualFrame(streamEpoch, audioSeq, track, captureWallMs))
            wireTrace.add("audio_v3(seq=$audioSeq,track=${track.name})")
            if (autoAckAudio) {
                channel?.trySend(GatewayEvent.AudioAck(streamEpoch, audioSeq))
            }
            return true
        }

        override suspend fun setAmbientAutoMode(enabled: Boolean) {
            ambientModesSent.add(enabled)
            wireTrace.add("ambient_mode($enabled)")
        }

        override suspend fun triggerManualCue(traceId: String, triggerUtteranceId: String?, contextVersion: Int) {}

        override suspend fun updateContextVersion(contextVersion: Int) {
            resetFlags.add(true)
            wireTrace.add("ctx_update(ctx=$contextVersion,reset=true)")
        }

        override suspend fun updateContextVersion(contextVersion: Int, resetTopic: Boolean) {
            resetFlags.add(resetTopic)
            wireTrace.add("ctx_update(ctx=$contextVersion,reset=$resetTopic)")
        }

        override suspend fun updateContextVersion(contextVersion: Int, resetTopic: Boolean, topicEpoch: Int) {
            resetFlags.add(resetTopic)
            wireTrace.add("ctx_update(ctx=$contextVersion,reset=$resetTopic,topic=$topicEpoch)")
        }

        override suspend fun endSession() {
            val last = maxOf(dualSent.lastOrNull()?.seq ?: 0L, v2SentSeqs.lastOrNull() ?: 0L)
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

    @Test
    fun `B05 and P1 - reconnect restores only active topicEpoch with playback provenance and independent stream offsets`() = runTest {
        val audio = DualFakeAudio()
        val gateway = V3FakeGateway()
        val capturedSegments = mutableListOf<SpeechSegment>()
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
            backoffPolicy = ExponentialBackoffPolicy(initialDelayMs = 20L, maxDelayMs = 50L),
            tickIntervalMs = 0L,
            onSpeechSegmentCaptured = { _, seg -> capturedSegments.add(seg) },
        )

        controller.startSession(this, "sess_b05")
        advanceUntilIdle()

        // P1: PLAYBACK chunk transmitted first must NOT shift MIC streamStartMs!
        val loud = ByteArray(1024) { if (it % 2 == 1) 0x40 else 0x00 }
        audio.frames.emit(AudioFrame(loud, timestampMs = 1000L, track = AudioTrackKind.PLAYBACK))
        audio.frames.emit(AudioFrame(loud, timestampMs = 2000L, track = AudioTrackKind.MIC))
        advanceUntilIdle()

        val pbSeg = capturedSegments.first { it.track == AudioTrackKind.PLAYBACK }
        val micSeg = capturedSegments.first { it.track == AudioTrackKind.MIC }
        assertEquals(0L, pbSeg.streamStartMs)
        assertEquals(0L, micSeg.streamStartMs)

        // Emit topic 1 playback utterance, then advanceTopicContext (-> topicEpoch 2)
        gateway.channel?.trySend(
            GatewayEvent.UtteranceReceived(
                utteranceId = "u_ep1_old",
                text = "第一话题旧视频",
                startMs = 0L,
                endMs = 32L,
                isFinal = true,
                track = "playback",
                speaker = "media",
            ),
        )
        advanceUntilIdle()
        controller.advanceTopicContext()
        // Profile update MUST NOT advance topicEpoch!
        controller.onSellerProfileUpdated(SellerProfile(ownerName = "Owner", profileRevision = 2))
        advanceUntilIdle()

        gateway.channel?.trySend(
            GatewayEvent.UtteranceReceived(
                utteranceId = "u_ep2_pb",
                text = "第二话题耳机播客内容",
                startMs = 0L,
                endMs = 32L,
                isFinal = true,
                track = "playback",
                speaker = "media",
            ),
        )
        advanceUntilIdle()

        // Force disconnect & reconnect
        gateway.channel?.trySend(GatewayEvent.Disconnected("network_blip"))
        advanceTimeBy(40L)
        advanceUntilIdle()

        assertEquals(2, gateway.connectCalls.size)
        val (reconProto, reconTopicEpoch, restoredUtts) = gateway.connectCalls.last()
        assertEquals(3, reconProto)
        assertEquals(2, reconTopicEpoch)
        assertEquals(1, restoredUtts.size)
        assertEquals("u_ep2_pb", restoredUtts.single().utteranceId)
        assertEquals("playback", restoredUtts.single().track)
        assertEquals("MEDIA", restoredUtts.single().speakerRole)

        // Verify OkHttpGatewayClient wire JSON serializes topic_epoch + track + speaker=media
        val client = OkHttpGatewayClient("ws://127.0.0.1:8000")
        val jsonStr = client.buildSessionStartJson(
            profile = SellerProfile(),
            contextVersion = 3,
            streamEpoch = 2,
            recentUtterances = restoredUtts,
            profileRevision = 2,
            protocolVersion = 3,
            topicEpoch = reconTopicEpoch,
        )
        val parsed = Json.parseToJsonElement(jsonStr).jsonObject
        assertEquals(3, parsed["protocol_version"]?.jsonPrimitive?.int)
        assertEquals(2, parsed["topic_epoch"]?.jsonPrimitive?.int)
        val uJson = parsed["recent_utterances"]!!.jsonArray.single().jsonObject
        assertEquals("playback", uJson["track"]?.jsonPrimitive?.content)
        assertEquals("media", uJson["speaker"]?.jsonPrimitive?.content)
        assertEquals(2, uJson["topic_epoch"]?.jsonPrimitive?.int)

        controller.endSession()
        advanceUntilIdle()
    }

    @Test
    fun `B07 - legacy v2 Gateway invalid_session_start triggers automatic v2 downgrade and keeps MIC streaming lossless`() = runTest {
        val audio = DualFakeAudio()
        val gateway = V3FakeGateway().apply { rejectV3Handshake = true }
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
        )

        controller.startSession(this, "sess_b07_downgrade")
        advanceUntilIdle()

        // First attempt tried v3, immediately downgraded and reconnected on v2!
        assertEquals(listOf(3, 2), gateway.connectCalls.map { it.first })
        assertTrue(controller.uiState.value.connected)

        // Emit both PLAYBACK and MIC frames after v2 downgrade: PLAYBACK is dropped cleanly, MIC sends TCQ2!
        val loud = ByteArray(1024) { if (it % 2 == 1) 0x40 else 0x00 }
        audio.frames.emit(AudioFrame(loud, timestampMs = 1000L, track = AudioTrackKind.PLAYBACK))
        audio.frames.emit(AudioFrame(loud, timestampMs = 1500L, track = AudioTrackKind.MIC))
        advanceUntilIdle()

        assertEquals(0, gateway.dualSent.size)
        assertEquals(listOf(1L), gateway.v2SentSeqs)

        controller.endSession()
        advanceUntilIdle()
        val savedSession = db.sessionDao().getById("sess_b07_downgrade")
        assertNotNull(savedSession)
        assertEquals("COMPLETE", savedSession?.deliveryStatus)
    }

    @Test
    fun `B10 - muting ambientAutoEnabled clears and blocks auto cards and auto cues while manual rescue still works`() = runTest {
        val audio = DualFakeAudio()
        val gateway = V3FakeGateway()
        val alerts = mutableListOf<Pair<String, String>>()

        val controller = SessionController(
            audioSource = audio,
            gatewayClient = gateway,
            sessionDao = db.sessionDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            sellerProfileRepository = SellerProfileRepository(db.sellerProfileDao()),
            tickIntervalMs = 0L,
            onProactiveAlert = { t, b -> alerts.add(t to b) },
        )

        controller.startSession(this, "sess_b10_mute")
        advanceUntilIdle()

        // Start in-flight auto cue delta + insight loading
        gateway.channel?.trySend(GatewayEvent.CueDelta("tr_auto_inflight", "c_auto", 1, "不应残留"))
        gateway.channel?.trySend(GatewayEvent.InsightLoading("tr_sb_inflight", "turn_1", 1, "加载中…"))
        advanceUntilIdle()
        assertTrue(controller.uiState.value.cueSlot is CueSlotState.Loading)
        assertEquals("加载中…", controller.uiState.value.insightLoadingMessage)

        // User mutes ambient auto mode!
        controller.setAmbientAutoEnabled(false)
        advanceUntilIdle()
        assertEquals(listOf(false), gateway.ambientModesSent)
        assertEquals(CueSlotState.Idle, controller.uiState.value.cueSlot)
        assertNull(controller.uiState.value.insightLoadingMessage)

        // Late arriving auto insight card & auto cue MUST be suppressed completely!
        gateway.channel?.trySend(
            GatewayEvent.InsightCardReceived(
                SecondBrainInsightCard(
                    cardId = "card_muted",
                    traceId = "tr_sb_inflight",
                    sessionId = "sess_b10_mute",
                    triggerTurnId = "turn_1",
                    kind = "voice_answer",
                    headline = "静音后不应弹出",
                    summary = "静音后不应弹出",
                ),
            ),
        )
        gateway.channel?.trySend(
            GatewayEvent.CueFinal(
                LiveCue(
                    cueId = "c_auto",
                    traceId = "tr_auto_inflight",
                    triggerUtteranceId = "u1",
                    topicKey = "muted_topic",
                    category = CueCategory.BLIND_SPOT_RESCUE,
                    priority = 90,
                    contextVersion = 1,
                    expiresAtMs = System.currentTimeMillis() + 15_000L,
                    line1 = "静音后不应显示自动救场",
                    source = CueSource.AUTO_LIVE,
                ),
            ),
        )
        advanceUntilIdle()
        assertTrue(controller.uiState.value.insightCards.isEmpty())
        assertTrue(alerts.isEmpty())
        assertEquals(CueSlotState.Idle, controller.uiState.value.cueSlot)

        // Explicit manual rescue MUST still work while muted!
        controller.triggerManualRescue("tr_manual_ok")
        gateway.channel?.trySend(GatewayEvent.CueDelta("tr_manual_ok", "c_man", 1, "手动救场正常"))
        gateway.channel?.trySend(
            GatewayEvent.CueFinal(
                LiveCue(
                    cueId = "c_man",
                    traceId = "tr_manual_ok",
                    triggerUtteranceId = "u1",
                    topicKey = "manual_topic",
                    category = CueCategory.BLIND_SPOT_RESCUE,
                    priority = 95,
                    contextVersion = 1,
                    expiresAtMs = System.currentTimeMillis() + 15_000L,
                    line1 = "手动救场正常",
                    source = CueSource.MANUAL,
                ),
            ),
        )
        advanceUntilIdle()
        assertTrue(controller.uiState.value.cueSlot is CueSlotState.Showing)

        controller.endSession()
        advanceUntilIdle()
    }

    @Test
    fun `B11 and MIGRATION_4_5 - insight card saves to originating card sessionId, blocks deleted sessions, and SQLite v4 to v5 migrates cleanly`() = runTest {
        val audio = DualFakeAudio()
        val gateway = V3FakeGateway()
        lateinit var controller: SessionController
        val memoryRepo = DailyMemoryRepository(
            sessionDao = db.sessionDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            shadowLogDao = db.shadowLogDao(),
            sessionReviewDao = db.sessionReviewDao(),
            reviewJobDao = db.reviewJobDao(),
            commitmentLedgerDao = db.commitmentLedgerDao(),
            memoryFactDao = db.memoryFactDao(),
            dailyReviewDao = db.dailyReviewDao(),
            database = db,
            onSessionDeleted = { sid -> controller.purgeSessionCards(sid) },
        )
        controller = SessionController(
            audioSource = audio,
            gatewayClient = gateway,
            sessionDao = db.sessionDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            sellerProfileRepository = SellerProfileRepository(db.sellerProfileDao()),
            tickIntervalMs = 0L,
        )

        // Session A emits an insight card, then ends; Session B starts!
        controller.startSession(this, "sess_A")
        advanceUntilIdle()
        val cardFromA = SecondBrainInsightCard(
            cardId = "card_from_A",
            traceId = "tr_A",
            sessionId = "sess_A",
            triggerTurnId = "turn_A",
            kind = "voice_answer",
            headline = "会话A保留洞察",
            summary = "必须绑定到会话A而不是会话B",
        )
        gateway.channel?.trySend(GatewayEvent.InsightCardReceived(cardFromA))
        advanceUntilIdle()
        controller.endSession()
        advanceUntilIdle()

        controller.startSession(this, "sess_B")
        advanceUntilIdle()
        assertEquals(1, controller.uiState.value.insightCards.size)

        // Saving cardFromA while sess_B is active MUST bind to sess_A (NOT sess_B)!
        assertTrue(memoryRepo.saveInsightCardFact(cardFromA, nowMs = 9999L))
        assertEquals(1, db.memoryFactDao().listForSession("sess_A").size)
        assertEquals(0, db.memoryFactDao().listForSession("sess_B").size)

        // Deleting sess_A cascades memory_facts, purges cardFromA from controller UI, and blocks stale re-save!
        memoryRepo.deleteSessionCascade("sess_A")
        assertTrue(controller.uiState.value.insightCards.isEmpty())
        assertEquals(0, db.memoryFactDao().listForSession("sess_A").size)
        assertFalse(memoryRepo.saveInsightCardFact(cardFromA, nowMs = 10000L))
        assertEquals(0, db.memoryFactDao().listForSession("sess_A").size)

        controller.endSession()
        advanceUntilIdle()

        // N19: Full Room v4 -> v5 on-disk open-and-validate migration test covering all 10 tables and 8 indexes!
        val appCtx = ApplicationProvider.getApplicationContext<android.content.Context>()
        val dbFile = appCtx.getDatabasePath("telecue_mig_v4_v5_test.db")
        dbFile.parentFile?.mkdirs()
        dbFile.delete()
        val helper = FrameworkSQLiteOpenHelperFactory().create(
            SupportSQLiteOpenHelper.Configuration.builder(appCtx)
                .name(dbFile.absolutePath)
                .callback(
                    object : SupportSQLiteOpenHelper.Callback(4) {
                        override fun onCreate(db: androidx.sqlite.db.SupportSQLiteDatabase) {
                            db.execSQL("CREATE TABLE IF NOT EXISTS `sessions` (`sessionId` TEXT NOT NULL, `title` TEXT NOT NULL, `status` TEXT NOT NULL, `pauseReason` TEXT NOT NULL, `startedAtMs` INTEGER NOT NULL, `endedAtMs` INTEGER, `contextVersion` INTEGER NOT NULL, `deliveryStatus` TEXT NOT NULL, `lastCapturedSeq` INTEGER NOT NULL, `lastAckedSeq` INTEGER NOT NULL, `missingAudioMs` INTEGER NOT NULL, `finalizationReason` TEXT NOT NULL, PRIMARY KEY(`sessionId`))")
                            db.execSQL("CREATE TABLE IF NOT EXISTS `utterances` (`utteranceId` TEXT NOT NULL, `sessionId` TEXT NOT NULL, `text` TEXT NOT NULL, `speakerRole` TEXT NOT NULL, `voiceprintConfidence` REAL, `startMs` INTEGER NOT NULL, `endMs` INTEGER NOT NULL, `isFinal` INTEGER NOT NULL, PRIMARY KEY(`utteranceId`))")
                            db.execSQL("CREATE INDEX IF NOT EXISTS `index_utterances_sessionId` ON `utterances` (`sessionId`)")
                            db.execSQL("CREATE TABLE IF NOT EXISTS `cues` (`cueId` TEXT NOT NULL, `sessionId` TEXT NOT NULL, `traceId` TEXT NOT NULL, `triggerUtteranceId` TEXT NOT NULL, `topicKey` TEXT NOT NULL, `category` TEXT NOT NULL, `priority` INTEGER NOT NULL, `contextVersion` INTEGER NOT NULL, `expiresAtMs` INTEGER NOT NULL, `line1` TEXT NOT NULL, `line2` TEXT NOT NULL, `source` TEXT NOT NULL, `bookmarked` INTEGER NOT NULL, `feedback` TEXT NOT NULL, `dismissed` INTEGER NOT NULL, `dismissReason` TEXT NOT NULL, `dismissedReviewed` INTEGER NOT NULL, `utteranceEndMs` INTEGER, `asrFinalMs` INTEGER, `llmFirstTokenMs` INTEGER, `uiRenderedMs` INTEGER, `createdAtMs` INTEGER NOT NULL, PRIMARY KEY(`cueId`))")
                            db.execSQL("CREATE INDEX IF NOT EXISTS `index_cues_sessionId` ON `cues` (`sessionId`)")
                            db.execSQL("CREATE TABLE IF NOT EXISTS `seller_profiles` (`profileId` TEXT NOT NULL, `ownerName` TEXT NOT NULL, `productSummary` TEXT NOT NULL, `profileRevision` INTEGER NOT NULL, `capabilitiesJson` TEXT NOT NULL, `pricingBoundariesJson` TEXT NOT NULL, `deliveryBoundariesJson` TEXT NOT NULL, `knownTopicsJson` TEXT NOT NULL, `blindSpotsJson` TEXT NOT NULL, `commercialFactsJson` TEXT NOT NULL, `voiceprintEmbeddingJson` TEXT, `updatedAtMs` INTEGER NOT NULL, PRIMARY KEY(`profileId`))")
                            db.execSQL("CREATE TABLE IF NOT EXISTS `shadow_logs` (`logId` INTEGER PRIMARY KEY AUTOINCREMENT NOT NULL, `sessionId` TEXT NOT NULL, `utteranceId` TEXT NOT NULL, `kind` TEXT NOT NULL, `wouldTrigger` INTEGER NOT NULL, `topicKey` TEXT NOT NULL, `predictedSpeaker` TEXT NOT NULL, `confidence` REAL NOT NULL, `reason` TEXT NOT NULL, `createdAtMs` INTEGER NOT NULL)")
                            db.execSQL("CREATE INDEX IF NOT EXISTS `index_shadow_logs_sessionId` ON `shadow_logs` (`sessionId`)")
                            db.execSQL("CREATE TABLE IF NOT EXISTS `session_reviews` (`sessionId` TEXT NOT NULL, `newKnowledgeJson` TEXT NOT NULL, `requirementGapsJson` TEXT NOT NULL, `commitmentsJson` TEXT NOT NULL, `upgradesJson` TEXT NOT NULL, `channel` TEXT NOT NULL, `updatedAtMs` INTEGER NOT NULL, PRIMARY KEY(`sessionId`))")
                            db.execSQL("CREATE TABLE IF NOT EXISTS `review_jobs` (`jobId` TEXT NOT NULL, `sessionId` TEXT NOT NULL, `inputRevision` INTEGER NOT NULL, `status` TEXT NOT NULL, `retryCount` INTEGER NOT NULL, `updatedAtMs` INTEGER NOT NULL, PRIMARY KEY(`jobId`))")
                            db.execSQL("CREATE INDEX IF NOT EXISTS `index_review_jobs_sessionId` ON `review_jobs` (`sessionId`)")
                            db.execSQL("CREATE INDEX IF NOT EXISTS `index_review_jobs_status` ON `review_jobs` (`status`)")
                            db.execSQL("CREATE TABLE IF NOT EXISTS `commitments_ledger` (`commitmentId` TEXT NOT NULL, `sessionId` TEXT NOT NULL, `scopeId` TEXT NOT NULL, `sourceUtteranceId` TEXT NOT NULL, `sourceQuote` TEXT NOT NULL, `summary` TEXT NOT NULL, `approvalStatus` TEXT NOT NULL, `lifecycleStatus` TEXT NOT NULL, `dueAtMs` INTEGER, `updatedAtMs` INTEGER NOT NULL, PRIMARY KEY(`commitmentId`))")
                            db.execSQL("CREATE INDEX IF NOT EXISTS `index_commitments_ledger_sessionId` ON `commitments_ledger` (`sessionId`)")
                            db.execSQL("CREATE INDEX IF NOT EXISTS `index_commitments_ledger_approvalStatus` ON `commitments_ledger` (`approvalStatus`)")
                            db.execSQL("CREATE INDEX IF NOT EXISTS `index_commitments_ledger_scopeId` ON `commitments_ledger` (`scopeId`)")
                            db.execSQL("CREATE TABLE IF NOT EXISTS `memory_facts` (`factId` TEXT NOT NULL, `sessionId` TEXT NOT NULL, `scopeId` TEXT NOT NULL, `summary` TEXT NOT NULL, `trustLevel` TEXT NOT NULL, `sourceRefsJson` TEXT NOT NULL, `validUntilMs` INTEGER, `ownerApproved` INTEGER NOT NULL, `createdAtMs` INTEGER NOT NULL, PRIMARY KEY(`factId`))")
                            db.execSQL("CREATE INDEX IF NOT EXISTS `index_memory_facts_sessionId` ON `memory_facts` (`sessionId`)")
                            db.execSQL("CREATE INDEX IF NOT EXISTS `index_memory_facts_scopeId` ON `memory_facts` (`scopeId`)")
                            db.execSQL("CREATE TABLE IF NOT EXISTS `daily_reviews` (`localDate` TEXT NOT NULL, `zoneId` TEXT NOT NULL, `inputHash` TEXT NOT NULL, `revision` INTEGER NOT NULL, `sessionIdsJson` TEXT NOT NULL, `newKnowledgeJson` TEXT NOT NULL, `requirementGapsJson` TEXT NOT NULL, `commitmentsJson` TEXT NOT NULL, `upgradesJson` TEXT NOT NULL, `updatedAtMs` INTEGER NOT NULL, PRIMARY KEY(`localDate`))")
                        }

                        override fun onUpgrade(db: androidx.sqlite.db.SupportSQLiteDatabase, oldVersion: Int, newVersion: Int) {}
                    },
                )
                .build(),
        )
        helper.writableDatabase.apply {
            execSQL("INSERT INTO sessions VALUES ('s_v4', 'Old', 'ENDED', 'NONE', 100, 200, 1, 'COMPLETE', 0, 0, 0, 'ok')")
            execSQL("INSERT INTO utterances VALUES ('u_v4', 's_v4', 'hi', 'UNCERTAIN', NULL, 0, 500, 1)")
        }
        helper.close()

        val migratedRoom = Room.databaseBuilder(appCtx, TelecueDatabase::class.java, dbFile.absolutePath)
            .addMigrations(
                TelecueDatabase.MIGRATION_1_2,
                TelecueDatabase.MIGRATION_2_3,
                TelecueDatabase.MIGRATION_3_4,
                TelecueDatabase.MIGRATION_4_5,
            )
            .allowMainThreadQueries()
            .setQueryExecutor(Runnable::run)
            .setTransactionExecutor(Runnable::run)
            .build()
        val migSession = migratedRoom.sessionDao().getById("s_v4")
        assertNotNull(migSession)
        assertEquals(1, migSession?.topicEpoch)
        val migUtt = migratedRoom.utteranceDao().listForSession("s_v4").single()
        assertEquals("mic", migUtt.track)
        assertEquals(0L, migUtt.captureWallMs)
        assertEquals(1, migUtt.topicEpoch)
        migratedRoom.close()
        dbFile.delete()
    }

    @Test
    fun `B17 and B18 - async invalid_session_start with suspending DAO completes v2 downgrade and excludes media utterances`() = runTest {
        val audio = DualFakeAudio()
        val gateway = V3FakeGateway().apply { manualHandshakeAck = true }
        val realUttDao = db.utteranceDao()
        // Suspending DAO wrapper to prove eventsJob cancellation NEVER cancels downgrade reconnect (B17)!
        val suspendingUttDao = object : UtteranceDao by realUttDao {
            override suspend fun listForSession(sessionId: String): List<UtteranceEntity> {
                delay(25L)
                return realUttDao.listForSession(sessionId)
            }
        }

        // Pre-seed playback/MEDIA + mic/UNCERTAIN utterances in Room for B18 verification
        realUttDao.upsert(
            UtteranceEntity(
                utteranceId = "u_pb_prior",
                sessionId = "sess_b17_b18",
                text = "耳机媒体历史",
                speakerRole = "MEDIA",
                startMs = 0L,
                endMs = 1000L,
                isFinal = true,
                track = "playback",
                topicEpoch = 1,
            ),
        )
        realUttDao.upsert(
            UtteranceEntity(
                utteranceId = "u_mic_prior",
                sessionId = "sess_b17_b18",
                text = "麦克风真实对话历史",
                speakerRole = "UNCERTAIN",
                startMs = 1000L,
                endMs = 2000L,
                isFinal = true,
                track = "mic",
                topicEpoch = 1,
            ),
        )

        val controller = SessionController(
            audioSource = audio,
            gatewayClient = gateway,
            sessionDao = db.sessionDao(),
            utteranceDao = suspendingUttDao,
            cueDao = db.cueDao(),
            sellerProfileRepository = SellerProfileRepository(db.sellerProfileDao()),
            tickIntervalMs = 0L,
        )

        controller.startSession(this, "sess_b17_b18")
        advanceTimeBy(40L)
        advanceUntilIdle()
        assertEquals(listOf(3), gateway.connectCalls.map { it.first })

        // Deliver invalid_session_start ASYNCHRONOUSLY after eventsJob is already collecting!
        gateway.channel?.trySend(GatewayEvent.GatewayError("invalid_session_start", "legacy v2 server"))
        advanceTimeBy(40L)
        advanceUntilIdle()

        // Second connect MUST have completed despite suspending listForSession()!
        assertEquals(listOf(3, 2), gateway.connectCalls.map { it.first })
        val v2Restored = gateway.connectCalls.last().third
        assertEquals(listOf("u_mic_prior"), v2Restored.map { it.utteranceId })

        // Complete v2 SessionAck
        gateway.channel?.trySend(GatewayEvent.SessionAck("sess_b17_b18", 1, protocolVersion = 2, streamEpoch = 2))
        advanceUntilIdle()
        assertTrue(controller.uiState.value.connected)

        // Also verify OkHttpGatewayClient.buildSessionStartJson omits media utterances when protocolVersion = 2
        val wireV2 = OkHttpGatewayClient("ws://127.0.0.1:8000").buildSessionStartJson(
            profile = SellerProfile(),
            contextVersion = 1,
            recentUtterances = realUttDao.listForSession("sess_b17_b18"),
            protocolVersion = 2,
        )
        assertFalse(wireV2.contains("u_pb_prior"))
        assertFalse(wireV2.contains("\"media\""))
        assertTrue(wireV2.contains("u_mic_prior"))

        controller.endSession()
        advanceUntilIdle()
    }

    @Test
    fun `B15 and B16 - delayed old-topic utterance preserves original topicEpoch and offline PCM replays reset boundary in order`() = runTest {
        val audio = DualFakeAudio()
        val gateway = V3FakeGateway()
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
            backoffPolicy = ExponentialBackoffPolicy(initialDelayMs = 100L, maxDelayMs = 200L),
            tickIntervalMs = 0L,
        )

        controller.startSession(this, "sess_b15_b16")
        advanceUntilIdle()

        // Advance to topicEpoch = 2, then receive delayed UtteranceReceived originating from topicEpoch = 1 (B15)!
        controller.advanceTopicContext()
        advanceUntilIdle()

        gateway.channel?.trySend(
            GatewayEvent.UtteranceReceived(
                utteranceId = "u_delayed_ep1",
                text = "迟到的第一话题语音",
                startMs = 0L,
                endMs = 500L,
                isFinal = true,
                track = "mic",
                captureWallMs = 1797135555123L,
                topicEpoch = 1,
            ),
        )
        advanceUntilIdle()

        val savedOld = db.utteranceDao().listForSession("sess_b15_b16").single { it.utteranceId == "u_delayed_ep1" }
        assertEquals(1, savedOld.topicEpoch)
        assertEquals(1797135555123L, savedOld.captureWallMs)
        assertTrue(controller.uiState.value.liveTranscriptLines.isEmpty())

        // B16: Disconnect (enter offline buffering during 100ms backoff), speak seq 1 in topicEpoch=2,
        // advanceTopicContext() offline (-> topicEpoch=3, ctx=3), speak seq 2 in topicEpoch=3, then let reconnect fire!
        gateway.wireTrace.clear()
        gateway.channel?.trySend(GatewayEvent.Disconnected("offline_tunnel"))
        advanceTimeBy(10L)

        val loud = ByteArray(1024) { if (it % 2 == 1) 0x40 else 0x00 }
        audio.frames.emit(AudioFrame(loud, timestampMs = 5000L, track = AudioTrackKind.MIC))
        advanceTimeBy(5L)
        controller.advanceTopicContext()
        audio.frames.emit(AudioFrame(loud, timestampMs = 6000L, track = AudioTrackKind.MIC))

        // Let 100ms reconnect timer fire and flushBufferedAudio execute!
        advanceTimeBy(150L)
        advanceUntilIdle()

        assertEquals(
            listOf(
                "connect(proto=3,topic=2,ctx=2,ambient=true)",
                "audio_v3(seq=1,track=MIC)",
                "ctx_update(ctx=3,reset=true,topic=3)",
                "audio_v3(seq=2,track=MIC)",
            ),
            gateway.wireTrace,
        )

        controller.endSession()
        advanceUntilIdle()
    }

    @Test
    fun `B24 B25 B26 B31 - multi-reset epoch sync, 2-frame VAD flush boundary, muted offline replay, and wall-time DAO ordering`() = runTest {
        val audio = DualFakeAudio()
        val gateway = V3FakeGateway()
        // Production 2-frame streaming chunk config (streamEmitChunkFrames = 2) to exercise B25!
        val prod2FrameVadCfg = VadConfig(
            speechThreshold = 0.5f,
            preSpeechFrames = 0,
            postSpeechFrames = 2,
            streamEmitChunkFrames = 2,
        )
        val controller = SessionController(
            audioSource = audio,
            gatewayClient = gateway,
            sessionDao = db.sessionDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            sellerProfileRepository = SellerProfileRepository(db.sellerProfileDao()),
            vadSegmenter = VadSegmenter(RmsEnergySpeechDetector(1000f), prod2FrameVadCfg),
            playbackVadSegmenter = VadSegmenter(RmsEnergySpeechDetector(1000f), prod2FrameVadCfg),
            backoffPolicy = ExponentialBackoffPolicy(initialDelayMs = 100L, maxDelayMs = 200L),
            tickIntervalMs = 0L,
        )

        controller.startSession(this, "sess_r3")
        advanceUntilIdle()
        gateway.wireTrace.clear()

        // 1) B25: Begin speech (frame 1 emits onset seq=1), capture 1 additional 32ms frame (held inside 2-frame VadSegmenter),
        // advanceTopicContext(), then capture speech frame in topic 2 -> pending frame MUST flush as seq=2 BEFORE ctx_update!
        val loud = ByteArray(1024) { if (it % 2 == 1) 0x40 else 0x00 }
        audio.frames.emit(AudioFrame(loud, timestampMs = 1000L, track = AudioTrackKind.MIC))
        audio.frames.emit(AudioFrame(loud, timestampMs = 1032L, track = AudioTrackKind.MIC))
        advanceUntilIdle()
        // Only onset seq=1 sent so far; second 32ms frame is pending inside VadSegmenter!
        assertEquals(listOf("audio_v3(seq=1,track=MIC)"), gateway.wireTrace)
        controller.advanceTopicContext() // -> topicEpoch=2, ctx=2: MUST flush pending frame as seq=2 under topic 1 BEFORE ctx_update!
        audio.frames.emit(AudioFrame(loud, timestampMs = 1064L, track = AudioTrackKind.MIC))
        advanceUntilIdle()
        assertEquals(
            listOf(
                "audio_v3(seq=1,track=MIC)",
                "audio_v3(seq=2,track=MIC)",
                "ctx_update(ctx=2,reset=true,topic=2)",
                "audio_v3(seq=3,track=MIC)",
            ),
            gateway.wireTrace,
        )

        // 2) B24 + B26: Go offline, mute ambient mode, record muted topic 2 speech (onset seq=4),
        // advance topic TWICE offline (skipping empty topic 3 -> topicEpoch=4, ctx=4), unmute, record topic 4 speech (onset seq=5), and reconnect!
        gateway.wireTrace.clear()
        gateway.channel?.trySend(GatewayEvent.Disconnected("tunnel_drop"))
        advanceTimeBy(10L)

        controller.setAmbientAutoEnabled(false)
        audio.frames.emit(AudioFrame(loud, timestampMs = 3000L, track = AudioTrackKind.MIC))
        advanceTimeBy(5L)

        controller.advanceTopicContext() // empty topic 3 (ctx=3)
        controller.advanceTopicContext() // topic 4 (ctx=4)
        controller.setAmbientAutoEnabled(true)
        audio.frames.emit(AudioFrame(loud, timestampMs = 4000L, track = AudioTrackKind.MIC))

        advanceTimeBy(150L)
        advanceUntilIdle()

        assertEquals(
            listOf(
                "connect(proto=3,topic=2,ctx=2,ambient=false)",
                "ambient_mode(false)",
                "audio_v3(seq=4,track=MIC)",
                "ctx_update(ctx=3,reset=true,topic=3)",
                "ctx_update(ctx=4,reset=true,topic=4)",
                "ambient_mode(true)",
                "audio_v3(seq=5,track=MIC)",
            ),
            gateway.wireTrace,
        )

        // Gateway responds with topic_epoch=4 utterance: Android MUST render it live (zero epoch desync)!
        gateway.channel?.trySend(
            GatewayEvent.UtteranceReceived(
                utteranceId = "u_ep4_live",
                text = "第四话题实时生效",
                startMs = 0L,
                endMs = 64L,
                isFinal = true,
                track = "mic",
                captureWallMs = 1797140004064L,
                topicEpoch = 4,
            ),
        )
        advanceUntilIdle()
        assertEquals(listOf("第四话题实时生效"), controller.uiState.value.liveTranscriptLines)

        controller.endSession()
        advanceUntilIdle()

        // 3) B31: Merged-track Room DAO ordering puts newly asked MIC question (startMs=0, latest captureWallMs) LAST!
        for (i in 1..10) {
            db.utteranceDao().upsert(
                UtteranceEntity(
                    utteranceId = "pb_$i",
                    sessionId = "sess_b31",
                    text = "视频台词$i",
                    speakerRole = "MEDIA",
                    startMs = i * 20_000L,
                    endMs = i * 20_000L + 2000L,
                    isFinal = true,
                    track = "playback",
                    captureWallMs = 1_000_000L + i * 20_000L,
                    topicEpoch = 1,
                ),
            )
        }
        db.utteranceDao().upsert(
            UtteranceEntity(
                utteranceId = "mic_latest_q",
                sessionId = "sess_b31",
                text = "帮我总结这段视频重点",
                speakerRole = "UNCERTAIN",
                startMs = 0L,
                endMs = 1800L,
                isFinal = true,
                track = "mic",
                captureWallMs = 1_250_000L,
                topicEpoch = 1,
            ),
        )
        val recent8 = db.utteranceDao().listForSession("sess_b31").takeLast(8)
        assertEquals("mic_latest_q", recent8.last().utteranceId)
    }

    @Test
    fun `R4_B02 and NB6 NB7 - offline mute-unmute cycle without muted audio emits generation barrier and PAUSED retains insight cards`() = runTest {
        val audio = DualFakeAudio()
        val gateway = V3FakeGateway().apply { autoAckAudio = false }
        val fastVadCfg = VadConfig(speechThreshold = 0.5f, preSpeechFrames = 0, postSpeechFrames = 1, streamEmitChunkFrames = 1)
        val bootCard = SecondBrainInsightCard(
            cardId = "boot_orphan_card",
            traceId = "tr_boot",
            sessionId = "deleted_old_sess",
            triggerTurnId = "turn_boot",
            kind = "proactive_insight",
            headline = "启动遗留孤儿卡片",
            summary = "应被清理",
            contextVersion = 1,
        )
        val controller = SessionController(
            audioSource = audio,
            gatewayClient = gateway,
            sessionDao = db.sessionDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            sellerProfileRepository = SellerProfileRepository(db.sellerProfileDao()),
            vadSegmenter = VadSegmenter(RmsEnergySpeechDetector(1000f), fastVadCfg),
            playbackVadSegmenter = VadSegmenter(RmsEnergySpeechDetector(1000f), fastVadCfg),
            backoffPolicy = ExponentialBackoffPolicy(initialDelayMs = 100L, maxDelayMs = 200L),
            tickIntervalMs = 0L,
            initialInsightCards = listOf(bootCard),
        )

        controller.startSession(this, "sess_r4")
        advanceUntilIdle()
        val loud = ByteArray(1024) { if (it % 2 == 1) 0x40 else 0x00 }

        // 1) Sub-case A: Speak online (seq=1, unacked, gen=1), drop network, mute (gen=2) & unmute (gen=3) with NO audio in between,
        // then speak (seq=2, gen=3) and reconnect -> MUST emit ambient_mode(true) between seq=1 and seq=2!
        audio.frames.emit(AudioFrame(loud, timestampMs = 1000L, track = AudioTrackKind.MIC))
        advanceUntilIdle()
        gateway.wireTrace.clear()
        gateway.channel?.trySend(GatewayEvent.Disconnected("offline_1"))
        advanceTimeBy(10L)

        controller.setAmbientAutoEnabled(false)
        controller.setAmbientAutoEnabled(true)
        audio.frames.emit(AudioFrame(loud, timestampMs = 2000L, track = AudioTrackKind.MIC))

        advanceTimeBy(150L)
        advanceUntilIdle()
        assertEquals(
            listOf(
                "connect(proto=3,topic=1,ctx=1,ambient=true)",
                "audio_v3(seq=1,track=MIC)",
                "ambient_mode(true)",
                "audio_v3(seq=2,track=MIC)",
            ),
            gateway.wireTrace,
        )

        // Acknowledge seq 1..2 on active streamEpoch=2 so only seq=3 is replayed next.
        gateway.channel?.trySend(GatewayEvent.AudioAck(streamEpoch = 2, ackedSeq = 2L))
        advanceUntilIdle()

        // 2) Sub-case B: Speak online (seq=3, unacked, gen=3), drop network, mute (gen=4) & unmute (gen=5) with NO audio in gen=4 or gen=5,
        // then reconnect -> MUST emit trailing ambient_mode(true) after flushing seq=3!
        audio.frames.emit(AudioFrame(loud, timestampMs = 3000L, track = AudioTrackKind.MIC))
        advanceUntilIdle()
        gateway.wireTrace.clear()
        gateway.channel?.trySend(GatewayEvent.Disconnected("offline_2"))
        advanceTimeBy(10L)

        controller.setAmbientAutoEnabled(false)
        controller.setAmbientAutoEnabled(true)

        advanceTimeBy(150L)
        advanceUntilIdle()
        assertEquals(
            listOf(
                "connect(proto=3,topic=1,ctx=1,ambient=true)",
                "audio_v3(seq=3,track=MIC)",
                "ambient_mode(true)",
            ),
            gateway.wireTrace,
        )

        // 3) NB6 + NB7: Pause session -> in-flight InsightCardReceived while PAUSED is retained,
        // and startup reconciliation only purges startup card IDs without deleting newly arrived live cards!
        controller.pauseManual()
        advanceUntilIdle()
        gateway.channel?.trySend(
            GatewayEvent.InsightCardReceived(
                SecondBrainInsightCard(
                    cardId = "live_paused_card",
                    traceId = "tr_paused",
                    sessionId = "sess_r4",
                    triggerTurnId = "turn_paused",
                    kind = "voice_answer",
                    headline = "暂停前语音提问的回答",
                    summary = "不应丢失",
                    contextVersion = 1,
                ),
            ),
        )
        advanceUntilIdle()
        controller.retainValidSessionCards(
            validSessionIds = emptySet(),
            onlyAmongCardIds = setOf("boot_orphan_card"),
        )
        assertEquals(listOf("live_paused_card"), controller.uiState.value.insightCards.map { it.cardId })

        controller.endSession()
        advanceUntilIdle()
    }

    @Test
    fun `TailscaleTunDirectProxySelector bypasses Android VPN system HTTP proxy for ts_net and CGNAT`() {
        val sel = com.telecue.app.network.TailscaleTunDirectProxySelector
        assertEquals(listOf(java.net.Proxy.NO_PROXY), sel.select(java.net.URI("https://workstation.example.ts.net:10000/health")))
        assertEquals(listOf(java.net.Proxy.NO_PROXY), sel.select(java.net.URI("https://100.100.42.9:8000/health")))
        assertEquals(listOf(java.net.Proxy.NO_PROXY), sel.select(java.net.URI("http://192.168.1.20:8000/health")))
        assertEquals(listOf(java.net.Proxy.NO_PROXY), sel.select(java.net.URI("http://127.0.0.1:8000/health")))
        assertFalse(sel.shouldBypassSystemHttpProxy("api.example.com"))
        assertFalse(sel.shouldBypassSystemHttpProxy("100.128.0.1"))
    }
}
