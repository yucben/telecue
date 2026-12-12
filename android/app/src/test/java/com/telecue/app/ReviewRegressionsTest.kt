package com.telecue.app

import androidx.room.Room
import androidx.test.core.app.ApplicationProvider
import com.telecue.app.audio.AudioCaptureConfig
import com.telecue.app.audio.AudioFrame
import com.telecue.app.audio.AudioInterruptionSignal
import com.telecue.app.audio.AudioStreamSource
import com.telecue.app.audio.RmsEnergySpeechDetector
import com.telecue.app.audio.SpeechSegment
import com.telecue.app.audio.VadConfig
import com.telecue.app.audio.VadSegmenter
import com.telecue.app.cue.CueSlotState
import com.telecue.app.cue.LiveCue
import com.telecue.app.data.SellerProfileRepository
import com.telecue.app.data.db.CueEntity
import com.telecue.app.data.db.TelecueDatabase
import com.telecue.app.data.db.UtteranceEntity
import com.telecue.app.domain.CommitmentCandidate
import com.telecue.app.domain.CommitmentStatus
import com.telecue.app.domain.CueCategory
import com.telecue.app.domain.CueSource
import com.telecue.app.domain.SellerProfile
import com.telecue.app.domain.SessionStatus
import com.telecue.app.domain.SpeakerRole
import com.telecue.app.network.BoundedPcmRingBuffer
import com.telecue.app.network.GatewayClient
import com.telecue.app.network.GatewayConnectionHandle
import com.telecue.app.network.GatewayEvent
import com.telecue.app.review.OkHttpReviewGatewayApi
import com.telecue.app.review.ReviewGatewayApi
import com.telecue.app.review.SellerReviewRepository
import com.telecue.app.review.SessionReviewData
import com.telecue.app.session.SessionController
import com.telecue.app.shadow.OnDeviceVoiceprintExtractor
import com.telecue.app.shadow.OwnerVoiceprintEnroller
import com.telecue.app.shadow.ShadowModeCoordinator
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.asSharedFlow
import kotlinx.coroutines.flow.receiveAsFlow
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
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
import kotlin.math.PI
import kotlin.math.sin

private class RegressionAudioSource : AudioStreamSource {
    override val sourceName: String = "regression_fake"
    val frames = MutableSharedFlow<AudioFrame>(extraBufferCapacity = 64)
    override fun capture(config: AudioCaptureConfig): Flow<AudioFrame> = frames.asSharedFlow()
    override fun stop() = Unit
}

private class RegressionGatewayClient : GatewayClient {
    var activeChannel: Channel<GatewayEvent> = Channel(Channel.UNLIMITED)
    private var generation = 0L

    var connected = true
    var failAfterNSends: Int = Int.MAX_VALUE
    var sendsSinceConnect: Int = 0
    val sentChunks = mutableListOf<ByteArray>()
    var connectCalls = 0
    var onEndSession: (suspend () -> Unit)? = null

    override suspend fun connect(
        sessionId: String,
        sellerProfile: SellerProfile,
        contextVersion: Int,
    ): GatewayConnectionHandle {
        connectCalls += 1
        generation += 1
        sendsSinceConnect = 0
        activeChannel = Channel(Channel.UNLIMITED)
        if (connected) {
            activeChannel.trySend(GatewayEvent.Connected)
            activeChannel.trySend(GatewayEvent.SessionAck(sessionId, contextVersion))
        } else {
            activeChannel.trySend(GatewayEvent.Disconnected("offline"))
        }
        return GatewayConnectionHandle(sessionId, generation, activeChannel.receiveAsFlow())
    }

    override suspend fun sendAudio(pcm16: ByteArray): Boolean {
        if (!connected || sendsSinceConnect >= failAfterNSends) return false
        sendsSinceConnect += 1
        sentChunks.add(pcm16)
        return true
    }

    override suspend fun triggerManualCue(traceId: String, triggerUtteranceId: String?, contextVersion: Int) = Unit
    override suspend fun updateContextVersion(contextVersion: Int) = Unit
    override suspend fun endSession() {
        onEndSession?.invoke()
    }

    override fun disconnect() {
        activeChannel.close()
    }

    suspend fun emit(event: GatewayEvent) {
        activeChannel.trySend(event)
    }
}

@OptIn(ExperimentalCoroutinesApi::class)
@RunWith(RobolectricTestRunner::class)
class ReviewRegressionsTest {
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

    private fun pcmFrame(value: Short, tsMs: Long, samples: Int = 512): AudioFrame {
        val bytes = ByteArray(samples * 2)
        for (i in 0 until samples) {
            bytes[i * 2] = (value.toInt() and 0xFF).toByte()
            bytes[i * 2 + 1] = ((value.toInt() shr 8) and 0xFF).toByte()
        }
        return AudioFrame(bytes, tsMs, sampleRateHz = 16000)
    }

    private fun sinePcm(freqHz: Double, durationMs: Int): ByteArray {
        val samples = (16_000 * durationMs) / 1000
        val out = ByteArray(samples * 2)
        for (i in 0 until samples) {
            val v = (sin(2.0 * PI * freqHz * i / 16_000.0) * 16000.0).toInt().toShort()
            out[i * 2] = (v.toInt() and 0xFF).toByte()
            out[i * 2 + 1] = ((v.toInt() shr 8) and 0xFF).toByte()
        }
        return out
    }

    @Test
    fun p1_1_vadEnforcesBoundedMaxSegmentDurationOnContinuousSpeech() {
        val vad = VadSegmenter(
            detector = RmsEnergySpeechDetector(normalizationFloor = 1000f),
            config = VadConfig(
                speechThreshold = 0.5f,
                preSpeechFrames = 1,
                postSpeechFrames = 4,
                frameDurationMs = 32L,
                maxSegmentDurationMs = 96L,
            ),
        )
        // Continuous loud speech with NO silence: MUST emit bounded segment at >= 96ms!
        assertNull(vad.feed(pcmFrame(4000, tsMs = 0L)))
        assertNull(vad.feed(pcmFrame(4000, tsMs = 32L)))
        val emitted = vad.feed(pcmFrame(4000, tsMs = 64L))
        assertNotNull(emitted)
        assertEquals(0L, emitted!!.streamStartMs)
        assertEquals(96L, emitted.streamEndMs)
    }

    @Test
    fun p0_2_and_p1_2_sessionBoundaryResetsCleanlyAndEndSessionFlushesFinalUtterance() = runTest {
        val audio = RegressionAudioSource()
        val gateway = RegressionGatewayClient()
        var now = 10_000L

        val controller = SessionController(
            audioSource = audio,
            gatewayClient = gateway,
            sessionDao = db.sessionDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            sellerProfileRepository = SellerProfileRepository(db.sellerProfileDao()),
            vadSegmenter = VadSegmenter(
                detector = RmsEnergySpeechDetector(normalizationFloor = 1000f),
                config = VadConfig(speechThreshold = 0.5f, preSpeechFrames = 1, postSpeechFrames = 3, frameDurationMs = 32L),
            ),
            clockMs = { now },
            tickIntervalMs = 0L,
        )

        // Session 1: advance topic to v3 and leave speech buffered in VAD without silence
        controller.startSession(this, sessionId = "sess_1")
        runCurrent()
        controller.advanceTopicContext()
        controller.advanceTopicContext()
        assertEquals(3, controller.uiState.value.session.contextVersion)

        audio.frames.emit(pcmFrame(4000, tsMs = 10_000L))
        runCurrent()
        // On endSession, Gateway receives flushed audio, emits trailing final utterance, then session_ended
        gateway.onEndSession = {
            gateway.emit(
                GatewayEvent.UtteranceReceived(
                    utteranceId = "utt_final_commit",
                    text = "周五前我发你报价",
                    startMs = 0L,
                    endMs = 1000L,
                    isFinal = true,
                ),
            )
            gateway.emit(GatewayEvent.SessionEnded("sess_1"))
        }
        val endJob = launch { controller.endSession() }
        advanceUntilIdle()
        endJob.join()

        // Trailing utterance MUST be persisted in Room before close (P1-2)
        val s1Utterances = db.utteranceDao().listForSession("sess_1")
        assertEquals(1, s1Utterances.size)
        assertEquals("utt_final_commit", s1Utterances.single().utteranceId)

        // Session 2: starts fresh at contextVersion 1 and accepts v1 Cues without being blocked by Session 1's v3! (P0-2)
        controller.startSession(this, sessionId = "sess_2")
        runCurrent()
        assertEquals(1, controller.uiState.value.session.contextVersion)
        assertNull(controller.uiState.value.lastUtteranceId)

        gateway.emit(
            GatewayEvent.CueFinal(
                LiveCue(
                    cueId = "cue_s2_v1",
                    traceId = "tr_s2",
                    triggerUtteranceId = "utt_s2",
                    topicKey = "fresh_topic",
                    category = CueCategory.REQUIREMENT_PROBE,
                    priority = 80,
                    contextVersion = 1,
                    expiresAtMs = 30_000L,
                    line1 = "新会话 v1 提词必须正常展示",
                    source = CueSource.MANUAL,
                ),
            ),
        )
        runCurrent()
        assertTrue(controller.uiState.value.cueSlot is CueSlotState.Showing)
        assertEquals("cue_s2_v1", (controller.uiState.value.cueSlot as CueSlotState.Showing).cue.cueId)
        controller.endSession()
    }

    @Test
    fun p1_3_p1_4_p1_7_p1_8_interruptionGuardsResumeNonDestructiveFlushAndStreamingDeltaTick() = runTest {
        val audio = RegressionAudioSource()
        val gateway = RegressionGatewayClient()
        var now = 20_000L
        val buffer = BoundedPcmRingBuffer(maxBytes = 8192)

        val controller = SessionController(
            audioSource = audio,
            gatewayClient = gateway,
            sessionDao = db.sessionDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            sellerProfileRepository = SellerProfileRepository(db.sellerProfileDao()),
            pcmBuffer = buffer,
            clockMs = { now },
            tickIntervalMs = 0L,
        )

        controller.startSession(this, sessionId = "sess_guards")
        runCurrent()

        // P1-7 & P1-8: CueDelta updates streamingPreview and tick clears timed-out shimmer
        controller.triggerManualRescue(traceId = "tr_delta")
        gateway.emit(GatewayEvent.CueDelta("tr_delta", "cue_d", 1, "先确认"))
        gateway.emit(GatewayEvent.CueDelta("tr_delta", "cue_d", 1, "验收标准"))
        runCurrent()
        val loading = controller.uiState.value.cueSlot as CueSlotState.Loading
        assertEquals("先确认验收标准", loading.streamingPreview)

        now = 25_000L
        controller.runArbiterTickOnce()
        assertEquals(CueSlotState.Idle, controller.uiState.value.cueSlot)

        // P1-3: MicSilenced pauses session; resumeManual MUST refuse while still silenced!
        controller.onInterruptionSignal(AudioInterruptionSignal.MicSilenced(true))
        assertEquals(SessionStatus.PAUSED, controller.uiState.value.session.status)
        assertFalse(controller.resumeManual(this))
        assertEquals(SessionStatus.PAUSED, controller.uiState.value.session.status)

        // P1-4: Disconnect while paused -> reconnects automatically upon manual resume after silencing clears
        gateway.emit(GatewayEvent.Disconnected("paused_drop"))
        runCurrent()
        val connectsBeforeResume = gateway.connectCalls

        controller.onInterruptionSignal(AudioInterruptionSignal.MicSilenced(false))
        assertTrue(controller.resumeManual(this))
        runCurrent()
        assertEquals(SessionStatus.ACTIVE, controller.uiState.value.session.status)
        assertTrue(gateway.connectCalls > connectsBeforeResume)

        // P1-4 & P1-2: Flush is gated on SessionAck (ASR ready); mid-flush send failure retains chunks AND schedules reconnect
        buffer.enqueue(ByteArray(100) { 1 }, captureStartMs = 1000L, captureEndMs = 1032L)
        buffer.enqueue(ByteArray(100) { 2 }, captureStartMs = 1032L, captureEndMs = 1064L)
        buffer.enqueue(ByteArray(100) { 3 }, captureStartMs = 1064L, captureEndMs = 1096L)
        gateway.failAfterNSends = 1
        // Connected alone MUST NOT flush before SessionAck confirms ASR readiness!
        gateway.emit(GatewayEvent.Connected)
        runCurrent()
        assertEquals(300, buffer.bufferedBytes)

        // SessionAck triggers flush: 1st chunk sent, 2nd & 3rd retained (200 bytes) AND reconnecting=true!
        gateway.emit(GatewayEvent.SessionAck("sess_guards", 1))
        runCurrent()
        assertEquals(200, buffer.bufferedBytes)
        assertFalse(controller.uiState.value.connected)
        assertTrue(controller.uiState.value.reconnecting)

        // Ending while disconnected with buffered audio surfaces incomplete_finalization error (P1-2)
        controller.endSession()
        assertTrue(controller.uiState.value.lastError?.startsWith("incomplete_finalization") == true)
    }

    @Test
    fun p0_and_p1_1_queuedStaleEventsNeverContaminateNextSessionAndActivePreemptionSurvivesStart() = runTest {
        val audio = RegressionAudioSource()
        val gateway = RegressionGatewayClient()
        val controller = SessionController(
            audioSource = audio,
            gatewayClient = gateway,
            sessionDao = db.sessionDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            sellerProfileRepository = SellerProfileRepository(db.sellerProfileDao()),
            tickIntervalMs = 0L,
        )

        // Pre-existing system call preemption before startSession MUST start in PAUSED(SYSTEM_INTERRUPTED) (P1-1)
        controller.onInterruptionSignal(AudioInterruptionSignal.MicSilenced(true))
        controller.startSession(this, sessionId = "sess_preempted")
        runCurrent()
        assertEquals(SessionStatus.PAUSED, controller.uiState.value.session.status)
        assertFalse(controller.resumeManual(this))
        controller.onInterruptionSignal(AudioInterruptionSignal.MicSilenced(false))
        assertTrue(controller.resumeManual(this))
        runCurrent()

        // Queue a stale utterance directly into sess_preempted's OPEN channel BEFORE switching to sess_new!
        val staleChannel = gateway.activeChannel
        val queuedOk = staleChannel.trySend(
            GatewayEvent.UtteranceReceived(
                utteranceId = "utt_queued_before_restart",
                text = "旧会话已排队但未消费文本",
                startMs = 0L,
                endMs = 1000L,
                isFinal = true,
            ),
        ).isSuccess
        assertTrue(queuedOk)

        // Start sess_new immediately before stale event is consumed: sess_new MUST NOT receive it!
        controller.startSession(this, sessionId = "sess_new")
        runCurrent()
        assertTrue(db.utteranceDao().listForSession("sess_new").isEmpty())

        // Verify monotonic session utterance chronology across ASR reconnects (P1-4)
        gateway.emit(
            GatewayEvent.UtteranceReceived("utt_before_drop", "第一句", startMs = 0L, endMs = 1000L, isFinal = true),
        )
        runCurrent()
        // Transmit 1s of audio on conn 1 (32,000 bytes = 1000ms) + 4 quiet hangover frames to emit VAD segment
        audio.frames.emit(pcmFrame(4000, tsMs = 1000L, samples = 16000))
        for (i in 0 until 4) {
            audio.frames.emit(pcmFrame(10, tsMs = 2000L + i * 32L, samples = 512))
        }
        runCurrent()
        gateway.emit(GatewayEvent.Disconnected("drop"))
        runCurrent()
        // Trigger reconnect
        controller.pauseManual()
        controller.resumeManual(this)
        runCurrent()
        // New ASR stream starts at 0ms -> Room startMs MUST be offset past connection 1's transmitted audio!
        gateway.emit(
            GatewayEvent.UtteranceReceived("utt_after_reconnect", "第二句", startMs = 0L, endMs = 500L, isFinal = true),
        )
        runCurrent()
        val ordered = db.utteranceDao().listForSession("sess_new")
        assertEquals(listOf("utt_before_drop", "utt_after_reconnect"), ordered.map { it.utteranceId })
        assertTrue(ordered[1].startMs >= ordered[0].endMs)

        controller.endSession()
    }

    @Test
    fun p1_11_shadowAlignsStreamRelativeAsrOffsetsWithEpochWallTimestampsAndRejectsSilentEnrollment() = runTest {
        val enroller = OwnerVoiceprintEnroller()
        enroller.appendPcm(ByteArray(16_000 * 2 * 30)) // 30s of pure silence
        assertNull(enroller.finalizeEmbedding())

        val profileRepo = SellerProfileRepository(db.sellerProfileDao())
        val ownerEmb = OnDeviceVoiceprintExtractor.extractEmbedding(sinePcm(250.0, 2_000))!!
        profileRepo.saveVoiceprintEmbedding(ownerEmb)

        val coordinator = ShadowModeCoordinator(
            shadowLogDao = db.shadowLogDao(),
            utteranceDao = db.utteranceDao(),
            sellerProfileRepository = profileRepo,
            clockMs = { 99_000L },
        )

        // Wall-clock startMs is real epoch (~1.79e12), while streamStartMs..streamEndMs is 0..2000ms matching ASR!
        coordinator.recordSpeechSegment(
            SpeechSegment(
                segmentId = "seg_epoch",
                pcm16 = sinePcm(250.0, 2_000),
                startMs = 1_797_090_000_000L,
                endMs = 1_797_090_002_000L,
                streamStartMs = 0L,
                streamEndMs = 2_000L,
            ),
        )

        val utt = UtteranceEntity(
            utteranceId = "utt_stream_rel",
            sessionId = "sess_align",
            text = "这个方案我来确认细节",
            speakerRole = "UNCERTAIN",
            startMs = 100L,
            endMs = 1_900L,
        )
        db.utteranceDao().upsert(utt)
        coordinator.processUtteranceInShadow(utt)

        val vpLog = db.shadowLogDao().listForSession("sess_align").first { it.kind == "VOICEPRINT" }
        assertEquals(SpeakerRole.OWNER.name, vpLog.predictedSpeaker)
    }

    @Test
    fun p1_13_onlineReviewIncludesCuesAndPreservesOwnerCommitmentDecisions() = runTest {
        val api = OkHttpReviewGatewayApi("http://127.0.0.1:8000")
        val payload = api.buildReviewRequestJson(
            sessionId = "sess_cues",
            utterances = emptyList(),
            cues = listOf(
                CueEntity(
                    cueId = "cue_1",
                    sessionId = "sess_cues",
                    traceId = "tr_1",
                    triggerUtteranceId = "utt_1",
                    topicKey = "pricing",
                    category = "BLIND_SPOT_RESCUE",
                    priority = 90,
                    contextVersion = 1,
                    expiresAtMs = 99999L,
                    line1 = "先确认预算",
                ),
            ),
            profile = SellerProfile(),
        )
        assertTrue(payload.contains("\"cues\""))
        assertTrue(payload.contains("cue_1"))

        val profileRepo = SellerProfileRepository(db.sellerProfileDao())
        val repo = SellerReviewRepository(
            reviewDao = db.sessionReviewDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            profileRepository = profileRepo,
        )
        val fakeApi = object : ReviewGatewayApi {
            override suspend fun fetchReview(
                sessionId: String,
                utterances: List<UtteranceEntity>,
                cues: List<CueEntity>,
                profile: SellerProfile,
            ): SessionReviewData =
                SessionReviewData(
                    sessionId = sessionId,
                    newKnowledgeAndBlindSpots = listOf("更新后的盲区"),
                    requirementGapsAndNextSteps = listOf("更新后的下一步"),
                    commitmentCandidates = listOf(
                        CommitmentCandidate(
                            commitmentId = "cm_refreshed_id",
                            summary = "周五发报价",
                            sourceUtteranceId = "utt_99",
                            sourceQuote = "周五前把报价发你",
                            confidence = 0.85f,
                            status = CommitmentStatus.UNCONFIRMED,
                        ),
                    ),
                    sellerCommunicationUpgrades = listOf("继续追问约束"),
                    channel = "slow_llm",
                )
        }

        val initial = repo.loadOfflineOrRefresh("sess_merge", fakeApi)
        assertEquals(CommitmentStatus.UNCONFIRMED, initial.commitmentCandidates.single().status)

        val stableId = initial.commitmentCandidates.single().commitmentId
        repo.updateCommitmentStatus("sess_merge", stableId, CommitmentStatus.CONFIRMED)

        // Second online refresh omits the candidate completely -> Owner's CONFIRMED decision MUST still be retained!
        val emptyApi = object : ReviewGatewayApi {
            override suspend fun fetchReview(
                sessionId: String,
                utterances: List<UtteranceEntity>,
                cues: List<CueEntity>,
                profile: SellerProfile,
            ): SessionReviewData =
                SessionReviewData(
                    sessionId = sessionId,
                    newKnowledgeAndBlindSpots = listOf("第二次刷新"),
                    requirementGapsAndNextSteps = emptyList(),
                    commitmentCandidates = emptyList(),
                    sellerCommunicationUpgrades = emptyList(),
                    channel = "slow_llm",
                )
        }
        val afterOmittedRefresh = repo.loadOfflineOrRefresh("sess_merge", emptyApi)
        assertEquals(1, afterOmittedRefresh.commitmentCandidates.size)
        assertEquals(CommitmentStatus.CONFIRMED, afterOmittedRefresh.commitmentCandidates.single().status)

        // Distinct promises sharing the exact same source quote MUST keep distinct IDs and NOT transfer status (P1-5)!
        val secondPromiseSameQuoteApi = object : ReviewGatewayApi {
            override suspend fun fetchReview(
                sessionId: String,
                utterances: List<UtteranceEntity>,
                cues: List<CueEntity>,
                profile: SellerProfile,
            ): SessionReviewData =
                SessionReviewData(
                    sessionId = sessionId,
                    newKnowledgeAndBlindSpots = emptyList(),
                    requirementGapsAndNextSteps = emptyList(),
                    commitmentCandidates = listOf(
                        CommitmentCandidate(
                            commitmentId = "cm_other",
                            summary = "安排下周产品演示",
                            sourceUtteranceId = "utt_99",
                            sourceQuote = "周五前把报价发你",
                            confidence = 0.80f,
                            status = CommitmentStatus.UNCONFIRMED,
                        ),
                    ),
                    sellerCommunicationUpgrades = emptyList(),
                    channel = "slow_llm",
                )
        }
        val afterSecondPromise = repo.loadOfflineOrRefresh("sess_merge", secondPromiseSameQuoteApi)
        assertEquals(2, afterSecondPromise.commitmentCandidates.size)
        val demoPromise = afterSecondPromise.commitmentCandidates.first { it.summary == "安排下周产品演示" }
        val quotePromise = afterSecondPromise.commitmentCandidates.first { it.summary == "周五发报价" }
        // Case-sensitive commercial units (100 Mb/s vs 100 MB/s) MUST keep distinct IDs and NOT transfer status!
        val unitSensitiveApi = object : ReviewGatewayApi {
            override suspend fun fetchReview(
                sessionId: String,
                utterances: List<UtteranceEntity>,
                cues: List<CueEntity>,
                profile: SellerProfile,
            ): SessionReviewData =
                SessionReviewData(
                    sessionId = sessionId,
                    newKnowledgeAndBlindSpots = emptyList(),
                    requirementGapsAndNextSteps = emptyList(),
                    commitmentCandidates = listOf(
                        CommitmentCandidate(
                            commitmentId = "cm_bits",
                            summary = "Provide 100 Mb/s",
                            sourceUtteranceId = "utt_99",
                            sourceQuote = "周五前把报价发你",
                            confidence = 0.80f,
                            status = CommitmentStatus.UNCONFIRMED,
                        ),
                        CommitmentCandidate(
                            commitmentId = "cm_bytes",
                            summary = "Provide 100 MB/s",
                            sourceUtteranceId = "utt_99",
                            sourceQuote = "周五前把报价发你",
                            confidence = 0.80f,
                            status = CommitmentStatus.UNCONFIRMED,
                        ),
                    ),
                    sellerCommunicationUpgrades = emptyList(),
                    channel = "slow_llm",
                )
        }
        val afterUnits = repo.loadOfflineOrRefresh("sess_merge", unitSensitiveApi)
        val mbits = afterUnits.commitmentCandidates.first { it.summary == "Provide 100 Mb/s" }
        val mbytes = afterUnits.commitmentCandidates.first { it.summary == "Provide 100 MB/s" }
        assertTrue(mbits.commitmentId != mbytes.commitmentId)
        repo.updateCommitmentStatus("sess_merge", mbits.commitmentId, CommitmentStatus.CONFIRMED)
        val afterConfirmBits = repo.loadOfflineOrRefresh("sess_merge", unitSensitiveApi)
        assertEquals(CommitmentStatus.CONFIRMED, afterConfirmBits.commitmentCandidates.first { it.summary == "Provide 100 Mb/s" }.status)
        assertEquals(CommitmentStatus.UNCONFIRMED, afterConfirmBits.commitmentCandidates.first { it.summary == "Provide 100 MB/s" }.status)
    }
}
