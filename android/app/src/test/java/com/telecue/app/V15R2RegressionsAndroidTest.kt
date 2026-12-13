package com.telecue.app

import androidx.room.Room
import androidx.test.core.app.ApplicationProvider
import com.telecue.app.audio.AudioCaptureConfig
import com.telecue.app.audio.AudioFrame
import com.telecue.app.audio.AudioStreamSource
import com.telecue.app.audio.RmsEnergySpeechDetector
import com.telecue.app.audio.SpeechSegment
import com.telecue.app.audio.VadConfig
import com.telecue.app.audio.VadSegmenter
import com.telecue.app.cue.CueSlotState
import com.telecue.app.cue.LiveCue
import com.telecue.app.data.SellerProfileRepository
import com.telecue.app.data.db.SessionEntity
import com.telecue.app.data.db.TelecueDatabase
import com.telecue.app.data.db.UtteranceEntity
import com.telecue.app.domain.CueCategory
import com.telecue.app.domain.CueSource
import com.telecue.app.domain.SellerProfile
import com.telecue.app.network.ExponentialBackoffPolicy
import com.telecue.app.network.GatewayClient
import com.telecue.app.network.GatewayConnectionHandle
import com.telecue.app.network.GatewayEvent
import com.telecue.app.review.DailyMemoryRepository
import com.telecue.app.review.ReviewGatewayApi
import com.telecue.app.review.SellerReviewRepository
import com.telecue.app.review.SessionReviewData
import com.telecue.app.session.SessionController
import com.telecue.app.shadow.ShadowModeCoordinator
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.receiveAsFlow
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner

@OptIn(ExperimentalCoroutinesApi::class)
@RunWith(RobolectricTestRunner::class)
class V15R2RegressionsAndroidTest {

    private lateinit var db: TelecueDatabase

    private class FakeAudio : AudioStreamSource {
        override val sourceName: String = "fake_r2"
        val frames = MutableSharedFlow<AudioFrame>(extraBufferCapacity = 256)
        override fun capture(config: AudioCaptureConfig): Flow<AudioFrame> = frames
        override fun stop() {}
    }

    private class ControlledV2Gateway : GatewayClient {
        private var gen = 0L
        var ch: Channel<GatewayEvent>? = null
        var connectCount = 0
        var emitSessionAckAutomatically = true
        var sendAudioShouldSucceed = true
        val updatedProfiles = mutableListOf<SellerProfile>()
        val sentSeqs = mutableListOf<Long>()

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
            connectCount += 1
            val c = Channel<GatewayEvent>(Channel.UNLIMITED)
            ch = c
            if (emitSessionAckAutomatically) {
                c.trySend(GatewayEvent.Connected)
                c.trySend(GatewayEvent.SessionAck(sessionId, contextVersion, protocolVersion = 2, streamEpoch = streamEpoch))
            }
            return GatewayConnectionHandle(sessionId, gen, c.receiveAsFlow())
        }

        override suspend fun sendAudio(pcm16: ByteArray): Boolean = sendAudioShouldSucceed
        override suspend fun sendSequencedAudio(streamEpoch: Int, audioSeq: Long, pcm16: ByteArray): Boolean {
            if (!sendAudioShouldSucceed) return false
            sentSeqs.add(audioSeq)
            return true
        }

        override suspend fun triggerManualCue(traceId: String, triggerUtteranceId: String?, contextVersion: Int) {}
        override suspend fun updateContextVersion(contextVersion: Int) {}
        override suspend fun updateSellerProfile(profile: SellerProfile) {
            updatedProfiles.add(profile)
        }

        override suspend fun endSession() {
            ch?.trySend(GatewayEvent.SessionEnded("", lastAckedSeq = sentSeqs.lastOrNull() ?: 0L, audioGapCount = 0))
        }

        override fun disconnect() {
            ch?.close()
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
    fun `P0-03 reconciles profile update made while connecting and rejects stale-revision CueFinal`() = runTest {
        val repo = SellerProfileRepository(db.sellerProfileDao())
        repo.save(SellerProfile(ownerName = "Owner", pricingBoundaries = listOf("¥9900")))
        val gateway = ControlledV2Gateway().apply { emitSessionAckAutomatically = false }
        val controller = SessionController(
            audioSource = FakeAudio(),
            gatewayClient = gateway,
            sessionDao = db.sessionDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            sellerProfileRepository = repo,
            clockMs = { 5_000L },
            tickIntervalMs = 0L,
        )
        controller.startSession(this, "sess_r2_p0_03")
        runCurrent()

        // Edit profile WHILE socket is still connecting (connected == false)
        val rev2 = repo.save(SellerProfile(ownerName = "Owner", pricingBoundaries = listOf("禁止折扣")))
        assertEquals(2, rev2.profileRevision)
        controller.onSellerProfileUpdated(rev2)
        runCurrent()

        // Now WebSocket opens and receives SessionAck -> MUST reconcile rev2 immediately!
        gateway.ch?.trySend(GatewayEvent.Connected)
        gateway.ch?.trySend(GatewayEvent.SessionAck("sess_r2_p0_03", 1, protocolVersion = 2, streamEpoch = 1))
        advanceUntilIdle()
        assertEquals(2, gateway.updatedProfiles.single().profileRevision)

        // Stale CueFinal generated against rev1 MUST be rejected by Android!
        gateway.ch?.trySend(
            GatewayEvent.CueFinal(
                LiveCue(
                    cueId = "cue_stale_rev",
                    traceId = "tr_1",
                    triggerUtteranceId = "utt_1",
                    topicKey = "price",
                    category = CueCategory.BLIND_SPOT_RESCUE,
                    priority = 90,
                    contextVersion = 2,
                    expiresAtMs = 30_000L,
                    line1 = "报价¥9900",
                    source = CueSource.MANUAL,
                    profileRevision = 1,
                ),
            ),
        )
        advanceUntilIdle()
        assertEquals(CueSlotState.Idle, controller.uiState.value.cueSlot)

        controller.endSession()
        advanceUntilIdle()
    }

    @Test
    fun `P1-R2-01 delayed cumulative ACK reconciles evicted replay-window entries as COMPLETE`() = runTest {
        val audio = FakeAudio()
        val gateway = ControlledV2Gateway()
        val controller = SessionController(
            audioSource = audio,
            gatewayClient = gateway,
            sessionDao = db.sessionDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            sellerProfileRepository = SellerProfileRepository(db.sellerProfileDao()),
            vadSegmenter = VadSegmenter(
                detector = RmsEnergySpeechDetector(normalizationFloor = 1000f),
                config = VadConfig(speechThreshold = 0.5f, preSpeechFrames = 0, postSpeechFrames = 1, streamEmitChunkFrames = 1),
            ),
            tickIntervalMs = 0L,
        )
        controller.startSession(this, "sess_r2_delayed_ack")
        advanceUntilIdle()

        // Emit 132 chunks (exceeds 128 unacked replay window) on a healthy connection
        val loud = ByteArray(1024) { if (it % 2 == 1) 0x40 else 0x00 }
        for (i in 0 until 132) {
            audio.frames.emit(AudioFrame(loud, 1000L + i * 32L))
        }
        advanceUntilIdle()

        // Delayed cumulative ACK covers all 132 sequences before ending
        val lastSeq = gateway.sentSeqs.last()
        gateway.ch?.trySend(GatewayEvent.AudioAck(1, lastSeq))
        advanceUntilIdle()

        controller.endSession()
        advanceUntilIdle()
        val saved = db.sessionDao().getById("sess_r2_delayed_ack")!!
        assertEquals("COMPLETE", saved.deliveryStatus)
        assertEquals(0L, saved.missingAudioMs)
    }

    @Test
    fun `P1-04 disconnect during endSession finalization never schedules a fresh reconnect`() = runTest {
        val gateway = object : GatewayClient {
            var connectCount = 0
            var ch: Channel<GatewayEvent>? = null
            override suspend fun connect(sessionId: String, sellerProfile: SellerProfile, contextVersion: Int): GatewayConnectionHandle {
                connectCount += 1
                val c = Channel<GatewayEvent>(Channel.UNLIMITED)
                ch = c
                c.trySend(GatewayEvent.Connected)
                c.trySend(GatewayEvent.SessionAck(sessionId, contextVersion, protocolVersion = 2))
                return GatewayConnectionHandle(sessionId, connectCount.toLong(), c.receiveAsFlow())
            }

            override suspend fun sendAudio(pcm16: ByteArray): Boolean = true
            override suspend fun triggerManualCue(traceId: String, triggerUtteranceId: String?, contextVersion: Int) {}
            override suspend fun updateContextVersion(contextVersion: Int) {}
            override suspend fun endSession() {
                // Disconnect while endSession is awaiting session_ended!
                ch?.trySend(GatewayEvent.Disconnected("drop_during_end"))
            }

            override fun disconnect() {
                ch?.close()
            }
        }
        val controller = SessionController(
            audioSource = FakeAudio(),
            gatewayClient = gateway,
            sessionDao = db.sessionDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            sellerProfileRepository = SellerProfileRepository(db.sellerProfileDao()),
            backoffPolicy = ExponentialBackoffPolicy(initialDelayMs = 100L, maxDelayMs = 200L),
            endSessionFlushTimeoutMs = 1_000L,
            tickIntervalMs = 0L,
        )
        controller.startSession(this, "sess_r2_end_drop")
        runCurrent()
        assertEquals(1, gateway.connectCount)

        val endJob = launch { controller.endSession() }
        advanceTimeBy(1_500L)
        endJob.join()
        assertEquals(1, gateway.connectCount)
    }

    @Test
    fun `P1-06 reconcileAudioGap removes dropped sequence and shifts subsequent speaker alignment`() {
        val shadow = ShadowModeCoordinator(
            shadowLogDao = db.shadowLogDao(),
            utteranceDao = db.utteranceDao(),
            sellerProfileRepository = SellerProfileRepository(db.sellerProfileDao()),
        )
        // 3 chunks of 64ms each: seq 1 (0x11), seq 2 (0x22), seq 3 (0x33)
        shadow.recordSpeechSegment(SpeechSegment("c1", ByteArray(64 * 32) { 0x11 }, 0, 64, 0, 64, audioSeq = 1))
        shadow.recordSpeechSegment(SpeechSegment("c2", ByteArray(64 * 32) { 0x22 }, 64, 128, 64, 128, audioSeq = 2))
        shadow.recordSpeechSegment(SpeechSegment("c3", ByteArray(64 * 32) { 0x33 }, 128, 192, 128, 192, audioSeq = 3))

        // Gateway drops seq 2 -> ASR interval 64..128ms actually corresponds to seq 3 (0x33)!
        shadow.reconcileAudioGap(2L, 2L)
        val aligned = shadow.extractExactUtterancePcm(64L, 128L)!!
        assertEquals(0x33.toByte(), aligned[0])
        assertEquals(0x33.toByte(), aligned.last())
    }

    @Test
    fun `P0-12A and P1-11 deleted session never resurrected by direct UI review and revision 1 never overwrites revision 2`() = runTest {
        val profileRepo = SellerProfileRepository(db.sellerProfileDao())
        val reviewRepo = SellerReviewRepository(
            reviewDao = db.sessionReviewDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            profileRepository = profileRepo,
            sessionDao = db.sessionDao(),
        )
        val memRepo = DailyMemoryRepository(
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
        )

        // P0-12A: direct UI refresh suspended during session deletion must NOT recreate session_reviews row
        db.sessionDao().upsert(SessionEntity("s_del", "Del", "ENDED", "NONE", 1000L, 2000L))
        val gate = CompletableDeferred<Unit>()
        val slowApi = object : ReviewGatewayApi {
            override suspend fun fetchReview(
                sessionId: String,
                utterances: List<UtteranceEntity>,
                cues: List<com.telecue.app.data.db.CueEntity>,
                profile: SellerProfile,
            ): SessionReviewData {
                gate.await()
                return SessionReviewData(sessionId, listOf("private"), emptyList(), emptyList(), emptyList(), "slow")
            }
        }
        val uiFetchJob = launch { reviewRepo.loadOfflineOrRefresh("s_del", slowApi) }
        runCurrent()
        memRepo.deleteSessionCascade("s_del")
        gate.complete(Unit)
        uiFetchJob.join()
        assertNull(db.sessionReviewDao().getBySessionId("s_del"))

        // P1-11: revision 1 worker completing after revision 2 enqueued MUST NOT overwrite revision 2!
        db.sessionDao().upsert(SessionEntity("s_rev", "Rev", "ENDED", "NONE", 3000L, 4000L))
        memRepo.enqueueReviewJob("s_rev", inputRevision = 1, nowMs = 3000L)
        val revGate = CompletableDeferred<Unit>()
        val revApi = object : ReviewGatewayApi {
            override suspend fun fetchReview(
                sessionId: String,
                utterances: List<UtteranceEntity>,
                cues: List<com.telecue.app.data.db.CueEntity>,
                profile: SellerProfile,
            ): SessionReviewData {
                revGate.await()
                return SessionReviewData(sessionId, listOf("rev1"), emptyList(), emptyList(), emptyList(), "slow")
            }
        }
        val worker1 = launch { memRepo.processPendingReviewJobs(reviewRepo, revApi, nowMs = 3100L) }
        runCurrent()
        // Enqueue revision 2 while worker1 is still in flight
        memRepo.enqueueReviewJob("s_rev", inputRevision = 2, nowMs = 3200L)
        revGate.complete(Unit)
        worker1.join()

        val storedJob = db.reviewJobDao().getBySessionId("s_rev")!!
        assertEquals(2, storedJob.inputRevision)
        assertEquals("PENDING", storedJob.status)
    }
}
