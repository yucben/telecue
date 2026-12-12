package com.telecue.app

import android.content.Context
import androidx.room.Room
import androidx.test.core.app.ApplicationProvider
import com.telecue.app.audio.AudioCaptureConfig
import com.telecue.app.audio.AudioFrame
import com.telecue.app.audio.AudioStreamSource
import com.telecue.app.audio.RmsEnergySpeechDetector
import com.telecue.app.audio.VadConfig
import com.telecue.app.audio.VadSegmenter
import com.telecue.app.cue.CueSlotState
import com.telecue.app.data.SecureTokenStore
import com.telecue.app.data.SellerProfileRepository
import com.telecue.app.data.db.ReviewJobEntity
import com.telecue.app.data.db.SessionEntity
import com.telecue.app.data.db.TelecueDatabase
import com.telecue.app.data.db.UtteranceEntity
import com.telecue.app.domain.PauseReason
import com.telecue.app.domain.SellerProfile
import com.telecue.app.domain.SessionStatus
import com.telecue.app.network.GatewayClient
import com.telecue.app.network.GatewayConnectionHandle
import com.telecue.app.network.GatewayEvent
import com.telecue.app.review.DailyMemoryRepository
import com.telecue.app.review.SellerReviewRepository
import com.telecue.app.session.SessionController
import com.telecue.app.shadow.ShadowModeCoordinator
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.receiveAsFlow
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import java.time.LocalDate
import java.time.ZoneId

@OptIn(ExperimentalCoroutinesApi::class)
@RunWith(RobolectricTestRunner::class)
class V15R1RegressionsAndroidTest {

    private lateinit var db: TelecueDatabase

    private class FakeAudio : AudioStreamSource {
        override val sourceName: String = "fake_r1"
        val frames = MutableSharedFlow<AudioFrame>(extraBufferCapacity = 256)
        override var droppedFrameCount: Long = 0L
        override fun capture(config: AudioCaptureConfig): Flow<AudioFrame> = frames
        override fun stop() {}
    }

    private class SpyV2Gateway : GatewayClient {
        private var gen = 0L
        var ch: Channel<GatewayEvent>? = null
        val connectedProfiles = mutableListOf<SellerProfile>()
        val updatedProfiles = mutableListOf<SellerProfile>()
        val updatedContexts = mutableListOf<Int>()
        var autoAck = false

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
            connectedProfiles.add(sellerProfile)
            val c = Channel<GatewayEvent>(Channel.UNLIMITED)
            ch = c
            c.trySend(GatewayEvent.Connected)
            c.trySend(GatewayEvent.SessionAck(sessionId, contextVersion, protocolVersion = 2, streamEpoch = streamEpoch))
            return GatewayConnectionHandle(sessionId, gen, c.receiveAsFlow())
        }

        override suspend fun sendAudio(pcm16: ByteArray): Boolean = true
        override suspend fun sendSequencedAudio(streamEpoch: Int, audioSeq: Long, pcm16: ByteArray): Boolean {
            if (autoAck) ch?.trySend(GatewayEvent.AudioAck(streamEpoch, audioSeq))
            return true
        }

        override suspend fun triggerManualCue(traceId: String, triggerUtteranceId: String?, contextVersion: Int) {}
        override suspend fun updateContextVersion(contextVersion: Int) {
            updatedContexts.add(contextVersion)
        }

        override suspend fun updateSellerProfile(profile: SellerProfile) {
            updatedProfiles.add(profile)
        }

        override suspend fun endSession() {
            ch?.trySend(GatewayEvent.SessionEnded("", lastAckedSeq = 0L, audioGapCount = 0))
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
    fun `P0-04 SecureTokenStore fails closed without writing key material into SharedPreferences when Keystore is unavailable`() {
        val ctx = ApplicationProvider.getApplicationContext<Context>()
        val prefs = ctx.getSharedPreferences("telecue_p0_04_fail_closed", Context.MODE_PRIVATE)
        prefs.edit().clear().commit()

        // No injected key in Robolectric -> AndroidKeyStore unavailable -> MUST NOT write key or token to disk!
        val store = SecureTokenStore(prefs)
        store.saveToken("super-secret-prod-token")

        assertFalse(store.lastPersistUsedHardwareKeystore)
        assertNull(prefs.getString(SecureTokenStore.LEGACY_FALLBACK_KEY_PREF, null))
        assertNull(prefs.getString(SecureTokenStore.LEGACY_PLAINTEXT_KEY, null))
        assertNull(prefs.getString(SecureTokenStore.ENCRYPTED_TOKEN_KEY, null))
        // Still accessible in volatile process memory during the current run.
        assertEquals("super-secret-prod-token", store.loadToken())
    }

    @Test
    fun `P0-03 editing commercial boundaries while paused pushes updated profile to gateway`() = runTest {
        val repo = SellerProfileRepository(db.sellerProfileDao())
        val gateway = SpyV2Gateway()
        val controller = SessionController(
            audioSource = FakeAudio(),
            gatewayClient = gateway,
            sessionDao = db.sessionDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            sellerProfileRepository = repo,
            tickIntervalMs = 0L,
        )
        controller.startSession(this, "sess_p0_03")
        advanceUntilIdle()
        controller.pauseManual()
        advanceUntilIdle()

        val revoked = repo.save(SellerProfile(ownerName = "Owner", pricingBoundaries = listOf("禁止折扣")))
        controller.onSellerProfileUpdated(revoked)
        advanceUntilIdle()

        assertEquals(1, gateway.updatedProfiles.size)
        assertEquals(revoked.profileRevision, gateway.updatedProfiles.single().profileRevision)
        assertTrue(gateway.updatedContexts.contains(2))

        controller.endSession()
        advanceUntilIdle()
    }

    @Test
    fun `P0-07 and P1-05 unacked eviction, audio gaps, and capture drops all record non-zero missingAudioMs`() = runTest {
        val audio = FakeAudio()
        val gateway = SpyV2Gateway()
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
        controller.startSession(this, "sess_p0_07")
        advanceUntilIdle()

        // Emit 130 unacked chunks -> triggers unacked window eviction (>128)
        val loud = ByteArray(1024) { if (it % 2 == 1) 0x40 else 0x00 }
        for (i in 0 until 130) {
            audio.frames.emit(AudioFrame(loud, 1000L + i * 32L))
        }
        advanceUntilIdle()

        // Simulate gateway gap and capture source drop
        audio.droppedFrameCount = 3L
        gateway.ch?.trySend(GatewayEvent.AudioGap(1, 5L, 6L, "sequence_gap"))
        advanceUntilIdle()

        controller.endSession()
        advanceUntilIdle()

        val saved = db.sessionDao().getById("sess_p0_07")!!
        assertEquals("INCOMPLETE", saved.deliveryStatus)
        assertTrue(saved.missingAudioMs > 0L)
    }

    @Test
    fun `P1-02 manual loading starts arbiter shimmer timeout timer automatically`() = runTest {
        var now = 10_000L
        val gateway = SpyV2Gateway()
        val controller = SessionController(
            audioSource = FakeAudio(),
            gatewayClient = gateway,
            sessionDao = db.sessionDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            sellerProfileRepository = SellerProfileRepository(db.sellerProfileDao()),
            clockMs = { now },
            tickIntervalMs = 200L,
        )
        controller.startSession(this, "sess_p1_02")
        runCurrent()

        controller.triggerManualRescue("tr_timeout")
        runCurrent()
        assertTrue(controller.uiState.value.cueSlot is CueSlotState.Loading)

        now += 5_000L
        advanceTimeBy(300L)
        runCurrent()
        assertEquals(CueSlotState.Idle, controller.uiState.value.cueSlot)

        controller.endSession()
        runCurrent()
    }

    @Test
    fun `P1-03 crash recovery restores persisted SellerProfile and prior utterance timeline offset`() = runTest {
        val repo = SellerProfileRepository(db.sellerProfileDao())
        val savedProfile = repo.save(SellerProfile(ownerName = "FounderX", productSummary = "Enterprise"))
        db.sessionDao().upsert(
            SessionEntity("sess_rec_1", "Old", SessionStatus.ACTIVE.name, PauseReason.NONE.name, 1000L, contextVersion = 4),
        )
        db.utteranceDao().upsert(
            UtteranceEntity("utt_old", "sess_rec_1", "历史句", "OWNER", 0.9f, 0L, 60_000L, true),
        )
        val gateway = SpyV2Gateway()
        val controller = SessionController(
            audioSource = FakeAudio(),
            gatewayClient = gateway,
            sessionDao = db.sessionDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            sellerProfileRepository = repo,
            tickIntervalMs = 0L,
        )
        assertEquals("sess_rec_1", controller.recoverOrphanedActiveSessions())
        assertTrue(controller.resumeManual(this))
        advanceUntilIdle()

        assertEquals(savedProfile.ownerName, gateway.connectedProfiles.single().ownerName)
        gateway.ch?.trySend(GatewayEvent.UtteranceReceived("utt_new", "新句", 0L, 1500L, isFinal = true))
        advanceUntilIdle()

        val allUtts = db.utteranceDao().listForSession("sess_rec_1")
        val newUtt = allUtts.first { it.utteranceId == "utt_new" }
        assertTrue("Expected resumed utterance startMs >= 60000, got ${newUtt.startMs}", newUtt.startMs >= 60_000L)

        controller.endSession()
        advanceUntilIdle()
    }

    @Test
    fun `P1-06 incremental transmitted PCM is immediately available for mid-span speaker attribution`() = runTest {
        val audio = FakeAudio()
        val gateway = SpyV2Gateway().apply { autoAck = true }
        val repo = SellerProfileRepository(db.sellerProfileDao())
        val shadow = ShadowModeCoordinator(db.shadowLogDao(), db.utteranceDao(), repo)
        val controller = SessionController(
            audioSource = audio,
            gatewayClient = gateway,
            sessionDao = db.sessionDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            sellerProfileRepository = repo,
            vadSegmenter = VadSegmenter(
                detector = RmsEnergySpeechDetector(normalizationFloor = 1000f),
                config = VadConfig(speechThreshold = 0.5f, preSpeechFrames = 0, postSpeechFrames = 10, streamEmitChunkFrames = 2),
            ),
            tickIntervalMs = 0L,
            onSpeechSegmentCaptured = { _, seg -> shadow.recordSpeechSegment(seg) },
        )
        controller.startSession(this, "sess_p1_06")
        advanceUntilIdle()

        // Continuous speech without ending VAD span (no silence yet)
        val loud = ByteArray(1024) { if (it % 2 == 1) 0x40 else 0x00 }
        for (i in 0 until 10) {
            audio.frames.emit(AudioFrame(loud, 1000L + i * 32L))
        }
        advanceUntilIdle()

        // Mid-span PCM slice must already be present BEFORE SpeechEvent.Ended!
        val slice = shadow.extractExactUtterancePcm(0L, 200L)
        assertTrue(slice != null && slice.isNotEmpty())

        controller.endSession()
        advanceUntilIdle()
    }

    @Test
    fun `P0-12 and P1-11 cascade deletion purges cross-timezone daily snapshots and recovers RUNNING review jobs`() = runTest {
        val profileRepo = SellerProfileRepository(db.sellerProfileDao())
        val reviewRepo = SellerReviewRepository(db.sessionReviewDao(), db.utteranceDao(), db.cueDao(), profileRepo)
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

        // 2026-12-11 00:30 Asia/Taipei == 2026-12-10 16:30 UTC
        val taipei = ZoneId.of("Asia/Taipei")
        val utc = ZoneId.of("UTC")
        val startMs = LocalDate.of(2026, 12, 11).atTime(0, 30).atZone(taipei).toInstant().toEpochMilli()
        db.sessionDao().upsert(SessionEntity("s_tz", "TZ Session", "ENDED", "NONE", startMs, startMs + 5000))
        db.utteranceDao().upsert(UtteranceEntity("u_tz", "s_tz", "我明天发你报价单", "OWNER", 0.9f, 0, 2000, true))

        // P1-11: Startup reclamation recovers stranded RUNNING jobs without stealing live jobs
        db.reviewJobDao().upsert(ReviewJobEntity("rjob_s_tz", "s_tz", 1, status = "RUNNING", updatedAtMs = startMs))
        assertEquals(0, memRepo.processPendingReviewJobs(reviewRepo, gatewayApi = null, nowMs = startMs + 5_000))
        assertEquals(1, memRepo.reclaimInterruptedJobsOnStartup(nowMs = startMs + 8_000))
        val processed = memRepo.processPendingReviewJobs(reviewRepo, gatewayApi = null, nowMs = startMs + 10_000)
        assertEquals(1, processed)
        assertEquals("SUCCEEDED", db.reviewJobDao().getBySessionId("s_tz")?.status)

        // Generate DailyReview in Taipei (2026-12-11)
        val snapTaipei = memRepo.generateOrLoadDailyReview(LocalDate.of(2026, 12, 11), taipei, nowMs = startMs + 20_000)
        assertEquals(listOf("s_tz"), snapTaipei.sessionIds)

        // P0-12: Delete using UTC -> MUST STILL purge the Taipei 2026-12-11 DailyReview snapshot!
        memRepo.deleteSessionCascade("s_tz", zoneId = utc, nowMs = startMs + 30_000)
        val afterTaipei = db.dailyReviewDao().getByDate("2026-12-11")
        assertTrue(afterTaipei == null || !afterTaipei.sessionIdsJson.contains("s_tz"))
    }
}
