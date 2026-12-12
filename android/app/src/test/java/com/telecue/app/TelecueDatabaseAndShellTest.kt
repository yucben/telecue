package com.telecue.app

import androidx.room.Room
import androidx.test.core.app.ApplicationProvider
import com.telecue.app.data.SellerProfileRepository
import com.telecue.app.data.db.CueEntity
import com.telecue.app.data.db.SessionEntity
import com.telecue.app.data.db.TelecueDatabase
import com.telecue.app.data.db.UtteranceEntity
import com.telecue.app.domain.PauseReason
import com.telecue.app.domain.SellerProfile
import com.telecue.app.domain.SessionLifecycleReducer
import com.telecue.app.domain.SessionStatus
import kotlinx.coroutines.test.runTest
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner

@RunWith(RobolectricTestRunner::class)
class TelecueDatabaseAndShellTest {
    private lateinit var db: TelecueDatabase

    @Before
    fun setUp() {
        db = Room.inMemoryDatabaseBuilder(
            ApplicationProvider.getApplicationContext(),
            TelecueDatabase::class.java,
        ).allowMainThreadQueries().build()
    }

    @After
    fun tearDown() {
        db.close()
    }

    @Test
    fun sessionLifecycleSeparatesManualPauseFromSystemInterruption() {
        val active = SessionLifecycleReducer.start("sess_1", nowMs = 1000L)
        assertEquals(SessionStatus.ACTIVE, active.status)
        assertEquals(PauseReason.NONE, active.pauseReason)

        val manualPaused = SessionLifecycleReducer.pauseManual(active)
        assertEquals(SessionStatus.PAUSED, manualPaused.status)
        assertEquals(PauseReason.OWNER_MANUAL, manualPaused.pauseReason)

        val resumed = SessionLifecycleReducer.resumeManual(manualPaused)
        assertEquals(SessionStatus.ACTIVE, resumed.status)

        val interrupted = SessionLifecycleReducer.pauseSystemInterrupted(resumed)
        assertEquals(SessionStatus.PAUSED, interrupted.status)
        assertEquals(PauseReason.SYSTEM_INTERRUPTED, interrupted.pauseReason)
        assertTrue(statusBanner(interrupted).contains("请手动恢复"))

        val ended = SessionLifecycleReducer.end(interrupted)
        assertEquals(SessionStatus.ENDED, ended.status)
    }

    @Test
    fun roomPersistsSessionUtteranceCueAndSellerProfileGuardrails() = runTest {
        db.sessionDao().upsert(
            SessionEntity(
                sessionId = "sess_db_1",
                title = "外贸客户交流",
                status = SessionStatus.ACTIVE.name,
                pauseReason = PauseReason.NONE.name,
                startedAtMs = 1700000000000L,
            ),
        )
        db.utteranceDao().upsert(
            UtteranceEntity(
                utteranceId = "utt_1",
                sessionId = "sess_db_1",
                text = "客户询问交期",
                speakerRole = "INTERLOCUTOR",
                startMs = 0L,
                endMs = 1800L,
            ),
        )
        db.cueDao().upsert(
            CueEntity(
                cueId = "cue_1",
                sessionId = "sess_db_1",
                traceId = "tr_1",
                triggerUtteranceId = "utt_1",
                topicKey = "delivery_timeline",
                category = "REQUIREMENT_PROBE",
                priority = 85,
                contextVersion = 1,
                expiresAtMs = 1700000015000L,
                line1 = "先确认上线里程碑，不承诺无评估加急",
                createdAtMs = 1700000002000L,
            ),
        )
        db.cueDao().setBookmarked("cue_1", true)
        db.cueDao().setFeedback("cue_1", "UP")

        val profileRepo = SellerProfileRepository(db.sellerProfileDao())
        profileRepo.save(
            SellerProfile(
                ownerName = "Alex",
                productSummary = "Telecue",
                capabilities = listOf("实时提词"),
                pricingBoundaries = listOf("最低9折"),
                deliveryBoundaries = listOf("标准2周"),
            ),
            nowMs = 1700000003000L,
        )

        val loadedSession = db.sessionDao().getById("sess_db_1")
        assertEquals("ACTIVE", loadedSession?.status)
        val utterances = db.utteranceDao().listForSession("sess_db_1")
        assertEquals(1, utterances.size)
        val cues = db.cueDao().listForSession("sess_db_1")
        assertEquals(1, cues.size)
        assertTrue(cues.first().bookmarked)
        assertEquals("UP", cues.first().feedback)

        val loadedProfile = profileRepo.loadOrDefault()
        assertEquals("Alex", loadedProfile.ownerName)
        assertEquals(listOf("最低9折"), loadedProfile.pricingBoundaries)
        assertEquals(listOf("标准2周"), loadedProfile.deliveryBoundaries)
    }
}
