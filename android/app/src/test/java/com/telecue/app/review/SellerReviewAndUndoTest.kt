package com.telecue.app.review

import androidx.room.Room
import androidx.test.core.app.ApplicationProvider
import com.telecue.app.data.SellerProfileRepository
import com.telecue.app.data.db.CueEntity
import com.telecue.app.data.db.TelecueDatabase
import com.telecue.app.data.db.UtteranceEntity
import com.telecue.app.domain.CommitmentStatus
import com.telecue.app.domain.SellerProfile
import kotlinx.coroutines.test.runTest
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner

@RunWith(RobolectricTestRunner::class)
class SellerReviewAndUndoTest {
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

    @Test
    fun offlineReviewCommitmentDecisionsDismissedApprovalUndoAndMarkdownExport() = runTest {
        val profileRepo = SellerProfileRepository(db.sellerProfileDao())
        profileRepo.save(
            SellerProfile(
                ownerName = "Alex",
                knownTopics = listOf("saas_billing"),
                pricingBoundaries = listOf("年付最低9折"),
            ),
        )

        db.utteranceDao().upsert(
            UtteranceEntity(
                utteranceId = "utt_commit_1",
                sessionId = "sess_rev",
                text = "周五前我把报价和演示视频发你",
                speakerRole = "OWNER",
                startMs = 1000L,
                endMs = 3500L,
            ),
        )
        db.cueDao().upsert(
            CueEntity(
                cueId = "cue_dismissed_1",
                sessionId = "sess_rev",
                traceId = "tr_d1",
                triggerUtteranceId = "utt_commit_1",
                topicKey = "basic_oauth",
                category = "CONCEPT_DECODE",
                priority = 60,
                contextVersion = 1,
                expiresAtMs = 99_000L,
                line1 = "OAuth2 授权码流程简介",
                dismissed = true,
                dismissReason = "already_known",
                dismissedReviewed = false,
            ),
        )

        val repo = SellerReviewRepository(
            reviewDao = db.sessionReviewDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            profileRepository = profileRepo,
            clockMs = { 70_000L },
        )

        // 1. Offline load produces deterministic Seller review with unconfirmed commitment
        val offlineReview = repo.loadOfflineOrRefresh("sess_rev", onlineApi = null)
        assertEquals("offline_local_fallback", offlineReview.channel)
        assertEquals(1, offlineReview.commitmentCandidates.size)
        val cm = offlineReview.commitmentCandidates.single()
        assertEquals(CommitmentStatus.UNCONFIRMED, cm.status)

        // 2. Owner confirms commitment -> persisted in Room & reflected in Markdown export
        val confirmedReview = repo.updateCommitmentStatus("sess_rev", cm.commitmentId, CommitmentStatus.CONFIRMED)!!
        val md = renderSellerReviewMarkdown(confirmedReview, sessionTitle = "外贸复盘")
        assertTrue(md.contains("# Telecue Seller Review: 外贸复盘"))
        assertTrue(md.contains("[x] Confirmed"))
        assertTrue(md.contains("周五前我把报价和演示视频发你"))

        // 3. Dismissed Cue appears in review queue; approving updates SellerProfile and targeted undo restores without clobbering manual edits
        val queue = repo.listUnreviewedDismissedCues("sess_rev")
        assertEquals(1, queue.size)
        assertFalse(profileRepo.loadOrDefault().knownTopics.contains("basic_oauth"))

        val addedTopic = repo.approveDismissedCueIntoProfile("cue_dismissed_1", "basic_oauth")
        assertEquals("basic_oauth", addedTopic)
        assertTrue(profileRepo.loadOrDefault().knownTopics.contains("basic_oauth"))
        assertTrue(repo.listUnreviewedDismissedCues("sess_rev").isEmpty())

        // Simulate unrelated manual profile edit before pressing undo
        val manualEdit = profileRepo.loadOrDefault().copy(ownerName = "Alex Edited")
        profileRepo.save(manualEdit)

        repo.undoApprovedTopic(addedTopic!!)
        val afterUndo = profileRepo.loadOrDefault()
        assertFalse(afterUndo.knownTopics.contains("basic_oauth"))
        assertEquals(listOf("saas_billing"), afterUndo.knownTopics)
        assertEquals("Alex Edited", afterUndo.ownerName)
    }
}
