package com.telecue.app.review

import android.content.Context
import androidx.room.Room
import androidx.test.core.app.ApplicationProvider
import com.telecue.app.data.SecureTokenStore
import com.telecue.app.data.SellerProfileRepository
import com.telecue.app.data.db.MemoryFactEntity
import com.telecue.app.data.db.SessionEntity
import com.telecue.app.data.db.TelecueDatabase
import com.telecue.app.data.db.UtteranceEntity
import com.telecue.app.domain.CommitmentCandidate
import com.telecue.app.domain.CommitmentLifecycle
import com.telecue.app.domain.CommitmentStatus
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
import javax.crypto.spec.SecretKeySpec

@RunWith(RobolectricTestRunner::class)
class U7MemoryDailyReviewAndCryptoTest {

    private lateinit var db: TelecueDatabase
    private lateinit var memoryRepo: DailyMemoryRepository
    private lateinit var reviewRepo: SellerReviewRepository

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
        val profileRepo = SellerProfileRepository(db.sellerProfileDao())
        reviewRepo = SellerReviewRepository(
            reviewDao = db.sessionReviewDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            profileRepository = profileRepo,
        )
        memoryRepo = DailyMemoryRepository(
            sessionDao = db.sessionDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            shadowLogDao = db.shadowLogDao(),
            sessionReviewDao = db.sessionReviewDao(),
            reviewJobDao = db.reviewJobDao(),
            commitmentLedgerDao = db.commitmentLedgerDao(),
            memoryFactDao = db.memoryFactDao(),
            dailyReviewDao = db.dailyReviewDao(),
        )
    }

    @After
    fun tearDown() {
        db.close()
    }

    @Test
    fun `commitment ledger preserves owner decisions, blocks unconfirmed todos, computes overdue, and aggregates daily review`() = runTest {
        val zone = ZoneId.of("Asia/Shanghai")
        val day1 = LocalDate.of(2026, 12, 11)
        val day2 = LocalDate.of(2026, 12, 12)
        val day1Noon = day1.atTime(12, 0).atZone(zone).toInstant().toEpochMilli()
        val day1Evening = day1.atTime(18, 30).atZone(zone).toInstant().toEpochMilli()
        val day2Morning = day2.atTime(9, 0).atZone(zone).toInstant().toEpochMilli()

        db.sessionDao().upsert(SessionEntity("s_d1_a", "D1 A", "ENDED", "NONE", day1Noon, day1Noon + 60_000))
        db.sessionDao().upsert(SessionEntity("s_d1_b", "D1 B", "ENDED", "NONE", day1Evening, day1Evening + 60_000))
        db.sessionDao().upsert(SessionEntity("s_d2_a", "D2 A", "ENDED", "NONE", day2Morning, day2Morning + 60_000))

        db.utteranceDao().upsert(
            UtteranceEntity("u1", "s_d1_a", "我周五把测试方案发给你", "OWNER", 0.9f, 0, 2000, true),
        )
        db.utteranceDao().upsert(
            UtteranceEntity("u2", "s_d1_b", "我们需要支持SOC2合规和报价单", "INTERLOCUTOR", 0.9f, 0, 2000, true),
        )
        db.memoryFactDao().upsert(
            MemoryFactEntity("mf_1", "s_d1_a", "default", "客户关注私有化合规", createdAtMs = day1Noon),
        )

        // Enqueue and process offline-first ReviewJobs
        memoryRepo.enqueueReviewJob("s_d1_a", inputRevision = 1, nowMs = day1Noon)
        memoryRepo.enqueueReviewJob("s_d1_b", inputRevision = 1, nowMs = day1Evening)
        val doneCount = memoryRepo.processPendingReviewJobs(reviewRepo, gatewayApi = null, nowMs = day1Evening)
        assertEquals(2, doneCount)

        // Sync two explicit commitments: confirm one with past dueAtMs, reject one, leave third unconfirmed
        val reviewA = SessionReviewData(
            sessionId = "s_d1_a",
            newKnowledgeAndBlindSpots = listOf("盲区：SOC2 Type II 审计周期"),
            requirementGapsAndNextSteps = listOf("缺口：确认私有化服务器规格"),
            commitmentCandidates = listOf(
                CommitmentCandidate("cm_confirm", "周五发测试方案", "u1", "我周五把测试方案发给你", 0.9f),
                CommitmentCandidate("cm_reject", "口头加急上线", "u1", "我周五把测试方案发给你", 0.7f),
                CommitmentCandidate("cm_pending", "补充价格对比表", "u1", "我周五把测试方案发给你", 0.6f),
            ),
            sellerCommunicationUpgrades = listOf("报价前先锁定验收标准"),
            channel = "local_fallback",
        )
        memoryRepo.syncCommitmentsFromReview("s_d1_a", reviewA, nowMs = day1Noon)
        memoryRepo.confirmCommitment("cm_confirm", dueAtMs = day1Evening, nowMs = day1Noon + 5_000)
        memoryRepo.rejectCommitment("cm_reject", nowMs = day1Noon + 5_000)

        // Unconfirmed candidate MUST NOT enter execution lifecycle or active todos!
        assertNull(memoryRepo.updateConfirmedLifecycle("cm_pending", CommitmentLifecycle.DONE))
        val todos = memoryRepo.listActiveTodos(nowMs = day2Morning)
        assertEquals(1, todos.size)
        assertEquals("cm_confirm", todos.single().commitmentId)
        assertEquals(CommitmentLifecycle.OVERDUE.name, todos.single().effectiveLifecycle)

        // Idempotent re-sync MUST preserve CONFIRMED and REJECTED owner decisions
        memoryRepo.syncCommitmentsFromReview("s_d1_a", reviewA, nowMs = day2Morning)
        assertEquals(CommitmentStatus.CONFIRMED.name, db.commitmentLedgerDao().getById("cm_confirm")?.approvalStatus)
        assertEquals(CommitmentStatus.REJECTED.name, db.commitmentLedgerDao().getById("cm_reject")?.approvalStatus)

        // Daily Review for day1 aggregates ONLY day1 sessions (real calendar time), 100% traceable quotes
        val daily1 = memoryRepo.generateOrLoadDailyReview(day1, zone, nowMs = day2Morning)
        assertEquals(listOf("s_d1_a", "s_d1_b"), daily1.sessionIds)
        assertTrue(daily1.commitments.all { it.sourceUtteranceId.isNotBlank() && it.sourceQuote.isNotBlank() })

        // Cascade delete s_d1_a purges utterances, commitments, memory facts, and updates Daily Review
        memoryRepo.deleteSessionCascade("s_d1_a", zone, nowMs = day2Morning + 1000)
        assertNull(db.sessionDao().getById("s_d1_a"))
        assertTrue(db.utteranceDao().listForSession("s_d1_a").isEmpty())
        assertTrue(db.commitmentLedgerDao().listForSession("s_d1_a").isEmpty())
        assertTrue(db.memoryFactDao().listForSession("s_d1_a").isEmpty())
        val dailyAfterDelete = memoryRepo.generateOrLoadDailyReview(day1, zone, nowMs = day2Morning + 2000)
        assertEquals(listOf("s_d1_b"), dailyAfterDelete.sessionIds)
    }

    @Test
    fun `SecureTokenStore encrypts token at rest and migrates legacy plaintext`() {
        val ctx = ApplicationProvider.getApplicationContext<Context>()
        val prefs = ctx.getSharedPreferences("telecue_crypto_test", Context.MODE_PRIVATE)
        prefs.edit().clear().commit()

        val testKey = SecretKeySpec(ByteArray(32) { (it + 7).toByte() }, "AES")
        // Seed legacy plaintext token
        prefs.edit().putString(SecureTokenStore.LEGACY_PLAINTEXT_KEY, "secret-bearer-token-999").commit()

        val store = SecureTokenStore(prefs, injectedSecretKeyForTests = testKey)
        // First load migrates legacy plaintext -> encrypted and wipes plaintext key
        assertEquals("secret-bearer-token-999", store.loadToken())
        assertNull(prefs.getString(SecureTokenStore.LEGACY_PLAINTEXT_KEY, null))
        val rawEncrypted = prefs.getString(SecureTokenStore.ENCRYPTED_TOKEN_KEY, null)
        assertTrue(!rawEncrypted.isNullOrBlank())
        assertFalse(rawEncrypted!!.contains("secret-bearer-token-999"))

        // Second load decrypts cleanly
        assertEquals("secret-bearer-token-999", store.loadToken())

        // Clearing token wipes encrypted storage
        store.saveToken("")
        assertEquals("", store.loadToken())
        assertNull(prefs.getString(SecureTokenStore.ENCRYPTED_TOKEN_KEY, null))
    }
}
