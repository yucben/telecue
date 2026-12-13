package com.telecue.app.data.db

import androidx.room.Dao
import androidx.room.Insert
import androidx.room.OnConflictStrategy
import androidx.room.Query
import kotlinx.coroutines.flow.Flow

@Dao
interface SessionDao {
    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun upsert(session: SessionEntity)

    @Query("SELECT * FROM sessions WHERE sessionId = :sessionId LIMIT 1")
    suspend fun getById(sessionId: String): SessionEntity?

    @Query("SELECT * FROM sessions ORDER BY startedAtMs DESC")
    fun observeAll(): Flow<List<SessionEntity>>

    @Query("SELECT * FROM sessions WHERE status = :status ORDER BY startedAtMs DESC")
    suspend fun listByStatus(status: String): List<SessionEntity>

    @Query("SELECT * FROM sessions WHERE startedAtMs >= :startMs AND startedAtMs < :endMs ORDER BY startedAtMs ASC")
    suspend fun listInTimeRange(startMs: Long, endMs: Long): List<SessionEntity>

    @Query("DELETE FROM sessions WHERE sessionId = :sessionId")
    suspend fun deleteById(sessionId: String)
}

@Dao
interface UtteranceDao {
    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun upsert(utterance: UtteranceEntity)

    @Query(
        "SELECT * FROM utterances WHERE sessionId = :sessionId " +
            "ORDER BY CASE WHEN captureWallMs > 0 THEN captureWallMs ELSE startMs END ASC, startMs ASC",
    )
    suspend fun listForSession(sessionId: String): List<UtteranceEntity>

    @Query("UPDATE utterances SET speakerRole = :speakerRole, voiceprintConfidence = :confidence WHERE utteranceId = :utteranceId")
    suspend fun updateAttribution(utteranceId: String, speakerRole: String, confidence: Float)

    @Query("DELETE FROM utterances WHERE sessionId = :sessionId")
    suspend fun deleteForSession(sessionId: String)
}

@Dao
interface CueDao {
    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun upsert(cue: CueEntity)

    @Query("SELECT * FROM cues WHERE sessionId = :sessionId ORDER BY createdAtMs DESC")
    suspend fun listForSession(sessionId: String): List<CueEntity>

    @Query("SELECT * FROM cues WHERE sessionId = :sessionId AND dismissed = 1 AND dismissedReviewed = 0 ORDER BY createdAtMs DESC")
    suspend fun listUnreviewedDismissed(sessionId: String): List<CueEntity>

    @Query("UPDATE cues SET bookmarked = :bookmarked WHERE cueId = :cueId")
    suspend fun setBookmarked(cueId: String, bookmarked: Boolean)

    @Query("UPDATE cues SET feedback = :feedback WHERE cueId = :cueId")
    suspend fun setFeedback(cueId: String, feedback: String)

    @Query("UPDATE cues SET dismissed = 1, dismissReason = :reason WHERE cueId = :cueId")
    suspend fun markDismissed(cueId: String, reason: String)

    @Query("UPDATE cues SET dismissedReviewed = 1 WHERE cueId = :cueId")
    suspend fun markDismissedReviewed(cueId: String)

    @Query("UPDATE cues SET uiRenderedMs = :renderedAtMs WHERE cueId = :cueId AND uiRenderedMs IS NULL")
    suspend fun markUiRendered(cueId: String, renderedAtMs: Long)

    @Query("DELETE FROM cues WHERE sessionId = :sessionId")
    suspend fun deleteForSession(sessionId: String)
}

@Dao
interface SellerProfileDao {
    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun upsert(profile: SellerProfileEntity)

    @Query("SELECT * FROM seller_profiles WHERE profileId = 'default' LIMIT 1")
    suspend fun getDefault(): SellerProfileEntity?
}

@Dao
interface ShadowLogDao {
    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun insert(log: ShadowLogEntity): Long

    @Query("SELECT * FROM shadow_logs WHERE sessionId = :sessionId ORDER BY createdAtMs ASC")
    suspend fun listForSession(sessionId: String): List<ShadowLogEntity>

    @Query("DELETE FROM shadow_logs WHERE sessionId = :sessionId")
    suspend fun deleteForSession(sessionId: String)
}

@Dao
interface SessionReviewDao {
    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun upsert(review: SessionReviewEntity)

    @Query("SELECT * FROM session_reviews WHERE sessionId = :sessionId LIMIT 1")
    suspend fun getBySessionId(sessionId: String): SessionReviewEntity?

    @Query("DELETE FROM session_reviews WHERE sessionId = :sessionId")
    suspend fun deleteBySessionId(sessionId: String)
}

@Dao
interface ReviewJobDao {
    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun upsert(job: ReviewJobEntity)

    @Query("SELECT * FROM review_jobs WHERE status IN ('PENDING', 'FAILED') ORDER BY updatedAtMs ASC")
    suspend fun listPendingOrFailed(): List<ReviewJobEntity>

    @Query("UPDATE review_jobs SET status = 'PENDING', updatedAtMs = :nowMs WHERE status = 'RUNNING'")
    suspend fun reclaimInterruptedRunningJobs(nowMs: Long): Int

    @Query(
        "UPDATE review_jobs SET status = 'RUNNING', updatedAtMs = :nowMs " +
            "WHERE jobId = :jobId AND inputRevision = :expectedRevision AND status IN ('PENDING', 'FAILED')",
    )
    suspend fun claimJob(jobId: String, expectedRevision: Int, nowMs: Long): Int

    @Query(
        "UPDATE review_jobs SET status = :newStatus, retryCount = :retryCount, updatedAtMs = :nowMs " +
            "WHERE jobId = :jobId AND inputRevision = :expectedRevision AND status = 'RUNNING'",
    )
    suspend fun finishClaimedJobIfRevisionMatches(
        jobId: String,
        expectedRevision: Int,
        newStatus: String,
        retryCount: Int,
        nowMs: Long,
    ): Int

    @Query("SELECT * FROM review_jobs WHERE sessionId = :sessionId LIMIT 1")
    suspend fun getBySessionId(sessionId: String): ReviewJobEntity?

    @Query("DELETE FROM review_jobs WHERE sessionId = :sessionId")
    suspend fun deleteForSession(sessionId: String)
}

@Dao
interface CommitmentLedgerDao {
    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun upsert(entry: CommitmentLedgerEntity)

    @Query("SELECT * FROM commitments_ledger WHERE commitmentId = :commitmentId LIMIT 1")
    suspend fun getById(commitmentId: String): CommitmentLedgerEntity?

    @Query("SELECT * FROM commitments_ledger WHERE sessionId = :sessionId ORDER BY updatedAtMs DESC")
    suspend fun listForSession(sessionId: String): List<CommitmentLedgerEntity>

    @Query("SELECT * FROM commitments_ledger WHERE approvalStatus = :status ORDER BY updatedAtMs DESC")
    suspend fun listByApprovalStatus(status: String): List<CommitmentLedgerEntity>

    @Query("SELECT * FROM commitments_ledger WHERE sessionId IN (:sessionIds) ORDER BY updatedAtMs DESC")
    suspend fun listForSessions(sessionIds: List<String>): List<CommitmentLedgerEntity>

    @Query("DELETE FROM commitments_ledger WHERE sessionId = :sessionId")
    suspend fun deleteForSession(sessionId: String)
}

@Dao
interface MemoryFactDao {
    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun upsert(fact: MemoryFactEntity)

    @Query("SELECT * FROM memory_facts WHERE factId = :factId LIMIT 1")
    suspend fun getById(factId: String): MemoryFactEntity?

    @Query("SELECT * FROM memory_facts WHERE scopeId = :scopeId ORDER BY createdAtMs DESC")
    suspend fun listForScope(scopeId: String): List<MemoryFactEntity>

    @Query("SELECT * FROM memory_facts WHERE scopeId = :scopeId ORDER BY createdAtMs DESC LIMIT 50")
    fun observeForScope(scopeId: String): Flow<List<MemoryFactEntity>>

    @Query(
        "SELECT * FROM memory_facts WHERE scopeId IN ('second_brain', 'knowledge_note') " +
            "ORDER BY createdAtMs DESC LIMIT 80",
    )
    fun observeSecondBrainFeed(): Flow<List<MemoryFactEntity>>

    @Query(
        "SELECT * FROM memory_facts WHERE scopeId IN ('second_brain', 'knowledge_note') " +
            "ORDER BY createdAtMs DESC LIMIT 80",
    )
    suspend fun listSecondBrainFeed(): List<MemoryFactEntity>

    @Query("SELECT * FROM memory_facts WHERE sessionId = :sessionId ORDER BY createdAtMs DESC")
    suspend fun listForSession(sessionId: String): List<MemoryFactEntity>

    @Query("DELETE FROM memory_facts WHERE factId = :factId")
    suspend fun deleteById(factId: String)

    @Query("DELETE FROM memory_facts WHERE scopeId IN ('second_brain', 'synced_insight_card') OR factId LIKE 'mem_%'")
    suspend fun deleteAllSecondBrainFacts()

    @Query("DELETE FROM memory_facts WHERE sessionId = :sessionId")
    suspend fun deleteForSession(sessionId: String)
}

@Dao
interface DailyReviewDao {
    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun upsert(review: DailyReviewEntity)

    @Query("SELECT * FROM daily_reviews WHERE localDate = :localDate LIMIT 1")
    suspend fun getByDate(localDate: String): DailyReviewEntity?

    @Query("SELECT * FROM daily_reviews ORDER BY localDate DESC")
    suspend fun listAll(): List<DailyReviewEntity>

    @Query("DELETE FROM daily_reviews WHERE localDate = :localDate")
    suspend fun deleteByDate(localDate: String)
}
