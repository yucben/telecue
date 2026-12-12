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
}

@Dao
interface UtteranceDao {
    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun upsert(utterance: UtteranceEntity)

    @Query("SELECT * FROM utterances WHERE sessionId = :sessionId ORDER BY startMs ASC")
    suspend fun listForSession(sessionId: String): List<UtteranceEntity>

    @Query("UPDATE utterances SET speakerRole = :speakerRole, voiceprintConfidence = :confidence WHERE utteranceId = :utteranceId")
    suspend fun updateAttribution(utteranceId: String, speakerRole: String, confidence: Float)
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
}

@Dao
interface SessionReviewDao {
    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun upsert(review: SessionReviewEntity)

    @Query("SELECT * FROM session_reviews WHERE sessionId = :sessionId LIMIT 1")
    suspend fun getBySessionId(sessionId: String): SessionReviewEntity?
}
