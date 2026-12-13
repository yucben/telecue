package com.telecue.app.data.db

import android.content.Context
import androidx.room.Database
import androidx.room.Room
import androidx.room.RoomDatabase
import androidx.room.migration.Migration
import androidx.sqlite.db.SupportSQLiteDatabase

@Database(
    entities = [
        SessionEntity::class,
        UtteranceEntity::class,
        CueEntity::class,
        SellerProfileEntity::class,
        ShadowLogEntity::class,
        SessionReviewEntity::class,
        ReviewJobEntity::class,
        CommitmentLedgerEntity::class,
        MemoryFactEntity::class,
        DailyReviewEntity::class,
    ],
    version = 5,
    exportSchema = false,
)
abstract class TelecueDatabase : RoomDatabase() {
    abstract fun sessionDao(): SessionDao
    abstract fun utteranceDao(): UtteranceDao
    abstract fun cueDao(): CueDao
    abstract fun sellerProfileDao(): SellerProfileDao
    abstract fun shadowLogDao(): ShadowLogDao
    abstract fun sessionReviewDao(): SessionReviewDao
    abstract fun reviewJobDao(): ReviewJobDao
    abstract fun commitmentLedgerDao(): CommitmentLedgerDao
    abstract fun memoryFactDao(): MemoryFactDao
    abstract fun dailyReviewDao(): DailyReviewDao

    companion object {
        val MIGRATION_1_2: Migration = object : Migration(1, 2) {
            override fun migrate(db: SupportSQLiteDatabase) {
                db.execSQL("ALTER TABLE sessions ADD COLUMN deliveryStatus TEXT NOT NULL DEFAULT 'COMPLETE'")
                db.execSQL("ALTER TABLE sessions ADD COLUMN lastCapturedSeq INTEGER NOT NULL DEFAULT 0")
                db.execSQL("ALTER TABLE sessions ADD COLUMN lastAckedSeq INTEGER NOT NULL DEFAULT 0")
                db.execSQL("ALTER TABLE sessions ADD COLUMN missingAudioMs INTEGER NOT NULL DEFAULT 0")
                db.execSQL("ALTER TABLE sessions ADD COLUMN finalizationReason TEXT NOT NULL DEFAULT ''")
            }
        }

        val MIGRATION_2_3: Migration = object : Migration(2, 3) {
            override fun migrate(db: SupportSQLiteDatabase) {
                db.execSQL("ALTER TABLE seller_profiles ADD COLUMN profileRevision INTEGER NOT NULL DEFAULT 1")
                db.execSQL("ALTER TABLE seller_profiles ADD COLUMN commercialFactsJson TEXT NOT NULL DEFAULT '[]'")
            }
        }

        val MIGRATION_3_4: Migration = object : Migration(3, 4) {
            override fun migrate(db: SupportSQLiteDatabase) {
                db.execSQL(
                    """
                    CREATE TABLE IF NOT EXISTS review_jobs (
                        jobId TEXT NOT NULL PRIMARY KEY,
                        sessionId TEXT NOT NULL,
                        inputRevision INTEGER NOT NULL DEFAULT 1,
                        status TEXT NOT NULL DEFAULT 'PENDING',
                        retryCount INTEGER NOT NULL DEFAULT 0,
                        updatedAtMs INTEGER NOT NULL DEFAULT 0
                    )
                    """.trimIndent(),
                )
                db.execSQL("CREATE INDEX IF NOT EXISTS index_review_jobs_sessionId ON review_jobs(sessionId)")
                db.execSQL("CREATE INDEX IF NOT EXISTS index_review_jobs_status ON review_jobs(status)")
                db.execSQL(
                    """
                    CREATE TABLE IF NOT EXISTS commitments_ledger (
                        commitmentId TEXT NOT NULL PRIMARY KEY,
                        sessionId TEXT NOT NULL,
                        scopeId TEXT NOT NULL DEFAULT 'default',
                        sourceUtteranceId TEXT NOT NULL,
                        sourceQuote TEXT NOT NULL,
                        summary TEXT NOT NULL,
                        approvalStatus TEXT NOT NULL DEFAULT 'UNCONFIRMED',
                        lifecycleStatus TEXT NOT NULL DEFAULT 'OPEN',
                        dueAtMs INTEGER,
                        updatedAtMs INTEGER NOT NULL DEFAULT 0
                    )
                    """.trimIndent(),
                )
                db.execSQL("CREATE INDEX IF NOT EXISTS index_commitments_ledger_sessionId ON commitments_ledger(sessionId)")
                db.execSQL("CREATE INDEX IF NOT EXISTS index_commitments_ledger_approvalStatus ON commitments_ledger(approvalStatus)")
                db.execSQL("CREATE INDEX IF NOT EXISTS index_commitments_ledger_scopeId ON commitments_ledger(scopeId)")
                db.execSQL(
                    """
                    CREATE TABLE IF NOT EXISTS memory_facts (
                        factId TEXT NOT NULL PRIMARY KEY,
                        sessionId TEXT NOT NULL,
                        scopeId TEXT NOT NULL DEFAULT 'default',
                        summary TEXT NOT NULL,
                        trustLevel TEXT NOT NULL DEFAULT 'session_memory',
                        sourceRefsJson TEXT NOT NULL DEFAULT '[]',
                        validUntilMs INTEGER,
                        ownerApproved INTEGER NOT NULL DEFAULT 0,
                        createdAtMs INTEGER NOT NULL DEFAULT 0
                    )
                    """.trimIndent(),
                )
                db.execSQL("CREATE INDEX IF NOT EXISTS index_memory_facts_sessionId ON memory_facts(sessionId)")
                db.execSQL("CREATE INDEX IF NOT EXISTS index_memory_facts_scopeId ON memory_facts(scopeId)")
                db.execSQL(
                    """
                    CREATE TABLE IF NOT EXISTS daily_reviews (
                        localDate TEXT NOT NULL PRIMARY KEY,
                        zoneId TEXT NOT NULL,
                        inputHash TEXT NOT NULL,
                        revision INTEGER NOT NULL DEFAULT 1,
                        sessionIdsJson TEXT NOT NULL DEFAULT '[]',
                        newKnowledgeJson TEXT NOT NULL DEFAULT '[]',
                        requirementGapsJson TEXT NOT NULL DEFAULT '[]',
                        commitmentsJson TEXT NOT NULL DEFAULT '[]',
                        upgradesJson TEXT NOT NULL DEFAULT '[]',
                        updatedAtMs INTEGER NOT NULL DEFAULT 0
                    )
                    """.trimIndent(),
                )
            }
        }

        val MIGRATION_4_5: Migration = object : Migration(4, 5) {
            override fun migrate(db: SupportSQLiteDatabase) {
                db.execSQL("ALTER TABLE sessions ADD COLUMN topicEpoch INTEGER NOT NULL DEFAULT 1")
                db.execSQL("ALTER TABLE utterances ADD COLUMN track TEXT NOT NULL DEFAULT 'mic'")
                db.execSQL("ALTER TABLE utterances ADD COLUMN captureWallMs INTEGER NOT NULL DEFAULT 0")
                db.execSQL("ALTER TABLE utterances ADD COLUMN topicEpoch INTEGER NOT NULL DEFAULT 1")
            }
        }

        fun build(context: Context): TelecueDatabase =
            Room.databaseBuilder(
                context.applicationContext,
                TelecueDatabase::class.java,
                "telecue.db",
            )
                .addMigrations(MIGRATION_1_2, MIGRATION_2_3, MIGRATION_3_4, MIGRATION_4_5)
                .build()
    }
}
