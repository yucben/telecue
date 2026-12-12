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
    ],
    version = 2,
    exportSchema = false,
)
abstract class TelecueDatabase : RoomDatabase() {
    abstract fun sessionDao(): SessionDao
    abstract fun utteranceDao(): UtteranceDao
    abstract fun cueDao(): CueDao
    abstract fun sellerProfileDao(): SellerProfileDao
    abstract fun shadowLogDao(): ShadowLogDao
    abstract fun sessionReviewDao(): SessionReviewDao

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

        fun build(context: Context): TelecueDatabase =
            Room.databaseBuilder(
                context.applicationContext,
                TelecueDatabase::class.java,
                "telecue.db",
            )
                .addMigrations(MIGRATION_1_2)
                .build()
    }
}
