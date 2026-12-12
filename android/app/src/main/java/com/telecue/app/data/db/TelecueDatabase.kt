package com.telecue.app.data.db

import android.content.Context
import androidx.room.Database
import androidx.room.Room
import androidx.room.RoomDatabase

@Database(
    entities = [
        SessionEntity::class,
        UtteranceEntity::class,
        CueEntity::class,
        SellerProfileEntity::class,
        ShadowLogEntity::class,
        SessionReviewEntity::class,
    ],
    version = 1,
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
        fun build(context: Context): TelecueDatabase =
            Room.databaseBuilder(
                context.applicationContext,
                TelecueDatabase::class.java,
                "telecue.db",
            ).build()
    }
}
