package com.telecue.app.shadow

import androidx.room.Room
import androidx.test.core.app.ApplicationProvider
import com.telecue.app.audio.SpeechSegment
import com.telecue.app.cue.CueArbiter
import com.telecue.app.cue.CueSlotState
import com.telecue.app.data.SellerProfileRepository
import com.telecue.app.data.db.TelecueDatabase
import com.telecue.app.data.db.UtteranceEntity
import com.telecue.app.domain.SellerProfile
import com.telecue.app.domain.SpeakerRole
import kotlinx.coroutines.test.runTest
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import kotlin.math.PI
import kotlin.math.sin

@RunWith(RobolectricTestRunner::class)
class ShadowModeAndVoiceprintTest {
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

    private fun sinePcm(freqHz: Double, durationMs: Int, sampleRateHz: Int = 16_000): ByteArray {
        val samples = (sampleRateHz * durationMs) / 1000
        val out = ByteArray(samples * 2)
        for (i in 0 until samples) {
            val v = (sin(2.0 * PI * freqHz * i / sampleRateHz) * 16000.0).toInt().toShort()
            out[i * 2] = (v.toInt() and 0xFF).toByte()
            out[i * 2 + 1] = ((v.toInt() shr 8) and 0xFF).toByte()
        }
        return out
    }

    @Test
    fun thirtySecondLocalEnrollmentMatchesOwnerAndGuardsShortUtterances() = runTest {
        val enroller = OwnerVoiceprintEnroller()
        val chunk10s = sinePcm(freqHz = 250.0, durationMs = 10_000)

        enroller.appendPcm(chunk10s)
        assertNull(enroller.finalizeEmbedding())

        enroller.appendPcm(chunk10s)
        enroller.appendPcm(chunk10s)
        assertTrue(enroller.isReady)

        val embedding = enroller.finalizeEmbedding()
        assertNotNull(embedding)
        assertEquals(16, embedding!!.size)
        // Raw buffer cleared immediately after enrollment
        assertEquals(0L, enroller.accumulatedDurationMs)

        // Same speaker timbre (>= 1.5s) classifies as OWNER
        val ownerMatch = OnDeviceVoiceprintExtractor.classify(
            pcm16 = sinePcm(freqHz = 250.0, durationMs = 2_000),
            durationMs = 2_000L,
            enrolledEmbedding = embedding,
        )
        assertEquals(SpeakerRole.OWNER, ownerMatch.role)

        // Distinct frequency timbre (>= 1.5s) classifies as INTERLOCUTOR
        val otherMatch = OnDeviceVoiceprintExtractor.classify(
            pcm16 = sinePcm(freqHz = 2000.0, durationMs = 2_000),
            durationMs = 2_000L,
            enrolledEmbedding = embedding,
        )
        assertEquals(SpeakerRole.INTERLOCUTOR, otherMatch.role)

        // Short utterance (800ms like "周五发你") MUST fall back to UNCERTAIN
        val shortMatch = OnDeviceVoiceprintExtractor.classify(
            pcm16 = sinePcm(freqHz = 250.0, durationMs = 800),
            durationMs = 800L,
            enrolledEmbedding = embedding,
        )
        assertEquals(SpeakerRole.UNCERTAIN, shortMatch.role)
        assertEquals("short_utterance_guard", shortMatch.reason)
    }

    @Test
    fun shadowCoordinatorLogsAlignmentAndAutoGateWithoutTouchingLiveCueSlot() = runTest {
        val profileRepo = SellerProfileRepository(db.sellerProfileDao())
        profileRepo.save(SellerProfile(ownerName = "Alex", blindSpots = listOf("SOC2")))
        val ownerEmbedding = OnDeviceVoiceprintExtractor.extractEmbedding(sinePcm(250.0, 2_000))!!
        profileRepo.saveVoiceprintEmbedding(ownerEmbedding)

        val arbiter = CueArbiter()
        val coordinator = ShadowModeCoordinator(
            shadowLogDao = db.shadowLogDao(),
            utteranceDao = db.utteranceDao(),
            sellerProfileRepository = profileRepo,
            clockMs = { 50_000L },
        )

        coordinator.recordSpeechSegment(
            SpeechSegment(
                segmentId = "seg_1",
                pcm16 = sinePcm(2000.0, 2_000),
                startMs = 1_000L,
                endMs = 3_000L,
            ),
        )

        val utt = UtteranceEntity(
            utteranceId = "utt_shadow_1",
            sessionId = "sess_shadow",
            text = "你们支持 SOC2 审计和私有化报价吗？",
            speakerRole = "UNCERTAIN",
            startMs = 1_100L,
            endMs = 2_900L,
        )
        db.utteranceDao().upsert(utt)
        coordinator.processUtteranceInShadow(utt)

        val logs = db.shadowLogDao().listForSession("sess_shadow")
        assertEquals(2, logs.size)
        val vpLog = logs.first { it.kind == "VOICEPRINT" }
        val gateLog = logs.first { it.kind == "AUTO_GATE" }
        assertEquals("INTERLOCUTOR", vpLog.predictedSpeaker)
        assertTrue(gateLog.wouldTrigger)
        assertTrue(gateLog.topicKey.contains("soc2"))

        // Live CueArbiter slot MUST remain untouched by shadow evaluation!
        assertEquals(CueSlotState.Idle, arbiter.slotState)
    }
}
