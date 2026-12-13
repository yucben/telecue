package com.telecue.app.session

import androidx.room.Room
import androidx.test.core.app.ApplicationProvider
import com.telecue.app.audio.AudioCaptureConfig
import com.telecue.app.audio.AudioFrame
import com.telecue.app.audio.AudioStreamSource
import com.telecue.app.cue.CueSlotState
import com.telecue.app.cue.LiveCue
import com.telecue.app.data.SellerProfileRepository
import com.telecue.app.data.db.TelecueDatabase
import com.telecue.app.domain.CommercialFact
import com.telecue.app.domain.CueCategory
import com.telecue.app.domain.CueSource
import com.telecue.app.domain.SellerProfile
import com.telecue.app.network.GatewayClient
import com.telecue.app.network.GatewayConnectionHandle
import com.telecue.app.network.GatewayEvent
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.receiveAsFlow
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.runTest
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner

@OptIn(ExperimentalCoroutinesApi::class)
@RunWith(RobolectricTestRunner::class)
class U4CommercialFactAndTopicTest {

    private lateinit var db: TelecueDatabase

    private class SilentAudio : AudioStreamSource {
        override val sourceName: String = "silent_u4"
        override fun capture(config: AudioCaptureConfig): Flow<AudioFrame> = MutableSharedFlow()
        override fun stop() {}
    }

    private class RecordingProfileGateway : GatewayClient {
        private var gen = 0L
        var ch: Channel<GatewayEvent>? = null
        val updatedProfiles = mutableListOf<SellerProfile>()
        val updatedContexts = mutableListOf<Int>()

        override suspend fun connect(
            sessionId: String,
            sellerProfile: SellerProfile,
            contextVersion: Int,
        ): GatewayConnectionHandle {
            gen += 1
            val c = Channel<GatewayEvent>(Channel.UNLIMITED)
            ch = c
            c.trySend(GatewayEvent.Connected)
            c.trySend(GatewayEvent.SessionAck(sessionId, contextVersion, protocolVersion = 2))
            return GatewayConnectionHandle(sessionId, gen, c.receiveAsFlow())
        }

        override suspend fun sendAudio(pcm16: ByteArray): Boolean = true
        override suspend fun triggerManualCue(traceId: String, triggerUtteranceId: String?, contextVersion: Int) {}
        override suspend fun updateContextVersion(contextVersion: Int) {
            updatedContexts.add(contextVersion)
        }

        override suspend fun updateSellerProfile(profile: SellerProfile) {
            updatedProfiles.add(profile)
        }

        override suspend fun endSession() {
            ch?.trySend(GatewayEvent.SessionEnded(""))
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
    fun `profile revision increments on save and mid-session update invalidates stale cue`() = runTest {
        val repo = SellerProfileRepository(db.sellerProfileDao())
        val v1 = repo.save(
            SellerProfile(
                ownerName = "Founder",
                commercialFacts = listOf(
                    CommercialFact("f1", "pricing", "¥9900/年", approved = true),
                ),
            ),
            nowMs = 1000L,
        )
        assertEquals(1, v1.profileRevision)
        assertEquals("¥9900/年", repo.loadOrDefault().commercialFacts.single().approvedValue)

        val gateway = RecordingProfileGateway()
        val controller = SessionController(
            audioSource = SilentAudio(),
            gatewayClient = gateway,
            sessionDao = db.sessionDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            sellerProfileRepository = repo,
            clockMs = { 5_000L },
            tickIntervalMs = 0L,
        )
        controller.startSession(this, "sess_u4")
        advanceUntilIdle()

        // Display a Cue at contextVersion 1
        gateway.ch?.trySend(
            GatewayEvent.CueFinal(
                LiveCue(
                    cueId = "cue_v1",
                    traceId = "tr_v1",
                    triggerUtteranceId = "utt_1",
                    topicKey = "pricing",
                    category = CueCategory.BLIND_SPOT_RESCUE,
                    priority = 80,
                    contextVersion = 1,
                    expiresAtMs = 30_000L,
                    line1 = "标准版 ¥9900/年",
                    source = CueSource.MANUAL,
                ),
            ),
        )
        advanceUntilIdle()
        assertTrue(controller.uiState.value.cueSlot is CueSlotState.Showing)

        // Update profile mid-session -> revision becomes 2, Gateway notified, stale Cue cleared!
        val v2 = repo.save(
            v1.copy(pricingBoundaries = listOf("标准版 ¥12900/年，禁止特批折扣")),
            nowMs = 6000L,
        )
        assertEquals(2, v2.profileRevision)
        controller.onSellerProfileUpdated(v2)
        advanceUntilIdle()

        assertEquals(CueSlotState.Idle, controller.uiState.value.cueSlot)
        assertEquals(listOf(2), gateway.updatedContexts)
        assertEquals(2, gateway.updatedProfiles.single().profileRevision)

        controller.endSession()
        advanceUntilIdle()
    }
}
