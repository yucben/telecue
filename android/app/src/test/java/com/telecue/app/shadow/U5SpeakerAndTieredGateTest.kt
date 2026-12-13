package com.telecue.app.shadow

import androidx.room.Room
import androidx.test.core.app.ApplicationProvider
import com.telecue.app.audio.AudioCaptureConfig
import com.telecue.app.audio.AudioFrame
import com.telecue.app.audio.AudioStreamSource
import com.telecue.app.audio.SpeechSegment
import com.telecue.app.data.SellerProfileRepository
import com.telecue.app.data.db.TelecueDatabase
import com.telecue.app.domain.AutoGateMode
import com.telecue.app.domain.SellerProfile
import com.telecue.app.domain.SpeakerDecision
import com.telecue.app.domain.SpeakerObservation
import com.telecue.app.domain.SpeakerRole
import com.telecue.app.network.GatewayClient
import com.telecue.app.network.GatewayConnectionHandle
import com.telecue.app.network.GatewayEvent
import com.telecue.app.session.SessionController
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.receiveAsFlow
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.runTest
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner

@OptIn(ExperimentalCoroutinesApi::class)
@RunWith(RobolectricTestRunner::class)
class U5SpeakerAndTieredGateTest {

    private lateinit var db: TelecueDatabase

    private class SilentAudio : AudioStreamSource {
        override val sourceName: String = "silent_u5"
        override fun capture(config: AudioCaptureConfig): Flow<AudioFrame> = MutableSharedFlow()
        override fun stop() {}
    }

    private class RecordingAutoGateway : GatewayClient {
        private var gen = 0L
        var ch: Channel<GatewayEvent>? = null
        val manualCalls = mutableListOf<String>()
        val autoCalls = mutableListOf<Pair<String, String>>()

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
        override suspend fun triggerManualCue(traceId: String, triggerUtteranceId: String?, contextVersion: Int) {
            manualCalls.add(traceId)
        }

        override suspend fun triggerAutoCue(
            traceId: String,
            triggerUtteranceId: String?,
            contextVersion: Int,
            mode: String,
        ) {
            autoCalls.add(traceId to mode)
        }

        override suspend fun updateContextVersion(contextVersion: Int) {}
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
    fun `extractExactUtterancePcm slices subrange from multi-speaker VAD segment accurately`() {
        val repo = SellerProfileRepository(db.sellerProfileDao())
        val coordinator = ShadowModeCoordinator(
            shadowLogDao = db.shadowLogDao(),
            utteranceDao = db.utteranceDao(),
            sellerProfileRepository = repo,
        )
        // 4-second segment: first 2s filled with 0x11, last 2s filled with 0x22
        val pcm = ByteArray(4000 * 32) { idx -> if (idx < 2000 * 32) 0x11 else 0x22 }
        coordinator.recordSpeechSegment(
            SpeechSegment(
                segmentId = "seg_multi",
                pcm16 = pcm,
                startMs = 0L,
                endMs = 4000L,
                streamStartMs = 0L,
                streamEndMs = 4000L,
            ),
        )

        val secondHalf = coordinator.extractExactUtterancePcm(2000L, 4000L)
        assertNotNull(secondHalf)
        assertEquals(2000 * 32, secondHalf!!.size)
        assertEquals(0x22.toByte(), secondHalf[0])
        assertEquals(0x22.toByte(), secondHalf.last())
    }

    @Test
    fun `tiered auto-gating transitions SHADOW to ASSISTED to AUTO_LIVE and suppresses Owner speech`() = runTest {
        val gateway = RecordingAutoGateway()
        val controller = SessionController(
            audioSource = SilentAudio(),
            gatewayClient = gateway,
            sessionDao = db.sessionDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            sellerProfileRepository = SellerProfileRepository(db.sellerProfileDao()),
            tickIntervalMs = 0L,
        )
        controller.startSession(this, "sess_u5")
        advanceUntilIdle()

        val clientOutcome = ShadowProcessingOutcome(
            utteranceId = "utt_client_1",
            observation = SpeakerObservation("utt_client_1", SpeakerRole.INTERLOCUTOR, 0.9f, 2000L, reason = "low_sim"),
            decision = SpeakerDecision("utt_client_1", SpeakerRole.INTERLOCUTOR),
            gate = ShadowGateDecision(true, "objection_太贵", "commercial_objection_signal"),
        )
        val ownerOutcome = clientOutcome.copy(
            utteranceId = "utt_owner_1",
            decision = SpeakerDecision("utt_owner_1", SpeakerRole.OWNER),
        )

        // 1. SHADOW mode: zero UI suggestion, zero auto_live trigger
        controller.setAutoGateMode(AutoGateMode.SHADOW)
        controller.handleShadowOutcome(clientOutcome)
        assertNull(controller.uiState.value.assistedSuggestion)
        assertEquals(0, gateway.autoCalls.size)

        // 2. ASSISTED mode: non-intrusive expandable chip on client speech; suppressed on Owner speech
        controller.setAutoGateMode(AutoGateMode.ASSISTED)
        controller.handleShadowOutcome(ownerOutcome)
        assertNull(controller.uiState.value.assistedSuggestion)

        controller.handleShadowOutcome(clientOutcome)
        assertNotNull(controller.uiState.value.assistedSuggestion)
        assertEquals("objection_太贵", controller.uiState.value.assistedSuggestion?.topicKey)
        assertEquals(0, gateway.autoCalls.size)

        controller.expandAssistedSuggestion()
        advanceUntilIdle()
        assertNull(controller.uiState.value.assistedSuggestion)
        assertEquals(1, gateway.manualCalls.size)

        // 3. AUTO_LIVE mode: blocked while manual rescue is Loading; triggers once Idle
        controller.setAutoGateMode(AutoGateMode.AUTO_LIVE)
        controller.handleShadowOutcome(clientOutcome)
        assertEquals(0, gateway.autoCalls.size)

        controller.advanceTopicContext() // clears Loading back to Idle
        controller.handleShadowOutcome(clientOutcome)
        assertEquals(1, gateway.autoCalls.size)
        assertEquals("auto_live", gateway.autoCalls.single().second)

        controller.endSession()
        advanceUntilIdle()
    }
}
