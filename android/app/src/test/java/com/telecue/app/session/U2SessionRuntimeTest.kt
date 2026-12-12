package com.telecue.app.session

import androidx.room.Room
import androidx.test.core.app.ApplicationProvider
import com.telecue.app.MicOwner
import com.telecue.app.audio.AudioCaptureConfig
import com.telecue.app.audio.AudioFrame
import com.telecue.app.audio.AudioInterruptionSignal
import com.telecue.app.audio.AudioStreamSource
import com.telecue.app.audio.ListeningServiceController
import com.telecue.app.audio.RmsEnergySpeechDetector
import com.telecue.app.audio.VadConfig
import com.telecue.app.audio.VadSegmenter
import com.telecue.app.data.SellerProfileRepository
import com.telecue.app.data.db.SessionEntity
import com.telecue.app.data.db.TelecueDatabase
import com.telecue.app.domain.CapturePipelineState
import com.telecue.app.domain.PauseReason
import com.telecue.app.domain.PowerMode
import com.telecue.app.domain.SellerProfile
import com.telecue.app.domain.SessionStatus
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
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner

@OptIn(ExperimentalCoroutinesApi::class)
@RunWith(RobolectricTestRunner::class)
class U2SessionRuntimeTest {

    private lateinit var db: TelecueDatabase

    private class RecordingServiceController : ListeningServiceController {
        val events = mutableListOf<String>()
        override fun startListeningForeground(statusText: String) {
            events.add("START")
        }

        override fun updateStatus(statusText: String) {
            events.add("UPDATE:$statusText")
        }

        override fun stopListeningForeground() {
            events.add("STOP")
        }
    }

    private class FakeAudio : AudioStreamSource {
        override val sourceName: String = "fake_u2"
        val frames = MutableSharedFlow<AudioFrame>(extraBufferCapacity = 32)
        var stopCalls = 0
        override fun capture(config: AudioCaptureConfig): Flow<AudioFrame> = frames
        override fun stop() {
            stopCalls += 1
        }
    }

    private class StubGateway : GatewayClient {
        private var gen = 0L
        private var ch: Channel<GatewayEvent>? = null
        override suspend fun connect(
            sessionId: String,
            sellerProfile: SellerProfile,
            contextVersion: Int,
        ): GatewayConnectionHandle {
            gen += 1
            val c = Channel<GatewayEvent>(Channel.UNLIMITED)
            ch = c
            c.trySend(GatewayEvent.Connected)
            c.trySend(GatewayEvent.SessionAck(sessionId, contextVersion))
            return GatewayConnectionHandle(sessionId, gen, c.receiveAsFlow())
        }

        override suspend fun sendAudio(pcm16: ByteArray): Boolean = true
        override suspend fun triggerManualCue(traceId: String, triggerUtteranceId: String?, contextVersion: Int) {}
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
    fun `crash recovery moves orphaned ACTIVE sessions to PAUSED without starting microphone`() = runTest {
        db.sessionDao().upsert(
            SessionEntity(
                sessionId = "sess_orphan_1",
                title = "Interrupted Session",
                status = SessionStatus.ACTIVE.name,
                pauseReason = PauseReason.NONE.name,
                startedAtMs = 1_000L,
                contextVersion = 3,
            ),
        )
        val audio = FakeAudio()
        val svc = RecordingServiceController()
        val controller = SessionController(
            audioSource = audio,
            gatewayClient = StubGateway(),
            sessionDao = db.sessionDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            sellerProfileRepository = SellerProfileRepository(db.sellerProfileDao()),
            tickIntervalMs = 0L,
        )
        val runtime = SessionRuntime(controller, svc, this)

        val recovered = runtime.recoverAfterProcessRestart()
        assertEquals("sess_orphan_1", recovered)
        assertEquals(MicOwner.NONE, runtime.micOwner)
        assertEquals(SessionStatus.PAUSED, runtime.uiState.value.session.status)
        assertEquals(PauseReason.SYSTEM_INTERRUPTED, runtime.uiState.value.session.pauseReason)
        assertEquals(CapturePipelineState.STOPPED, runtime.uiState.value.captureState)
        assertEquals(SessionStatus.PAUSED.name, db.sessionDao().getById("sess_orphan_1")?.status)
        assertTrue(svc.events.contains("STOP"))
    }

    @Test
    fun `runtime syncs foreground service on start, preemption, and power mode transitions`() = runTest {
        var now = 10_000L
        val audio = FakeAudio()
        val svc = RecordingServiceController()
        val controller = SessionController(
            audioSource = audio,
            gatewayClient = StubGateway(),
            sessionDao = db.sessionDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            sellerProfileRepository = SellerProfileRepository(db.sellerProfileDao()),
            vadSegmenter = VadSegmenter(
                detector = RmsEnergySpeechDetector(normalizationFloor = 1000f),
                config = VadConfig(speechThreshold = 0.5f, preSpeechFrames = 1, postSpeechFrames = 1),
            ),
            clockMs = { now },
            tickIntervalMs = 0L,
            quietPowerThresholdMs = 5_000L,
            longIdlePowerThresholdMs = 60_000L,
        )
        val runtime = SessionRuntime(controller, svc, this)

        assertTrue(runtime.startSession("sess_u2"))
        advanceUntilIdle()
        assertEquals(MicOwner.SESSION, runtime.micOwner)
        assertEquals(CapturePipelineState.CAPTURING, runtime.uiState.value.captureState)
        assertEquals("START", svc.events.last())

        // Speech frame switches PowerMode -> ACTIVE_SPEECH
        val loud = ByteArray(1024) { if (it % 2 == 1) 0x40 else 0x00 }
        val quiet = ByteArray(1024)
        audio.frames.emit(AudioFrame(loud, now))
        advanceUntilIdle()
        assertEquals(PowerMode.ACTIVE_SPEECH, runtime.uiState.value.powerMode)

        // Close speech span with trailing silence, then advance past quiet & long-idle thresholds
        audio.frames.emit(AudioFrame(quiet, now + 32L))
        advanceUntilIdle()
        now += 10_000L
        audio.frames.emit(AudioFrame(quiet, now))
        advanceUntilIdle()
        assertEquals(PowerMode.QUIET, runtime.uiState.value.powerMode)

        now += 70_000L
        audio.frames.emit(AudioFrame(quiet, now))
        advanceUntilIdle()
        assertEquals(PowerMode.LONG_IDLE, runtime.uiState.value.powerMode)

        // System preemption releases mic ownership and updates foreground notification
        runtime.handleInterruptionSignal(AudioInterruptionSignal.MicSilenced(true))
        advanceUntilIdle()
        assertEquals(MicOwner.NONE, runtime.micOwner)
        assertEquals(SessionStatus.PAUSED, runtime.uiState.value.session.status)
        assertEquals(CapturePipelineState.SILENCED, runtime.uiState.value.captureState)
        assertTrue(svc.events.last().startsWith("UPDATE:"))

        // Refuses resume while still silenced
        assertFalse(runtime.resumeSession())

        runtime.endSession()
        advanceUntilIdle()
        assertEquals("STOP", svc.events.last())
    }
}
