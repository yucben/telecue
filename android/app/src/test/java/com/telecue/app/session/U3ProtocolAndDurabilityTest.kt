package com.telecue.app.session

import androidx.room.Room
import androidx.test.core.app.ApplicationProvider
import com.telecue.app.audio.AudioCaptureConfig
import com.telecue.app.audio.AudioFrame
import com.telecue.app.audio.AudioStreamSource
import com.telecue.app.audio.RmsEnergySpeechDetector
import com.telecue.app.audio.VadConfig
import com.telecue.app.audio.VadSegmenter
import com.telecue.app.data.SellerProfileRepository
import com.telecue.app.data.db.TelecueDatabase
import com.telecue.app.data.db.UtteranceEntity
import com.telecue.app.domain.SellerProfile
import com.telecue.app.network.BoundedPcmRingBuffer
import com.telecue.app.network.ExponentialBackoffPolicy
import com.telecue.app.network.GatewayClient
import com.telecue.app.network.GatewayConnectionHandle
import com.telecue.app.network.GatewayEvent
import com.telecue.app.network.encodeV2AudioFrame
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.receiveAsFlow
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import java.nio.ByteBuffer
import java.nio.ByteOrder

@OptIn(ExperimentalCoroutinesApi::class)
@RunWith(RobolectricTestRunner::class)
class U3ProtocolAndDurabilityTest {

    private lateinit var db: TelecueDatabase

    private class FakeAudio : AudioStreamSource {
        override val sourceName: String = "fake_u3"
        val frames = MutableSharedFlow<AudioFrame>(extraBufferCapacity = 32)
        override fun capture(config: AudioCaptureConfig): Flow<AudioFrame> = frames
        override fun stop() {}
    }

    private class V2FakeGateway : GatewayClient {
        private var gen = 0L
        var channel: Channel<GatewayEvent>? = null
        val sequencedSent = mutableListOf<Pair<Int, Long>>()
        val restoredUtterancesHistory = mutableListOf<List<UtteranceEntity>>()
        var autoAck = false

        override suspend fun connect(
            sessionId: String,
            sellerProfile: SellerProfile,
            contextVersion: Int,
        ): GatewayConnectionHandle = connectV2(sessionId, sellerProfile, contextVersion, 1, emptyList())

        override suspend fun connectV2(
            sessionId: String,
            sellerProfile: SellerProfile,
            contextVersion: Int,
            streamEpoch: Int,
            recentUtterances: List<UtteranceEntity>,
            profileRevision: Int,
        ): GatewayConnectionHandle {
            gen += 1
            restoredUtterancesHistory.add(recentUtterances)
            val c = Channel<GatewayEvent>(Channel.UNLIMITED)
            channel = c
            c.trySend(GatewayEvent.Connected)
            c.trySend(GatewayEvent.SessionAck(sessionId, contextVersion, protocolVersion = 2, streamEpoch = streamEpoch))
            return GatewayConnectionHandle(sessionId, gen, c.receiveAsFlow())
        }

        override suspend fun sendAudio(pcm16: ByteArray): Boolean = true

        override suspend fun sendSequencedAudio(
            streamEpoch: Int,
            audioSeq: Long,
            pcm16: ByteArray,
        ): Boolean {
            sequencedSent.add(streamEpoch to audioSeq)
            if (autoAck) {
                channel?.trySend(GatewayEvent.AudioAck(streamEpoch, audioSeq))
            }
            return true
        }

        override suspend fun triggerManualCue(traceId: String, triggerUtteranceId: String?, contextVersion: Int) {}
        override suspend fun updateContextVersion(contextVersion: Int) {}
        override suspend fun endSession() {
            val lastAck = if (autoAck) sequencedSent.lastOrNull()?.second ?: 0L else 0L
            channel?.trySend(GatewayEvent.SessionEnded("", lastAckedSeq = lastAck, audioGapCount = 0))
        }

        override fun disconnect() {
            channel?.close()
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
    fun `encodeV2AudioFrame matches 20-byte TCQ2 big-endian header`() {
        val pcm = ByteArray(640) { 0x11 }
        val wire = encodeV2AudioFrame(streamEpoch = 4, audioSeq = 99L, pcm16 = pcm)
        assertEquals(20 + 640, wire.size)
        val bb = ByteBuffer.wrap(wire).order(ByteOrder.BIG_ENDIAN)
        assertEquals('T'.code.toByte(), bb.get())
        assertEquals('C'.code.toByte(), bb.get())
        assertEquals('Q'.code.toByte(), bb.get())
        assertEquals('2'.code.toByte(), bb.get())
        assertEquals(4, bb.int)
        assertEquals(99L, bb.long)
        assertEquals(320, bb.int)
    }

    @Test
    fun `disconnect before audio_ack replays unacked chunks and restores recent finalized utterances`() = runTest {
        val audio = FakeAudio()
        val gateway = V2FakeGateway()
        val controller = SessionController(
            audioSource = audio,
            gatewayClient = gateway,
            sessionDao = db.sessionDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            sellerProfileRepository = SellerProfileRepository(db.sellerProfileDao()),
            vadSegmenter = VadSegmenter(
                detector = RmsEnergySpeechDetector(normalizationFloor = 1000f),
                config = VadConfig(speechThreshold = 0.5f, preSpeechFrames = 0, postSpeechFrames = 1),
            ),
            pcmBuffer = BoundedPcmRingBuffer(maxBytes = 64 * 1024),
            backoffPolicy = ExponentialBackoffPolicy(initialDelayMs = 100L, maxDelayMs = 200L),
            tickIntervalMs = 0L,
        )

        controller.startSession(this, "sess_u3")
        advanceUntilIdle()

        // Receive one finalized utterance persisted to Room
        gateway.channel?.trySend(
            GatewayEvent.UtteranceReceived("utt_ctx_1", "客户询问交付时间", 0L, 1000L, isFinal = true),
        )
        advanceUntilIdle()

        // Send audio chunk while autoAck=false -> local send succeeds, Gateway never ACKs before drop!
        val loud = ByteArray(1024) { if (it % 2 == 1) 0x40 else 0x00 }
        audio.frames.emit(AudioFrame(loud, 1000L))
        advanceUntilIdle()
        assertEquals(listOf(1 to 1L), gateway.sequencedSent)

        // Drop connection before ACK arrives -> unacked seq=1 must be re-queued & replayed on epoch 2
        gateway.autoAck = true
        gateway.channel?.trySend(GatewayEvent.Disconnected("drop_before_ack"))
        runCurrent()
        assertTrue(controller.pcmBuffer.bufferedBytes > 0)

        advanceTimeBy(150L)
        runCurrent()

        // Epoch 2 replayed seq=1 AND restored utt_ctx_1 to Gateway!
        assertTrue(gateway.sequencedSent.contains(2 to 1L))
        assertEquals(2, gateway.restoredUtterancesHistory.size)
        assertEquals("utt_ctx_1", gateway.restoredUtterancesHistory[1].single().utteranceId)

        controller.endSession()
        advanceUntilIdle()
        val persisted = db.sessionDao().getById("sess_u3")!!
        assertEquals("COMPLETE", persisted.deliveryStatus)
        assertEquals(0L, persisted.missingAudioMs)
        assertEquals(1L, persisted.lastAckedSeq)
    }
}
