package com.telecue.app

import android.content.Context
import android.media.AudioManager
import androidx.room.Room
import androidx.test.core.app.ApplicationProvider
import com.telecue.app.audio.AudioCaptureConfig
import com.telecue.app.audio.AudioFrame
import com.telecue.app.audio.AudioInterruptionSignal
import com.telecue.app.audio.AudioStreamSource
import com.telecue.app.audio.AudioTrackKind
import com.telecue.app.audio.ListeningServiceController
import com.telecue.app.audio.RmsEnergySpeechDetector
import com.telecue.app.audio.TelecueListeningService
import com.telecue.app.audio.VadConfig
import com.telecue.app.audio.VadSegmenter
import com.telecue.app.data.EncryptedAudioDiskSpool
import com.telecue.app.data.SellerProfileRepository
import com.telecue.app.data.db.SessionEntity
import com.telecue.app.data.db.TelecueDatabase
import com.telecue.app.data.db.UtteranceEntity
import com.telecue.app.domain.AutoGateMode
import com.telecue.app.domain.CapturePipelineState
import com.telecue.app.domain.PauseReason
import com.telecue.app.domain.SellerProfile
import com.telecue.app.domain.SessionStatus
import com.telecue.app.domain.SpeakerRole
import com.telecue.app.network.BoundedPcmRingBuffer
import com.telecue.app.network.ExponentialBackoffPolicy
import com.telecue.app.network.GatewayClient
import com.telecue.app.network.GatewayConnectionHandle
import com.telecue.app.network.GatewayEvent
import com.telecue.app.network.OkHttpGatewayClient
import com.telecue.app.network.SecondBrainInsightCard
import com.telecue.app.network.TRACK_FLAG_BACKFILL
import com.telecue.app.network.encodeV3AudioFrame
import com.telecue.app.session.SessionController
import com.telecue.app.session.SessionRuntime
import com.telecue.app.shadow.OnDeviceVoiceprintExtractor
import com.telecue.app.shadow.OwnerVoiceprintEnroller
import com.telecue.app.shadow.ShadowModeCoordinator
import java.io.File
import java.nio.file.Files
import javax.crypto.KeyGenerator
import kotlin.math.PI
import kotlin.math.sin
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.launch
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.receiveAsFlow
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.junit.After
import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.Robolectric
import org.robolectric.RobolectricTestRunner

@OptIn(ExperimentalCoroutinesApi::class)
@RunWith(RobolectricTestRunner::class)
class V2Slice3ReliabilityTest {

    private lateinit var db: TelecueDatabase
    private lateinit var tempDir: File

    private class FakeAudioSource : AudioStreamSource {
        override val sourceName: String = "fake_v2_slice3"
        val frames = MutableSharedFlow<AudioFrame>(extraBufferCapacity = 64)
        var stopCount: Int = 0
        override fun capture(config: AudioCaptureConfig): Flow<AudioFrame> = frames
        override fun stop() {
            stopCount += 1
        }
    }

    private class RecordingFgsController : ListeningServiceController {
        val events = mutableListOf<String>()
        var lastAmbientMuted: Boolean = false

        override fun startListeningForeground(statusText: String) {
            events.add("START:$statusText")
        }

        override fun updateStatus(statusText: String) {
            events.add("UPDATE:$statusText")
        }

        override fun syncNotificationState(statusText: String, ambientMuted: Boolean) {
            lastAmbientMuted = ambientMuted
            events.add("SYNC(muted=$ambientMuted):$statusText")
        }

        override fun stopListeningForeground() {
            events.add("STOP")
        }
    }

    private data class SentAudioRecord(
        val streamEpoch: Int,
        val audioSeq: Long,
        val track: AudioTrackKind,
        val captureWallMs: Long,
        val isBackfill: Boolean,
        val byteLen: Int,
    )

    private class Slice3FakeGateway(
        private val capabilities: Set<String> = setOf(
            "dual_track_v3",
            "ambient_attention_router",
            "second_brain_memory_vault",
            "backfill_audio",
            "speaker_diarization",
        ),
    ) : GatewayClient {
        private var generation = 0L
        var channel: Channel<GatewayEvent>? = null
        val sentAudio = mutableListOf<SentAudioRecord>()
        val ambientToggles = mutableListOf<Boolean>()
        val wireTimeline = mutableListOf<String>()
        var autoAckOnSend: Boolean = true
        var lastVoiceprint: List<Float>? = null
        var lastVoiceprintModel: String = ""

        override suspend fun connect(
            sessionId: String,
            sellerProfile: SellerProfile,
            contextVersion: Int,
        ): GatewayConnectionHandle = connectV3(
            sessionId = sessionId,
            sellerProfile = sellerProfile,
            contextVersion = contextVersion,
            streamEpoch = 1,
            recentUtterances = emptyList(),
            profileRevision = sellerProfile.profileRevision,
            protocolVersion = 3,
            topicEpoch = 1,
            ambientAuto = true,
            expectedVaultId = null,
            overrideWsUrl = null,
            ownerVoiceprint = null,
            ownerVoiceprintModel = "",
        )

        override suspend fun connectV3(
            sessionId: String,
            sellerProfile: SellerProfile,
            contextVersion: Int,
            streamEpoch: Int,
            recentUtterances: List<UtteranceEntity>,
            profileRevision: Int,
            protocolVersion: Int,
            topicEpoch: Int,
            ambientAuto: Boolean,
            expectedVaultId: String?,
            overrideWsUrl: String?,
            ownerVoiceprint: List<Float>?,
            ownerVoiceprintModel: String,
        ): GatewayConnectionHandle {
            generation += 1L
            lastVoiceprint = ownerVoiceprint
            lastVoiceprintModel = ownerVoiceprintModel
            val ch = Channel<GatewayEvent>(Channel.UNLIMITED)
            channel = ch
            ch.trySend(GatewayEvent.Connected)
            ch.trySend(
                GatewayEvent.SessionAck(
                    sessionId = sessionId,
                    contextVersion = contextVersion,
                    protocolVersion = 3,
                    streamEpoch = streamEpoch,
                    vaultId = "vault_slice3",
                    capabilities = capabilities,
                ),
            )
            return GatewayConnectionHandle(sessionId, generation, ch.receiveAsFlow())
        }

        override suspend fun sendAudio(pcm16: ByteArray): Boolean = true

        override suspend fun sendDualTrackAudio(
            streamEpoch: Int,
            audioSeq: Long,
            pcm16: ByteArray,
            track: AudioTrackKind,
            captureWallMs: Long,
        ): Boolean = sendDualTrackAudio(
            streamEpoch = streamEpoch,
            audioSeq = audioSeq,
            pcm16 = pcm16,
            track = track,
            captureWallMs = captureWallMs,
            isBackfill = false,
        )

        override suspend fun sendDualTrackAudio(
            streamEpoch: Int,
            audioSeq: Long,
            pcm16: ByteArray,
            track: AudioTrackKind,
            captureWallMs: Long,
            isBackfill: Boolean,
        ): Boolean {
            sentAudio.add(
                SentAudioRecord(
                    streamEpoch = streamEpoch,
                    audioSeq = audioSeq,
                    track = track,
                    captureWallMs = captureWallMs,
                    isBackfill = isBackfill,
                    byteLen = pcm16.size,
                ),
            )
            wireTimeline.add("audio:$audioSeq")
            if (autoAckOnSend) {
                channel?.trySend(GatewayEvent.AudioAck(streamEpoch = streamEpoch, ackedSeq = audioSeq))
            }
            return true
        }

        override suspend fun setAmbientAutoMode(enabled: Boolean) {
            ambientToggles.add(enabled)
        }

        override suspend fun triggerManualCue(traceId: String, triggerUtteranceId: String?, contextVersion: Int) {}
        override suspend fun updateContextVersion(contextVersion: Int) {}
        override suspend fun updateContextVersion(contextVersion: Int, resetTopic: Boolean, topicEpoch: Int) {
            wireTimeline.add("ctx:$contextVersion:reset=$resetTopic:epoch=$topicEpoch")
        }
        override suspend fun endSession() {
            wireTimeline.add("session_end")
            channel?.trySend(GatewayEvent.SessionEnded(sessionId = "", lastAckedSeq = sentAudio.lastOrNull()?.audioSeq ?: 0L))
        }

        override fun disconnect() {
            channel?.close()
        }
    }

    @Before
    fun setUp() {
        val ctx = ApplicationProvider.getApplicationContext<Context>()
        db = Room.inMemoryDatabaseBuilder(ctx, TelecueDatabase::class.java)
            .allowMainThreadQueries()
            .setQueryExecutor(Runnable::run)
            .setTransactionExecutor(Runnable::run)
            .build()
        tempDir = Files.createTempDirectory("telecue_slice3_spool_test").toFile()
    }

    @After
    fun tearDown() {
        db.close()
        tempDir.deleteRecursively()
    }

    @Test
    fun `call and VoIP preemption auto-resumes after 2s, cancels on re-preempt or manual pause, and never opens orphan mic`() = runTest {
        val audio = FakeAudioSource()
        val fgs = RecordingFgsController()
        val gateway = Slice3FakeGateway()
        val controller = SessionController(
            audioSource = audio,
            gatewayClient = gateway,
            sessionDao = db.sessionDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            sellerProfileRepository = SellerProfileRepository(db.sellerProfileDao()),
            tickIntervalMs = 0L,
        )
        val runtime = SessionRuntime(
            sessionController = controller,
            serviceController = fgs,
            runtimeScope = this,
            autoResumeOnPreemptionClear = true,
            autoResumeDelayMs = 2_000L,
        )

        // 1) Orphaned ACTIVE session after process crash MUST NEVER auto-open microphone on signal clear.
        db.sessionDao().upsert(
            SessionEntity(
                sessionId = "sess_orphan_call",
                title = "Crash Orphan",
                status = SessionStatus.ACTIVE.name,
                pauseReason = PauseReason.NONE.name,
                startedAtMs = 1_000L,
                contextVersion = 1,
            ),
        )
        assertEquals("sess_orphan_call", runtime.recoverAfterProcessRestart())
        assertEquals(SessionStatus.PAUSED, runtime.uiState.value.session.status)
        runtime.handleInterruptionSignal(AudioInterruptionSignal.TelephonyCallActive(false))
        runtime.handleInterruptionSignal(AudioInterruptionSignal.AudioModeChanged(AudioManager.MODE_NORMAL))
        advanceTimeBy(5_000L)
        advanceUntilIdle()
        assertEquals(SessionStatus.PAUSED, runtime.uiState.value.session.status)
        assertEquals(MicOwner.NONE, runtime.micOwner)

        // 2) Start a fresh live session -> WeChat VoIP preempts -> re-preempted at 1s -> finally clears -> resumes at 2s!
        assertTrue(runtime.startSession("sess_live_call"))
        advanceUntilIdle()
        assertEquals(SessionStatus.ACTIVE, runtime.uiState.value.session.status)
        assertEquals(MicOwner.SESSION, runtime.micOwner)
        val initialStartCount = fgs.events.count { it.startsWith("START:") }
        assertEquals(1, initialStartCount)

        runtime.handleInterruptionSignal(AudioInterruptionSignal.MicSilenced(true))
        advanceUntilIdle()
        assertEquals(SessionStatus.PAUSED, runtime.uiState.value.session.status)
        assertEquals(PauseReason.SYSTEM_INTERRUPTED, runtime.uiState.value.session.pauseReason)
        assertEquals(MicOwner.NONE, runtime.micOwner)

        // MicSilenced clears, starting 2s countdown, then telephony call preempts at 1.0s!
        runtime.handleInterruptionSignal(AudioInterruptionSignal.MicSilenced(false))
        assertTrue(runtime.isAutoResumePending)
        advanceTimeBy(1_000L)
        runtime.handleInterruptionSignal(AudioInterruptionSignal.TelephonyCallActive(true))
        assertFalse(runtime.isAutoResumePending)
        advanceTimeBy(3_000L)
        assertEquals(SessionStatus.PAUSED, runtime.uiState.value.session.status)

        // Telephony call ends: must stay PAUSED at 1.8s, then auto-resume at 2.0s WITHOUT calling startForegroundService!
        runtime.handleInterruptionSignal(AudioInterruptionSignal.TelephonyCallActive(false))
        assertTrue(runtime.isAutoResumePending)
        advanceTimeBy(1_800L)
        assertEquals(SessionStatus.PAUSED, runtime.uiState.value.session.status)
        advanceTimeBy(300L)
        advanceUntilIdle()
        assertEquals(SessionStatus.ACTIVE, runtime.uiState.value.session.status)
        assertEquals(CapturePipelineState.CAPTURING, runtime.uiState.value.captureState)
        assertEquals(MicOwner.SESSION, runtime.micOwner)
        // Crucial Android 14+ invariant: zero additional START calls during background auto-resume!
        assertEquals(1, fgs.events.count { it.startsWith("START:") })
        assertTrue(fgs.events.last().contains("通话结束已自动恢复监听"))

        // 3) Manual pause during 2s auto-resume countdown cancels auto-resume permanently.
        runtime.handleInterruptionSignal(AudioInterruptionSignal.AudioModeChanged(AudioManager.MODE_IN_COMMUNICATION))
        runtime.handleInterruptionSignal(AudioInterruptionSignal.AudioModeChanged(AudioManager.MODE_NORMAL))
        assertTrue(runtime.isAutoResumePending)
        advanceTimeBy(500L)
        runtime.pauseSession()
        assertFalse(runtime.isAutoResumePending)
        assertEquals(SessionStatus.PAUSED, runtime.uiState.value.session.status)
        assertEquals(PauseReason.OWNER_MANUAL, runtime.uiState.value.session.pauseReason)
        advanceTimeBy(5_000L)
        advanceUntilIdle()
        assertEquals(SessionStatus.PAUSED, runtime.uiState.value.session.status)
        assertEquals(PauseReason.OWNER_MANUAL, runtime.uiState.value.session.pauseReason)

        runtime.endSession()
        advanceUntilIdle()
    }

    @Test
    fun `notification quick actions expose pause and 15m snooze while snooze timer auto-restores ambient thinking`() = runTest {
        val service = Robolectric.buildService(TelecueListeningService::class.java).create().get()
        val activeNotif = service.buildNotification("手机麦常驻监听中", ambientMuted = false)
        assertEquals(2, activeNotif.actions.size)
        assertEquals("暂停监听", activeNotif.actions[0].title.toString())
        assertEquals("静音 15 分钟", activeNotif.actions[1].title.toString())
        assertNotNull(activeNotif.contentIntent)

        val mutedNotif = service.buildNotification("常驻思考已静音 15 分钟", ambientMuted = true)
        assertEquals(2, mutedNotif.actions.size)
        assertEquals("暂停监听", mutedNotif.actions[0].title.toString())
        assertEquals("恢复思考", mutedNotif.actions[1].title.toString())

        var nowWallMs = 1_797_150_000_000L
        var expiredCallbacks = 0
        val gateway = Slice3FakeGateway()
        val controller = SessionController(
            audioSource = FakeAudioSource(),
            gatewayClient = gateway,
            sessionDao = db.sessionDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            sellerProfileRepository = SellerProfileRepository(db.sellerProfileDao()),
            clockMs = { nowWallMs },
            tickIntervalMs = 0L,
            onAmbientSnoozeExpired = { expiredCallbacks += 1 },
        )

        controller.startSession(this, "sess_snooze_15m")
        advanceUntilIdle()
        assertTrue(controller.uiState.value.ambientAutoEnabled)
        assertNull(controller.uiState.value.ambientSnoozeUntilMs)

        // Tap "静音 15 分钟"
        controller.snoozeAmbientFor(15 * 60_000L)
        runCurrent()
        assertFalse(controller.uiState.value.ambientAutoEnabled)
        assertEquals(nowWallMs + 15 * 60_000L, controller.uiState.value.ambientSnoozeUntilMs)
        assertEquals(listOf(false), gateway.ambientToggles)

        // Proactive insight cards arriving while snoozed are suppressed
        gateway.channel?.trySend(
            GatewayEvent.InsightCardReceived(
                SecondBrainInsightCard(
                    cardId = "card_snoozed",
                    traceId = "tr_snz",
                    sessionId = "sess_snooze_15m",
                    triggerTurnId = "turn_1",
                    kind = "proactive_insight",
                    headline = "静音期不应弹出",
                    summary = "静音期间自动抑制主动弹窗",
                    contextVersion = 1,
                ),
            ),
        )
        runCurrent()
        assertTrue(controller.uiState.value.insightCards.isEmpty())

        // Advance 14 minutes: still snoozed
        nowWallMs += 14 * 60_000L
        advanceTimeBy(14 * 60_000L)
        runCurrent()
        assertFalse(controller.uiState.value.ambientAutoEnabled)
        assertEquals(0, expiredCallbacks)

        // Advance past 15 minutes: auto-restores ambient thinking and notifies Gateway!
        nowWallMs += 61_000L
        advanceTimeBy(61_000L)
        runCurrent()
        assertTrue(controller.uiState.value.ambientAutoEnabled)
        assertNull(controller.uiState.value.ambientSnoozeUntilMs)
        assertEquals(1, expiredCallbacks)
        assertEquals(listOf(false, true), gateway.ambientToggles)

        // Snooze again then manually tap "恢复思考" early
        controller.snoozeAmbientFor(15 * 60_000L)
        runCurrent()
        assertFalse(controller.uiState.value.ambientAutoEnabled)
        controller.clearAmbientSnoozeAndUnmute()
        runCurrent()
        assertTrue(controller.uiState.value.ambientAutoEnabled)
        assertNull(controller.uiState.value.ambientSnoozeUntilMs)

        controller.endSession()
        advanceUntilIdle()
    }


    @Test
    fun `encrypted disk spool enforces physical byte cap, zero plaintext leakage, tamper detection, and fail-closed fallback`() {
        // 1) Fail-closed when Android Keystore is unavailable: 0 disk bytes, clamps 64MB request to 512KB RAM!
        val unavailableDir = File(tempDir, "no_keystore_spool")
        val unavailableSpool = EncryptedAudioDiskSpool(
            spoolDir = unavailableDir,
            forceKeystoreUnavailableForTests = true,
        )
        assertFalse(unavailableSpool.isAvailable)
        assertFalse(unavailableDir.exists())
        val fallbackBuffer = BoundedPcmRingBuffer(
            maxBytes = 64 * 1024 * 1024,
            diskSpool = unavailableSpool,
            fallbackRamMaxBytes = 512 * 1024,
        )
        assertFalse(fallbackBuffer.usingDiskSpool)
        assertEquals(512 * 1024, fallbackBuffer.maxBytes)

        // 2) Production 64MB Keystore AES-256-GCM configuration sanity check
        val kek = KeyGenerator.getInstance("AES").apply { init(256) }.generateKey()
        val prodSpoolDir = File(tempDir, "prod_64mb_spool")
        val prod64MbSpool = EncryptedAudioDiskSpool(
            spoolDir = prodSpoolDir,
            injectedKekForTests = kek,
        )
        assertTrue(prod64MbSpool.isAvailable)
        assertEquals(64L * 1024L * 1024L, prod64MbSpool.maxDiskBytes)
        val prodRing = BoundedPcmRingBuffer(maxBytes = 64 * 1024 * 1024, diskSpool = prod64MbSpool)
        assertTrue(prodRing.usingDiskSpool)
        assertEquals(64 * 1024 * 1024, prodRing.maxBytes)

        // 3) Strict physical cap + FIFO segment eviction + zero plaintext leakage under 256 KB disk cap
        val cappedDir = File(tempDir, "capped_256kb_spool")
        val maxCapBytes = 256L * 1024L
        val cappedSpool = EncryptedAudioDiskSpool(
            spoolDir = cappedDir,
            maxDiskBytes = maxCapBytes,
            segmentTargetBytes = 32 * 1024,
            injectedKekForTests = kek,
        )
        val ring = BoundedPcmRingBuffer(
            maxBytes = 256 * 1024,
            diskSpool = cappedSpool,
        )
        val secretAscii = "TELECUE_RAW_AUDIO_PLAINTEXT_SENTINEL_DO_NOT_LEAK".toByteArray(Charsets.UTF_8)
        for (seq in 1L..80L) {
            val payload = ByteArray(8 * 1024) { idx ->
                if (idx < secretAscii.size) secretAscii[idx] else ((seq.toInt() + idx) and 0xFF).toByte()
            }
            ring.enqueue(
                chunk = payload,
                captureStartMs = seq * 100L,
                captureEndMs = seq * 100L + 64L,
                audioSeq = seq,
                track = AudioTrackKind.MIC,
                bufferedAtClockMs = seq * 100L,
            )
            // Physical disk footprint (spool.kek + all seg_*.enc) MUST NEVER exceed maxCapBytes!
            val measured = cappedSpool.measuredDirectoryBytes()
            assertTrue("Measured $measured exceeded cap $maxCapBytes", measured <= maxCapBytes)
            assertEquals(measured, cappedSpool.physicalDiskBytes)
        }
        assertTrue(ring.droppedChunks > 0)

        // Scan every byte of every file in cappedDir: plaintext sentinel MUST NOT appear anywhere on disk!
        val filesOnDisk = cappedDir.listFiles().orEmpty().filter { it.isFile }
        assertTrue(filesOnDisk.isNotEmpty())
        for (f in filesOnDisk) {
            val rawDiskBytes = f.readBytes()
            assertFalse(
                "Plaintext leaked in ${f.name}",
                containsSubsequence(rawDiskBytes, secretAscii),
            )
        }

        // Verify oldest retained chunk decrypts bit-identically
        val firstRetained = ring.removeFirst()
        assertNotNull(firstRetained)
        assertTrue(firstRetained!!.audioSeq > 1L)
        assertArrayEquals(secretAscii, firstRetained.pcm16.copyOfRange(0, secretAscii.size))

        // 4) Flip 1 bit in the active next record inside the remaining oldest segment file -> AES-GCM authentication MUST reject tamper!
        val oldestSegFile = cappedDir.listFiles()
            .orEmpty()
            .filter { it.name.startsWith("seg_") }
            .minByOrNull { it.name }!!
        val tampered = oldestSegFile.readBytes()
        val recordStride = 8 * 1024 + 28
        val activeCipherOffset = if (tampered.size > recordStride + 24) recordStride + 24 else 24
        tampered[activeCipherOffset] = (tampered[activeCipherOffset].toInt() xor 0x5A).toByte()
        oldestSegFile.writeBytes(tampered)

        val nextValid = ring.removeFirst()
        assertTrue("Expected AES-GCM tamper rejection", ring.corruptedChunks >= 1)
        assertNotNull(nextValid)

        // 5) clear() unlinks all segments + spool.kek leaving 0 bytes on disk
        ring.clear()
        assertEquals(0L, cappedSpool.measuredDirectoryBytes())
        assertEquals(0L, ring.diskSpoolBytes)
    }

    @Test
    fun `offline disconnect spools encrypted audio and reconnect transmits backfill flag without stale rescue cues`() = runTest {
        // Verify TCQ3 binary frame backfill bit encoding
        val liveFrame = encodeV3AudioFrame(1, 7L, ByteArray(64), AudioTrackKind.MIC, 12345L, isBackfill = false)
        val backfillFrame = encodeV3AudioFrame(1, 7L, ByteArray(64), AudioTrackKind.MIC, 12345L, isBackfill = true)
        assertEquals(AudioTrackKind.MIC.wireId, liveFrame[20])
        assertEquals((AudioTrackKind.MIC.wireId.toInt() or TRACK_FLAG_BACKFILL).toByte(), backfillFrame[20])

        val kek = KeyGenerator.getInstance("AES").apply { init(256) }.generateKey()
        val spool = EncryptedAudioDiskSpool(
            spoolDir = File(tempDir, "session_offline_spool"),
            injectedKekForTests = kek,
        )
        val ringBuffer = BoundedPcmRingBuffer(maxBytes = 64 * 1024 * 1024, diskSpool = spool)

        // Enroll 40-dim logmel-prosody-v3 Owner voiceprint and verify parity + session_start serialization
        val ownerSpeech30s = syntheticVoicePcm(f0Hz = 115.0, formant1Hz = 420.0, formant2Hz = 1200.0, durationMs = 30_000)
        val enroller = OwnerVoiceprintEnroller(modelVersion = OnDeviceVoiceprintExtractor.MODEL_LOGMEL_PROSODY_V3)
        enroller.appendPcm(ownerSpeech30s)
        assertTrue(enroller.isReady)
        val ownerEmb40 = enroller.finalizeEmbedding()
        assertNotNull(ownerEmb40)
        assertEquals(40, ownerEmb40!!.size)

        // Gain invariance check on Android 40-dim extractor (loud vs 12% quiet)
        val ownerQuiet2s = syntheticVoicePcm(f0Hz = 115.0, formant1Hz = 420.0, formant2Hz = 1200.0, durationMs = 2_200, gain = 0.12)
        val client2s = syntheticVoicePcm(f0Hz = 245.0, formant1Hz = 980.0, formant2Hz = 2750.0, durationMs = 2_200, gain = 0.65)
        assertEquals(
            SpeakerRole.OWNER,
            OnDeviceVoiceprintExtractor.classify(ownerQuiet2s, 2_200L, ownerEmb40).role,
        )
        assertEquals(
            SpeakerRole.INTERLOCUTOR,
            OnDeviceVoiceprintExtractor.classify(client2s, 2_200L, ownerEmb40).role,
        )

        val profileRepo = SellerProfileRepository(db.sellerProfileDao())
        profileRepo.saveVoiceprintEmbedding(ownerEmb40)
        val shadowCoordinator = ShadowModeCoordinator(
            shadowLogDao = db.shadowLogDao(),
            utteranceDao = db.utteranceDao(),
            sellerProfileRepository = profileRepo,
        )
        val shadowOutcomes = mutableListOf<String>()
        var monoClockMs = 10_000L
        val audio = FakeAudioSource()
        val gateway = Slice3FakeGateway()
        val vadCfg = VadConfig(speechThreshold = 0.5f, preSpeechFrames = 0, postSpeechFrames = 1, streamEmitChunkFrames = 1)

        val controller = SessionController(
            audioSource = audio,
            gatewayClient = gateway,
            sessionDao = db.sessionDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            sellerProfileRepository = profileRepo,
            vadSegmenter = VadSegmenter(RmsEnergySpeechDetector(1000f), vadCfg),
            pcmBuffer = ringBuffer,
            backoffPolicy = ExponentialBackoffPolicy(initialDelayMs = 1_000L, maxDelayMs = 2_000L),
            clockMs = { 1_797_100_000_000L + monoClockMs },
            ageClockMs = { monoClockMs },
            backfillAgeThresholdMs = 4_000L,
            tickIntervalMs = 0L,
            onUtterancePersisted = { utt ->
                val out = shadowCoordinator.processUtteranceInShadow(utt)
                shadowOutcomes.add("${utt.utteranceId}:${out.decision.effectiveRole}:${out.decision.decisionSource}")
            },
            ownerVoiceprintProvider = { ownerEmb40 to OnDeviceVoiceprintExtractor.MODEL_LOGMEL_PROSODY_V3 },
        )

        // Verify OkHttpGatewayClient wire JSON includes owner_voiceprint + owner_voiceprint_model
        val startJson = OkHttpGatewayClient("ws://127.0.0.1:8000").buildSessionStartJson(
            profile = SellerProfile(),
            contextVersion = 1,
            protocolVersion = 3,
            ownerVoiceprint = ownerEmb40,
            ownerVoiceprintModel = OnDeviceVoiceprintExtractor.MODEL_LOGMEL_PROSODY_V3,
        )
        val parsedStart = Json.parseToJsonElement(startJson).jsonObject
        assertEquals(40, parsedStart["owner_voiceprint"]?.jsonArray?.size)
        assertEquals("logmel-prosody-v3", parsedStart["owner_voiceprint_model"]?.jsonPrimitive?.content)

        controller.startSession(this, "sess_backfill")
        advanceUntilIdle()
        assertEquals(40, gateway.lastVoiceprint?.size)
        assertEquals("logmel-prosody-v3", gateway.lastVoiceprintModel)

        // Enter elevator offline drop -> record speech at historical wall timestamp -> spool to encrypted disk
        gateway.channel?.trySend(GatewayEvent.Disconnected("elevator_offline"))
        advanceTimeBy(50L)
        val loud = ByteArray(1024) { if (it % 2 == 1) 0x40 else 0x00 }
        val historicalWallMs = 1_797_100_010_500L
        audio.frames.emit(AudioFrame(loud, timestampMs = historicalWallMs, track = AudioTrackKind.MIC))
        advanceTimeBy(20L)
        assertTrue("Expected encrypted bytes on disk during offline outage", controller.uiState.value.diskSpoolBytes > 0L)

        // Advance 30 seconds in elevator before reconnect completes
        monoClockMs += 30_000L
        advanceTimeBy(1_200L)
        advanceUntilIdle()

        // Encrypted disk spool drained cleanly to 0 bytes, and frame was transmitted with isBackfill = true!
        assertEquals(0L, spool.measuredDirectoryBytes())
        assertEquals(0L, controller.uiState.value.diskSpoolBytes)
        assertTrue(gateway.sentAudio.isNotEmpty())
        assertTrue(gateway.sentAudio.all { it.isBackfill })
        assertEquals(historicalWallMs + 32L, gateway.sentAudio.first().captureWallMs)

        // Gateway emits backfilled transcript -> persisted in Room with historical captureWallMs & speakerRole,
        // ZERO live shadow/rescue trigger!
        gateway.channel?.trySend(
            GatewayEvent.UtteranceReceived(
                utteranceId = "utt_hist_backfill",
                text = "电梯里客户问你们太贵能不能打折",
                startMs = 0L,
                endMs = 1_800L,
                isFinal = true,
                track = "mic",
                speaker = "interlocutor",
                speakerConfidence = 0.91f,
                captureWallMs = historicalWallMs,
                topicEpoch = 1,
                isBackfill = true,
            ),
        )
        advanceUntilIdle()

        val savedHist = db.utteranceDao().listForSession("sess_backfill").single { it.utteranceId == "utt_hist_backfill" }
        assertEquals("INTERLOCUTOR", savedHist.speakerRole)
        assertEquals(historicalWallMs, savedHist.captureWallMs)
        assertTrue("Backfill utterance MUST NOT trigger live rescue shadow pipeline", shadowOutcomes.isEmpty())
        assertEquals(listOf("[离线回补] 电梯里客户问你们太贵能不能打折"), controller.uiState.value.liveTranscriptLines)

        // Subsequent live utterance with server speaker attribution updates UI & preserves server speaker decision!
        gateway.channel?.trySend(
            GatewayEvent.UtteranceReceived(
                utteranceId = "utt_live_owner",
                text = "我们走标准年度服务包报价",
                startMs = 1_800L,
                endMs = 3_600L,
                isFinal = true,
                track = "mic",
                speaker = "owner",
                speakerConfidence = 0.89f,
                captureWallMs = historicalWallMs + 30_000L,
                topicEpoch = 1,
                isBackfill = false,
            ),
        )
        advanceUntilIdle()
        assertEquals(listOf("utt_live_owner:OWNER:gateway_speaker_v3"), shadowOutcomes)
        assertEquals("[我] 我们走标准年度服务包报价", controller.uiState.value.liveTranscriptLines.last())

        controller.endSession()
        advanceUntilIdle()
    }


    @Test
    fun `all-day resident telemetry maps and gap trackers stay strictly bounded under 1200 non-final partials`() = runTest {
        val gateway = Slice3FakeGateway()
        val controller = SessionController(
            audioSource = FakeAudioSource(),
            gatewayClient = gateway,
            sessionDao = db.sessionDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            sellerProfileRepository = SellerProfileRepository(db.sellerProfileDao()),
            tickIntervalMs = 0L,
        )
        controller.startSession(this, "sess_lru_soak")
        advanceUntilIdle()

        for (i in 1..1_200) {
            gateway.channel?.trySend(
                GatewayEvent.UtteranceReceived(
                    utteranceId = "partial_only_$i",
                    text = "流式临时识别片段 $i",
                    startMs = i * 10L,
                    endMs = i * 10L + 5L,
                    isFinal = false,
                    stability = 0.9,
                ),
            )
            gateway.channel?.trySend(
                GatewayEvent.TelemetryReceived(
                    traceId = "unmatched_asr_$i",
                    stage = "asr_final",
                    tsMs = 1000L + i,
                    elapsedMs = 12.0,
                ),
            )
            gateway.channel?.trySend(
                GatewayEvent.TelemetryReceived(
                    traceId = "trace_llm_$i",
                    stage = "llm_first_token",
                    tsMs = 2000L + i,
                    elapsedMs = 80.0,
                ),
            )
        }
        gateway.channel?.trySend(
            GatewayEvent.AudioGap(
                streamEpoch = 1,
                fromSeq = 1L,
                toSeq = 50_000L,
                reason = "simulated_massive_gap",
            ),
        )
        advanceUntilIdle()

        assertTrue(controller.trackedUtteranceTelemetryCount <= SessionController.MAX_UTTERANCE_TELEMETRY)
        assertTrue(controller.trackedPendingAsrFinalCount <= SessionController.MAX_UTTERANCE_TELEMETRY)
        assertTrue(controller.trackedTelemetryTraceCount <= SessionController.MAX_TELEMETRY_TRACES)
        assertTrue(controller.trackedReportedGapCount <= SessionController.MAX_REPORTED_GAP_SEQS)
        // Re-sending an overlapping gap range MUST NOT double-count reported gaps!
        val beforeRepeatGapCount = controller.trackedReportedGapCount
        gateway.channel?.trySend(
            GatewayEvent.AudioGap(
                streamEpoch = 1,
                fromSeq = 1L,
                toSeq = 50_000L,
                reason = "duplicate_massive_gap",
            ),
        )
        advanceUntilIdle()
        assertEquals(beforeRepeatGapCount, controller.trackedReportedGapCount)

        controller.endSession()
        advanceUntilIdle()
    }


    @Test
    fun `round 1 regressions snooze end restores ambient, in-flight insight suppressed on snooze, and recovered banner clears`() = runTest {
        val gateway = Slice3FakeGateway()
        val insightGate = CompletableDeferred<Unit>()
        val alerts = mutableListOf<String>()
        val controller = SessionController(
            audioSource = FakeAudioSource(),
            gatewayClient = gateway,
            sessionDao = db.sessionDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            sellerProfileRepository = SellerProfileRepository(db.sellerProfileDao()),
            tickIntervalMs = 0L,
            onInsightCardReceived = {
                insightGate.await()
                true
            },
            onProactiveAlert = { title, _ -> alerts.add(title) },
        )

        // 1) Recover orphaned session -> banner shows recovery -> manual resume clears recoveredPausedSessionId
        db.sessionDao().upsert(
            SessionEntity(
                sessionId = "sess_orphan_r1",
                title = "Orphaned",
                status = SessionStatus.ACTIVE.name,
                pauseReason = PauseReason.NONE.name,
                startedAtMs = 1_000L,
            ),
        )
        val recoveredId = controller.recoverOrphanedActiveSessions()
        assertEquals("sess_orphan_r1", recoveredId)
        assertEquals("sess_orphan_r1", controller.uiState.value.recoveredPausedSessionId)
        assertTrue(statusBanner(controller.uiState.value.session, controller.uiState.value.recoveredPausedSessionId, false).contains("恢复"))

        assertTrue(controller.resumeManual(this))
        advanceUntilIdle()
        assertNull(controller.uiState.value.recoveredPausedSessionId)
        controller.setAutoResumeEligible(false)
        assertFalse(controller.uiState.value.willAutoResumeOnClear)

        // 2) In-flight InsightCardReceived suspended during DB write -> user snoozes -> card MUST NOT surface or alert!
        val cardJob = launch {
            gateway.channel?.trySend(
                GatewayEvent.InsightCardReceived(
                    SecondBrainInsightCard(
                        cardId = "card_race_1",
                        traceId = "tr_race_1",
                        sessionId = "sess_orphan_r1",
                        triggerTurnId = "turn_1",
                        kind = "voice_answer",
                        headline = "竞品对比",
                        summary = "不应在静音后弹出",
                        keyPoints = listOf("点1"),
                        suggestedAction = "忽略",
                        contextVersion = 1,
                        createdAtMs = 2_000L,
                        channel = "slow",
                    ),
                ),
            )
        }
        runCurrent()
        controller.snoozeAmbientFor(15 * 60_000L)
        runCurrent()
        insightGate.complete(Unit)
        cardJob.join()
        runCurrent()
        assertTrue("Snoozed session must drop in-flight insight card", controller.uiState.value.insightCards.none { it.cardId == "card_race_1" })
        assertTrue("Snoozed session must not post proactive alert", alerts.isEmpty())

        // 3) Ending a snoozed session MUST restore user's preferred ambientAutoEnabled=true & AUTO_LIVE!
        assertFalse(controller.uiState.value.ambientAutoEnabled)
        controller.endSession()
        advanceUntilIdle()
        assertTrue(controller.uiState.value.ambientAutoEnabled)
        assertEquals(AutoGateMode.AUTO_LIVE, controller.uiState.value.autoGateMode)
        assertNull(controller.uiState.value.ambientSnoozeUntilMs)
    }

    @Test
    fun `round 1 regressions ACK-paced flush delivers 90 offline chunks without dropping and block cap stays bounded`() = runTest {
        val kek = KeyGenerator.getInstance("AES").apply { init(256) }.generateKey()
        val spoolDir = File(tempDir, "ack_paced_spool")
        val spool = EncryptedAudioDiskSpool(
            spoolDir = spoolDir,
            maxDiskBytes = 512L * 1024L,
            segmentTargetBytes = 64 * 1024,
            injectedKekForTests = kek,
        )
        val ringBuffer = BoundedPcmRingBuffer(maxBytes = 512 * 1024, diskSpool = spool)
        val gateway = Slice3FakeGateway()
        val audio = FakeAudioSource()
        val controller = SessionController(
            audioSource = audio,
            gatewayClient = gateway,
            sessionDao = db.sessionDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            sellerProfileRepository = SellerProfileRepository(db.sellerProfileDao()),
            pcmBuffer = ringBuffer,
            backoffPolicy = ExponentialBackoffPolicy(initialDelayMs = 500L, maxDelayMs = 1_000L),
            tickIntervalMs = 0L,
        )
        controller.startSession(this, "sess_paced_flush")
        advanceUntilIdle()

        // Disconnect and enqueue 90 chunks (> MAX_INFLIGHT_FLUSH_UNACKED=64) into encrypted disk spool
        gateway.channel?.trySend(GatewayEvent.Disconnected("tunnel_outage"))
        advanceTimeBy(50L)
        for (seq in 1L..90L) {
            ringBuffer.enqueue(
                chunk = ByteArray(1024) { (seq.toInt() + it).toByte() },
                captureStartMs = seq * 32L,
                captureEndMs = seq * 32L + 32L,
                audioSeq = seq,
                track = AudioTrackKind.MIC,
                bufferedAtClockMs = 1_000L,
            )
        }
        assertTrue(spool.measuredDirectoryBytes() <= spool.maxDiskBytes)
        assertEquals(90 * 1024, ringBuffer.bufferedBytes)

        // Reconnect: flushJob must pace against AudioAck on eventsJob and deliver all 90 chunks in strict order!
        advanceTimeBy(600L)
        advanceUntilIdle()
        assertEquals(0, ringBuffer.bufferedBytes)
        assertEquals(0L, spool.measuredDirectoryBytes())
        assertEquals((1L..90L).toList(), gateway.sentAudio.map { it.audioSeq })

        controller.endSession()
        advanceUntilIdle()
    }

    @Test
    fun `round 2 regressions ACK timeout requeues unacked audio, topic reset serializes behind replay, and endSession drains spool`() = runTest {
        // 1) P1-01: Withhold ACKs for 64 chunks -> advance past 15s ACK timeout -> reconnect retransmits 1..64 before 65..70!
        val gateway1 = Slice3FakeGateway().apply { autoAckOnSend = false }
        val ring1 = BoundedPcmRingBuffer(maxBytes = 512 * 1024)
        val controller1 = SessionController(
            audioSource = FakeAudioSource(),
            gatewayClient = gateway1,
            sessionDao = db.sessionDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            sellerProfileRepository = SellerProfileRepository(db.sellerProfileDao()),
            pcmBuffer = ring1,
            backoffPolicy = ExponentialBackoffPolicy(initialDelayMs = 500L, maxDelayMs = 1_000L),
            tickIntervalMs = 0L,
        )
        controller1.startSession(this, "sess_r2_ack_timeout")
        advanceUntilIdle()
        gateway1.channel?.trySend(GatewayEvent.Disconnected("drop_before_replay"))
        advanceTimeBy(50L)
        for (seq in 1L..70L) {
            ring1.enqueue(ByteArray(1024), seq * 32L, seq * 32L + 32L, audioSeq = seq, track = AudioTrackKind.MIC, bufferedAtClockMs = 1_000L)
        }
        // Reconnect starts replay, sends 1..64, then stalls waiting for ACK
        advanceTimeBy(600L)
        runCurrent()
        assertEquals(64, gateway1.sentAudio.size)
        // Advance past 15s ACK timeout -> must requeue 1..64 & schedule reconnect!
        gateway1.autoAckOnSend = true
        advanceTimeBy(SessionController.FLUSH_ACK_WAIT_TIMEOUT_MS + 1_500L)
        advanceUntilIdle()
        // Replacement connection must retransmit 1..64 followed by 65..70!
        val secondConnSeqs = gateway1.sentAudio.drop(64).map { it.audioSeq }
        assertEquals((1L..70L).toList(), secondConnSeqs)
        controller1.endSession()
        advanceUntilIdle()

        // 2) P1-02 & P1-03: Topic reset while paused at 64 serializes behind replay; endSession drains remaining spool!
        val gateway2 = Slice3FakeGateway().apply { autoAckOnSend = false }
        val ring2 = BoundedPcmRingBuffer(maxBytes = 512 * 1024)
        val controller2 = SessionController(
            audioSource = FakeAudioSource(),
            gatewayClient = gateway2,
            sessionDao = db.sessionDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            sellerProfileRepository = SellerProfileRepository(db.sellerProfileDao()),
            pcmBuffer = ring2,
            backoffPolicy = ExponentialBackoffPolicy(initialDelayMs = 500L, maxDelayMs = 1_000L),
            endSessionFlushTimeoutMs = 4_000L,
            tickIntervalMs = 0L,
        )
        controller2.startSession(this, "sess_r2_topic_and_end")
        advanceUntilIdle()
        gateway2.channel?.trySend(GatewayEvent.Disconnected("drop_for_topic_test"))
        advanceTimeBy(50L)
        for (seq in 1L..70L) {
            ring2.enqueue(ByteArray(1024), seq * 32L, seq * 32L + 32L, audioSeq = seq, track = AudioTrackKind.MIC, topicEpoch = 1, contextVersion = 1, bufferedAtClockMs = 1_000L)
        }
        advanceTimeBy(600L)
        runCurrent()
        assertEquals(64, gateway2.sentAudio.size)

        // Advance topic while replay is suspended at 64: wire reset MUST NOT overtake chunks 65..70!
        controller2.advanceTopicContext()
        runCurrent()
        assertTrue(gateway2.wireTimeline.none { it.startsWith("ctx:2:reset=true") })

        // Begin endSession() while still suspended at 64, then release ACKs within budget!
        val endJob = launch { controller2.endSession() }
        runCurrent()
        gateway2.autoAckOnSend = true
        gateway2.channel?.trySend(GatewayEvent.AudioAck(streamEpoch = 2, ackedSeq = 64L))
        advanceUntilIdle()
        endJob.join()

        val idxChunk70 = gateway2.wireTimeline.indexOf("audio:70")
        val idxTopicReset = gateway2.wireTimeline.indexOf("ctx:2:reset=true:epoch=2")
        val idxSessionEnd = gateway2.wireTimeline.indexOf("session_end")
        assertTrue("Expected audio:70 before topic reset, got ${gateway2.wireTimeline.takeLast(12)}", idxChunk70 in 0 until idxTopicReset)
        assertTrue("Expected topic reset before session_end", idxTopicReset in 0 until idxSessionEnd)
        val savedEnd = db.sessionDao().getById("sess_r2_topic_and_end")!!
        assertEquals("COMPLETE", savedEnd.deliveryStatus)
    }

    private fun containsSubsequence(haystack: ByteArray, needle: ByteArray): Boolean {
        if (needle.isEmpty() || haystack.size < needle.size) return false
        outer@ for (i in 0..(haystack.size - needle.size)) {
            for (j in needle.indices) {
                if (haystack[i + j] != needle[j]) continue@outer
            }
            return true
        }
        return false
    }

    private fun syntheticVoicePcm(
        f0Hz: Double,
        formant1Hz: Double,
        formant2Hz: Double,
        durationMs: Int,
        gain: Double = 0.55,
        sampleRateHz: Int = 16_000,
    ): ByteArray {
        val samples = (sampleRateHz * durationMs) / 1000
        val out = ByteArray(samples * 2)
        for (n in 0 until samples) {
            val t = n.toDouble() / sampleRateHz.toDouble()
            var sig = 0.0
            for (h in 1..28) {
                val freq = f0Hz * h.toDouble()
                if (freq >= 7600.0) break
                val d1 = (freq - formant1Hz) / (0.18 * formant1Hz)
                val d2 = (freq - formant2Hz) / (0.18 * formant2Hz)
                val env = 0.015 + kotlin.math.exp(-0.5 * d1 * d1) + 0.9 * kotlin.math.exp(-0.5 * d2 * d2)
                sig += (env / Math.pow(h.toDouble(), 0.9)) * sin(2.0 * PI * freq * t)
            }
            val syllableEnv = 0.65 + 0.35 * sin(2.0 * PI * 3.2 * t)
            val pcmVal = (sig * syllableEnv * gain * 8500.0).toInt().coerceIn(-32767, 32767)
            out[n * 2] = (pcmVal and 0xFF).toByte()
            out[n * 2 + 1] = ((pcmVal shr 8) and 0xFF).toByte()
        }
        return out
    }
}
