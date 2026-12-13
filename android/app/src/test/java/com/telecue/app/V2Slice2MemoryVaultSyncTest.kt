package com.telecue.app

import android.content.Context
import androidx.room.Room
import androidx.test.core.app.ApplicationProvider
import com.telecue.app.audio.AudioCaptureConfig
import com.telecue.app.audio.AudioFrame
import com.telecue.app.audio.AudioStreamSource
import com.telecue.app.data.SellerProfileRepository
import com.telecue.app.data.db.CueEntity
import com.telecue.app.data.db.SessionEntity
import com.telecue.app.data.db.TelecueDatabase
import com.telecue.app.data.db.UtteranceEntity
import com.telecue.app.domain.CommitmentCandidate
import com.telecue.app.domain.CommitmentStatus
import com.telecue.app.domain.SellerProfile
import com.telecue.app.network.GatewayClient
import com.telecue.app.network.GatewayConnectionHandle
import com.telecue.app.network.GatewayEvent
import com.telecue.app.network.GatewayMemorySyncBatch
import com.telecue.app.network.OkHttpGatewayClient
import com.telecue.app.network.SecondBrainInsightCard
import com.telecue.app.network.SyncedInsightCardDelta
import com.telecue.app.network.SyncedSecondBrainMemory
import com.telecue.app.review.DailyMemoryRepository
import com.telecue.app.review.OkHttpReviewGatewayApi
import com.telecue.app.review.ReviewGatewayApi
import com.telecue.app.review.SellerReviewRepository
import com.telecue.app.review.SessionReviewData
import com.telecue.app.review.SharedPrefsMemorySyncCursorStore
import com.telecue.app.session.SessionController
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.async
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.emptyFlow
import kotlinx.coroutines.flow.receiveAsFlow
import kotlinx.coroutines.test.advanceUntilIdle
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

private class SilentAudioSource : AudioStreamSource {
    override val sourceName: String = "silent"
    override fun capture(config: AudioCaptureConfig): Flow<AudioFrame> = emptyFlow()
    override fun stop() = Unit
}

private class MemoryPushFakeGateway : GatewayClient {
    val eventsChannel = Channel<GatewayEvent>(Channel.UNLIMITED)

    override suspend fun connect(
        sessionId: String,
        sellerProfile: SellerProfile,
        contextVersion: Int,
    ): GatewayConnectionHandle = GatewayConnectionHandle(sessionId, 1L, eventsChannel.receiveAsFlow())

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
    ): GatewayConnectionHandle {
        eventsChannel.trySend(GatewayEvent.Connected)
        eventsChannel.trySend(GatewayEvent.SessionAck(sessionId, contextVersion, protocolVersion, streamEpoch))
        return GatewayConnectionHandle(sessionId, 1L, eventsChannel.receiveAsFlow())
    }

    override suspend fun sendAudio(pcm16: ByteArray): Boolean = true
    override suspend fun triggerManualCue(traceId: String, triggerUtteranceId: String?, contextVersion: Int) = Unit
    override suspend fun updateContextVersion(contextVersion: Int) = Unit
    override suspend fun endSession() {
        eventsChannel.trySend(GatewayEvent.SessionEnded("sess_live", 0L, 0))
    }
    override fun disconnect() = Unit
}

@OptIn(ExperimentalCoroutinesApi::class)
@RunWith(RobolectricTestRunner::class)
class V2Slice2MemoryVaultSyncTest {
    private lateinit var db: TelecueDatabase
    private lateinit var cursorStore: SharedPrefsMemorySyncCursorStore
    private lateinit var memoryRepo: DailyMemoryRepository

    @Before
    fun setUp() {
        val ctx = ApplicationProvider.getApplicationContext<Context>()
        val prefs = ctx.getSharedPreferences("telecue_slice2_sync_test", Context.MODE_PRIVATE)
        prefs.edit().clear().commit()
        cursorStore = SharedPrefsMemorySyncCursorStore(prefs)
        db = Room.inMemoryDatabaseBuilder(ctx, TelecueDatabase::class.java)
            .allowMainThreadQueries()
            .setQueryExecutor(Runnable::run)
            .setTransactionExecutor(Runnable::run)
            .build()
        memoryRepo = DailyMemoryRepository(
            sessionDao = db.sessionDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            shadowLogDao = db.shadowLogDao(),
            sessionReviewDao = db.sessionReviewDao(),
            reviewJobDao = db.reviewJobDao(),
            commitmentLedgerDao = db.commitmentLedgerDao(),
            memoryFactDao = db.memoryFactDao(),
            dailyReviewDao = db.dailyReviewDao(),
            database = db,
            syncCursorStore = cursorStore,
        )
    }

    @After
    fun tearDown() {
        db.close()
    }

    @Test
    fun `ws memory_saved parses and persists into Room with live banner and one-tap revoke`() = runTest {
        val wsClient = OkHttpGatewayClient("ws://127.0.0.1:8000")
        val rawWs = """
            {
              "type": "memory_saved",
              "memory": {
                "memory_id": "mem_ai_geo_01",
                "cursor_seq": 5,
                "session_id": "sess_live",
                "contributing_session_ids": ["sess_live"],
                "category": "client_project",
                "title": "出海B2B机械客户AI改造与GEO诉求",
                "summary": "客户计划升级外贸销售线索AI清洗流并重建独立站GEO权威内容",
                "tags": ["AI改造", "独立站", "GEO"],
                "source_track": "mic",
                "source_utterance_ids": ["utt_1"],
                "source_quote": "外贸线索AI清洗和独立站GEO",
                "trust_level": "session_memory",
                "status": "active",
                "created_at_ms": 1765600001000,
                "updated_at_ms": 1765600001000
              }
            }
        """.trimIndent()
        val parsed = wsClient.parseGatewayMessage(rawWs) as? GatewayEvent.MemorySavedReceived
        assertNotNull(parsed)
        assertEquals("mem_ai_geo_01", parsed!!.memory.memoryId)
        assertEquals("client_project", parsed.memory.category)

        val fakeGw = MemoryPushFakeGateway()
        val controller = SessionController(
            audioSource = SilentAudioSource(),
            gatewayClient = fakeGw,
            sessionDao = db.sessionDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            sellerProfileRepository = SellerProfileRepository(db.sellerProfileDao()),
            tickIntervalMs = 0L,
            onMemorySavedReceived = { mem -> memoryRepo.applyLiveSyncedMemory(mem) },
        )

        controller.startSession(this, "sess_live")
        advanceUntilIdle()
        fakeGw.eventsChannel.trySend(parsed)
        advanceUntilIdle()

        assertEquals("出海B2B机械客户AI改造与GEO诉求", controller.uiState.value.latestAutoSavedMemory?.title)
        val stored = db.memoryFactDao().getById("mem_ai_geo_01")
        assertNotNull(stored)
        assertEquals("second_brain", stored!!.scopeId)
        assertTrue(stored.summary.contains("[客户/项目]"))
        assertTrue(stored.summary.contains("#AI改造"))

        // Offline one-tap revoke wipes Room row immediately and queues pending revoke outbox
        memoryRepo.revokeMemoryFact("mem_ai_geo_01", gatewayApi = null)
        controller.clearLatestAutoSavedMemory("mem_ai_geo_01")
        assertNull(db.memoryFactDao().getById("mem_ai_geo_01"))
        assertNull(controller.uiState.value.latestAutoSavedMemory)
        assertTrue("mem_ai_geo_01" in cursorStore.getPendingRevokedMemories())

        // [P3-3] Late WS push for a locally revoked memory MUST NOT re-show the auto-saved banner!
        fakeGw.eventsChannel.trySend(parsed)
        advanceUntilIdle()
        assertNull(controller.uiState.value.latestAutoSavedMemory)
        assertNull(db.memoryFactDao().getById("mem_ai_geo_01"))

        controller.endSession()
    }

    @Test
    fun `incremental cursor sync paginates, flushes offline session deletes and revokes, and blocks zombie resurrection`() = runTest {
        db.sessionDao().upsert(SessionEntity("sess_del", "Deleted", "ENDED", "NONE", 1000L, 2000L))
        db.sessionDao().upsert(SessionEntity("sess_keep", "Kept", "ENDED", "NONE", 3000L, 4000L))

        // Offline user deletes sess_del and revokes mem_revoked_offline
        memoryRepo.deleteSessionCascade("sess_del", nowMs = 5000L)
        memoryRepo.revokeMemoryFact("mem_revoked_offline", gatewayApi = null)

        val flushedDeletedSessions = mutableListOf<String>()
        val flushedRevokedMemories = mutableListOf<String>()
        val httpParser = OkHttpReviewGatewayApi("http://127.0.0.1:8000")

        val page1Json = """
            {
              "memories": [
                {
                  "memory_id": "mem_zombie_del",
                  "cursor_seq": 1,
                  "session_id": "sess_del",
                  "contributing_session_ids": ["sess_del"],
                  "category": "client_project",
                  "title": "已删会话记忆",
                  "summary": "绝不能复活",
                  "tags": [],
                  "source_quote": "quote",
                  "status": "active",
                  "created_at_ms": 1500,
                  "updated_at_ms": 1500
                },
                {
                  "memory_id": "mem_revoked_offline",
                  "cursor_seq": 2,
                  "session_id": "sess_keep",
                  "contributing_session_ids": ["sess_keep"],
                  "category": "knowledge_insight",
                  "title": "离线已撤销记忆",
                  "summary": "绝不能复活",
                  "tags": [],
                  "source_quote": "quote",
                  "status": "active",
                  "created_at_ms": 3100,
                  "updated_at_ms": 3100
                },
                {
                  "memory_id": "mem_merged_tainted_uncleaned",
                  "cursor_seq": 3,
                  "session_id": "sess_del",
                  "contributing_session_ids": ["sess_del", "sess_keep"],
                  "category": "client_project",
                  "title": "未清洗的合并载荷必须拦截",
                  "summary": "包含已删会话私密内容绝不可重绑到存活会话",
                  "tags": ["独立站"],
                  "source_quote": "已删私密内容",
                  "status": "active",
                  "created_at_ms": 3400,
                  "updated_at_ms": 3450
                },
                {
                  "memory_id": "mem_merged_surviving",
                  "cursor_seq": 4,
                  "session_id": "sess_keep",
                  "contributing_session_ids": ["sess_keep"],
                  "category": "client_project",
                  "title": "跨会话合并独立站GEO客户",
                  "summary": "保留存活会话贡献的GEO策略要点",
                  "tags": ["独立站", "GEO"],
                  "source_quote": "GEO策略要点",
                  "status": "active",
                  "created_at_ms": 3500,
                  "updated_at_ms": 3600
                }
              ],
              "cards": [
                {
                  "card_id": "card_del",
                  "cursor_seq": 4,
                  "session_id": "sess_del",
                  "headline": "已删会话卡片",
                  "summary": "不应进入收件箱",
                  "status": "active",
                  "created_at_ms": 1800,
                  "updated_at_ms": 1800
                },
                {
                  "card_id": "card_keep",
                  "cursor_seq": 5,
                  "session_id": "sess_keep",
                  "headline": "GEO内容结构化洞察",
                  "summary": "用权威问答与一手案例提升AI引用率",
                  "key_points": ["一手数据锚点", "清晰实体关系"],
                  "suggested_action": "整理3个AI改造标杆案例",
                  "status": "active",
                  "created_at_ms": 3800,
                  "updated_at_ms": 3800
                }
              ],
              "next_cursor": 5,
              "has_more": true
            }
        """.trimIndent()

        val page2Json = """
            {
              "memories": [
                {
                  "memory_id": "mem_to_be_revoked_by_server",
                  "cursor_seq": 6,
                  "session_id": "sess_keep",
                  "contributing_session_ids": ["sess_keep"],
                  "category": "action_todo",
                  "title": "临时待办",
                  "summary": "稍后被服务端撤销",
                  "tags": [],
                  "status": "active",
                  "created_at_ms": 3900,
                  "updated_at_ms": 3900
                }
              ],
              "cards": [],
              "next_cursor": 6,
              "has_more": false
            }
        """.trimIndent()

        val page3TombstoneJson = """
            {
              "memories": [
                {
                  "memory_id": "mem_to_be_revoked_by_server",
                  "cursor_seq": 7,
                  "session_id": "sess_keep",
                  "status": "revoked",
                  "created_at_ms": 3900,
                  "updated_at_ms": 4500
                }
              ],
              "cards": [
                {
                  "card_id": "card_keep",
                  "cursor_seq": 8,
                  "session_id": "sess_keep",
                  "status": "revoked",
                  "created_at_ms": 3800,
                  "updated_at_ms": 4600
                }
              ],
              "next_cursor": 8,
              "has_more": false
            }
        """.trimIndent()

        var allowTombstoneWave = false
        val fakeApi = object : ReviewGatewayApi {
            override suspend fun fetchReview(
                sessionId: String,
                utterances: List<UtteranceEntity>,
                cues: List<CueEntity>,
                profile: SellerProfile,
            ): SessionReviewData? = null

            override suspend fun deleteGatewaySession(sessionId: String): Boolean {
                flushedDeletedSessions.add(sessionId)
                return true
            }

            override suspend fun revokeMemory(memoryId: String): Boolean {
                flushedRevokedMemories.add(memoryId)
                return true
            }

            override suspend fun fetchMemorySync(afterCursor: Long, limit: Int): GatewayMemorySyncBatch? =
                when {
                    afterCursor == 0L -> httpParser.parseMemorySyncBatch(page1Json, 0L)
                    afterCursor == 5L -> httpParser.parseMemorySyncBatch(page2Json, 5L)
                    afterCursor == 6L && allowTombstoneWave -> httpParser.parseMemorySyncBatch(page3TombstoneJson, 6L)
                    else -> GatewayMemorySyncBatch(nextCursor = afterCursor, hasMore = false)
                }
        }

        val controller = SessionController(
            audioSource = SilentAudioSource(),
            gatewayClient = MemoryPushFakeGateway(),
            sessionDao = db.sessionDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            sellerProfileRepository = SellerProfileRepository(db.sellerProfileDao()),
        )

        val applied = memoryRepo.syncFromGateway(
            gatewayApi = fakeApi,
            onCardsSynced = { active, revoked -> controller.applySyncedInsightCards(active, revoked) },
        )
        assertEquals(2, applied)
        assertEquals(listOf("sess_del"), flushedDeletedSessions)
        assertEquals(listOf("mem_revoked_offline"), flushedRevokedMemories)
        assertTrue(cursorStore.getPendingDeletedSessions().isEmpty())
        assertTrue(cursorStore.getPendingRevokedMemories().isEmpty())
        assertEquals(6L, cursorStore.getCursor())

        // Zombie items from deleted session, offline-revoked memory, or uncleaned A+B tainted merge MUST NOT exist!
        assertNull(db.memoryFactDao().getById("mem_zombie_del"))
        assertNull(db.memoryFactDao().getById("mem_revoked_offline"))
        assertNull(db.memoryFactDao().getById("mem_merged_tainted_uncleaned"))

        // Cross-session merged memory rebound its primary sessionId to surviving "sess_keep"!
        val surviving = db.memoryFactDao().getById("mem_merged_surviving")
        assertNotNull(surviving)
        assertEquals("sess_keep", surviving!!.sessionId)
        assertNotNull(db.memoryFactDao().getById("mem_to_be_revoked_by_server"))

        // Only card_keep (not card_del) entered SessionController insightCards!
        assertEquals(listOf("card_keep"), controller.uiState.value.insightCards.map { it.cardId })

        // Wave 2: Server revokes mem_to_be_revoked_by_server & card_keep
        allowTombstoneWave = true
        memoryRepo.syncFromGateway(
            gatewayApi = fakeApi,
            onCardsSynced = { active, revoked -> controller.applySyncedInsightCards(active, revoked) },
        )
        assertEquals(8L, cursorStore.getCursor())
        assertNull(db.memoryFactDao().getById("mem_to_be_revoked_by_server"))
        assertTrue(controller.uiState.value.insightCards.isEmpty())

        // [P2-2] When a session delete fails to flush (offline/5xx), sync aborts pagination instead of pulling uncleaned merged rows!
        memoryRepo.deleteSessionCascade("sess_keep", nowMs = 9000L)
        val failingDeleteApi = object : ReviewGatewayApi {
            override suspend fun fetchReview(
                sessionId: String,
                utterances: List<UtteranceEntity>,
                cues: List<CueEntity>,
                profile: SellerProfile,
            ): SessionReviewData? = null

            override suspend fun deleteGatewaySession(sessionId: String): Boolean = false

            override suspend fun fetchMemorySync(afterCursor: Long, limit: Int): GatewayMemorySyncBatch? {
                if (limit == 1) {
                    return GatewayMemorySyncBatch(vaultId = "", nextCursor = afterCursor, hasMore = false)
                }
                throw AssertionError("fetchMemorySync pagination must not run while pending session delete failed to flush")
            }
        }
        assertEquals(0, memoryRepo.syncFromGateway(failingDeleteApi))

        // [P2-6] If Gateway SQLite database is recreated with a new vault_id, Android resets cursor to 0 and pulls fresh items!
        cursorStore.removePendingDeletedSession("sess_keep")
        cursorStore.setVaultId("vault_old_instance")
        cursorStore.setCursor(999L)
        val requestedCursors = mutableListOf<Long>()
        val recreatedVaultJson = """
            {
              "vault_id": "vault_new_instance",
              "memories": [
                {
                  "memory_id": "mem_fresh_vault_1",
                  "cursor_seq": 1,
                  "session_id": "sess_fresh",
                  "contributing_session_ids": ["sess_fresh"],
                  "category": "knowledge_insight",
                  "title": "重建库后的新记忆",
                  "summary": "游标自动归零后成功同步",
                  "tags": ["GEO"],
                  "status": "active",
                  "created_at_ms": 9500,
                  "updated_at_ms": 9500
                }
              ],
              "cards": [],
              "next_cursor": 1,
              "has_more": false
            }
        """.trimIndent()
        val recreatedVaultApi = object : ReviewGatewayApi {
            override suspend fun fetchReview(
                sessionId: String,
                utterances: List<UtteranceEntity>,
                cues: List<CueEntity>,
                profile: SellerProfile,
            ): SessionReviewData? = null

            override suspend fun fetchMemorySync(afterCursor: Long, limit: Int): GatewayMemorySyncBatch? {
                requestedCursors.add(afterCursor)
                return if (afterCursor > 0L) {
                    GatewayMemorySyncBatch(vaultId = "vault_new_instance", nextCursor = 1L, hasMore = false)
                } else {
                    httpParser.parseMemorySyncBatch(recreatedVaultJson, 0L)
                }
            }
        }
        val pulledFresh = memoryRepo.syncFromGateway(recreatedVaultApi)
        assertEquals(1, pulledFresh)
        assertEquals(listOf(999L, 0L), requestedCursors)
        assertEquals("vault_new_instance", cursorStore.getVaultId())
        assertEquals(1L, cursorStore.getCursor())
        assertNotNull(db.memoryFactDao().getById("mem_fresh_vault_1"))
        // [R2-P3] Old vault's stale second_brain facts were purged on vaultId change!
        assertNull(db.memoryFactDao().getById("mem_merged_surviving"))
    }

    @Test
    fun `r2_p1 scoped auto-save undo restores surviving session memory and r2_p2 offline delete purges tainted merge`() = runTest {
        db.sessionDao().upsert(SessionEntity("sess_A", "A", "ENDED", "NONE", 1000L, 2000L))
        db.sessionDao().upsert(SessionEntity("sess_B", "B", "ACTIVE", "NONE", 3000L, null))

        // Session B merges into Session A's memory and pushes live memory_saved
        val mergedPush = SyncedSecondBrainMemory(
            memoryId = "mem_ab_1",
            cursorSeq = 10L,
            sessionId = "sess_A",
            triggerSessionId = "sess_B",
            contributingSessionIds = listOf("sess_A", "sess_B"),
            category = "client_project",
            title = "张总独立站GEO项目",
            summary = "张总独立站需要GEO优化；预算十万下周启动",
            tags = listOf("独立站", "GEO"),
            sourceQuote = "预算十万",
            status = "active",
            createdAtMs = 1500L,
            updatedAtMs = 3500L,
        )
        assertTrue(memoryRepo.applyLiveSyncedMemory(mergedPush))
        assertTrue(db.memoryFactDao().getById("mem_ab_1")!!.summary.contains("预算十万"))

        val scopedRevokeCalls = mutableListOf<Pair<String, String?>>()
        val rebuiltSessionAOnly = mergedPush.copy(
            cursorSeq = 11L,
            triggerSessionId = "sess_A",
            contributingSessionIds = listOf("sess_A"),
            summary = "张总独立站需要GEO优化",
            sourceQuote = "需要GEO优化",
            updatedAtMs = 3600L,
        )
        val scopedRevokeApi = object : ReviewGatewayApi {
            override suspend fun fetchReview(
                sessionId: String,
                utterances: List<UtteranceEntity>,
                cues: List<CueEntity>,
                profile: SellerProfile,
            ): SessionReviewData? = null

            override suspend fun revokeMemoryReturningUpdated(
                memoryId: String,
                sessionId: String?,
            ): Pair<Boolean, SyncedSecondBrainMemory?> {
                scopedRevokeCalls.add(memoryId to sessionId)
                return true to rebuiltSessionAOnly
            }
        }

        // Tapping "撤销" in Session B sends ?session_id=sess_B and immediately restores Session A's clean memory!
        memoryRepo.revokeMemoryFact("mem_ab_1", gatewayApi = scopedRevokeApi, scopeSessionId = "sess_B")
        assertEquals(listOf("mem_ab_1" to "sess_B"), scopedRevokeCalls)
        val restoredA = db.memoryFactDao().getById("mem_ab_1")
        assertNotNull(restoredA)
        assertTrue(restoredA!!.summary.contains("需要GEO优化"))
        assertTrue(!restoredA.summary.contains("预算十万"))

        // Re-apply newer merged [sess_A, sess_B] at cursorSeq=12, then delete sess_B OFFLINE -> tainted merged row is purged immediately!
        assertTrue(memoryRepo.applyLiveSyncedMemory(mergedPush.copy(cursorSeq = 12L)))
        assertNotNull(db.memoryFactDao().getById("mem_ab_1"))
        memoryRepo.deleteSessionCascade("sess_B", nowMs = 4000L)
        assertNull(db.memoryFactDao().getById("mem_ab_1"))
        // [R3-P1-3] Delayed WS or stale sync delivery containing deleted sess_B MUST NOT rebind B's text onto sess_A!
        assertTrue(!memoryRepo.applyLiveSyncedMemory(mergedPush.copy(cursorSeq = 13L)))
        assertNull(db.memoryFactDao().getById("mem_ab_1"))
    }

    @Test
    fun `r3_p1_2 stale in-flight sync cannot resurrect undone contribution and r3_p1_4 vault switch isolates outbox and cards`() = runTest {
        // 1) [R3-P1-2] Live undo applies rebuilt cursorSeq=11; late cursorSeq=10 A+B sync batch MUST NOT overwrite it!
        val staleMergedCursor10 = SyncedSecondBrainMemory(
            memoryId = "mem_race_1",
            cursorSeq = 10L,
            sessionId = "sess_A",
            triggerSessionId = "sess_B",
            contributingSessionIds = listOf("sess_A", "sess_B"),
            category = "client_project",
            title = "星海AI改造项目",
            summary = "A会话需求；B会话已撤销报价",
            tags = listOf("AI改造"),
            sourceQuote = "B会话已撤销报价",
            status = "active",
            createdAtMs = 1000L,
            updatedAtMs = 2000L,
        )
        val rebuiltAOnlyCursor11 = staleMergedCursor10.copy(
            cursorSeq = 11L,
            triggerSessionId = "sess_A",
            contributingSessionIds = listOf("sess_A"),
            summary = "A会话需求",
            sourceQuote = "A会话需求",
            updatedAtMs = 2100L,
        )
        val undoApi = object : ReviewGatewayApi {
            override suspend fun fetchReview(
                sessionId: String,
                utterances: List<UtteranceEntity>,
                cues: List<CueEntity>,
                profile: SellerProfile,
            ): SessionReviewData? = null

            override suspend fun revokeMemoryReturningUpdated(
                memoryId: String,
                sessionId: String?,
            ): Pair<Boolean, SyncedSecondBrainMemory?> = true to rebuiltAOnlyCursor11
        }
        memoryRepo.revokeMemoryFact("mem_race_1", gatewayApi = undoApi, scopeSessionId = "sess_B")
        assertEquals("A会话需求", db.memoryFactDao().getById("mem_race_1")!!.sourceRefsJson)

        val delayedSyncApi = object : ReviewGatewayApi {
            override suspend fun fetchReview(
                sessionId: String,
                utterances: List<UtteranceEntity>,
                cues: List<CueEntity>,
                profile: SellerProfile,
            ): SessionReviewData? = null

            override suspend fun fetchMemorySync(afterCursor: Long, limit: Int): GatewayMemorySyncBatch =
                GatewayMemorySyncBatch(
                    vaultId = "vault_A",
                    memories = listOf(staleMergedCursor10),
                    cards = listOf(
                        SyncedInsightCardDelta(
                            card = SecondBrainInsightCard(
                                cardId = "card_vault_A_only",
                                traceId = "tr_a",
                                sessionId = "sess_remote_gw_only",
                                triggerTurnId = "u_1",
                                kind = "voice_answer",
                                headline = "Vault A 专属洞察卡",
                                summary = "来自网关其他设备会话",
                                keyPoints = emptyList(),
                                suggestedAction = "",
                                contextVersion = 1,
                                createdAtMs = 2200L,
                                channel = "slow",
                            ),
                            cursorSeq = 12L,
                            status = "active",
                            updatedAtMs = 2200L,
                        ),
                    ),
                    nextCursor = 12L,
                    hasMore = false,
                )
        }
        val controller = SessionController(
            audioSource = SilentAudioSource(),
            gatewayClient = MemoryPushFakeGateway(),
            sessionDao = db.sessionDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            sellerProfileRepository = SellerProfileRepository(db.sellerProfileDao()),
        )
        memoryRepo.syncFromGateway(
            gatewayApi = delayedSyncApi,
            onCardsSynced = { active, revoked -> controller.applySyncedInsightCards(active, revoked) },
            onVaultReset = { oldCards -> controller.purgeCardsByIds(oldCards) },
        )
        // Stale cursor 10 was rejected; rebuilt A-only summary survives intact!
        val afterDelayedSync = db.memoryFactDao().getById("mem_race_1")!!
        assertTrue(!afterDelayedSync.summary.contains("B会话已撤销报价"))
        assertEquals(listOf("card_vault_A_only"), controller.uiState.value.insightCards.map { it.cardId })
        assertTrue("card_vault_A_only" in cursorStore.getSyncedGatewayCardIds())

        // [R3-P2-3] Simulate startup filter: Gateway-only synced cards survive retainValidSessionCards!
        val startupIds = controller.uiState.value.insightCards.map { it.cardId }.toSet()
        controller.retainValidSessionCards(
            validSessionIds = emptySet(),
            onlyAmongCardIds = startupIds - cursorStore.getSyncedGatewayCardIds(),
        )
        assertEquals(listOf("card_vault_A_only"), controller.uiState.value.insightCards.map { it.cardId })

        // 2) [R3-P1-4] & [R3-P2-2] Queue offline delete + scoped undo on Vault A, then switch to empty Vault B:
        // Vault B MUST NOT receive Vault A's deletions/revocations, Vault A's cards are cleared,
        // and reconnecting to Vault A flushes Vault A's preserved outbox!
        memoryRepo.deleteSessionCascade("sess_offline_A", nowMs = 3000L)
        memoryRepo.revokeMemoryFact("mem_race_1", gatewayApi = null, scopeSessionId = "sess_A")

        val vaultBReceivedDeletes = mutableListOf<String>()
        val vaultBReceivedRevokes = mutableListOf<Pair<String, String?>>()
        val vaultBApi = object : ReviewGatewayApi {
            override suspend fun fetchReview(
                sessionId: String,
                utterances: List<UtteranceEntity>,
                cues: List<CueEntity>,
                profile: SellerProfile,
            ): SessionReviewData? = null

            override suspend fun deleteGatewaySession(sessionId: String): Boolean {
                vaultBReceivedDeletes.add(sessionId)
                return true
            }

            override suspend fun revokeMemoryReturningUpdated(
                memoryId: String,
                sessionId: String?,
            ): Pair<Boolean, SyncedSecondBrainMemory?> {
                vaultBReceivedRevokes.add(memoryId to sessionId)
                return true to null
            }

            override suspend fun fetchMemorySync(afterCursor: Long, limit: Int): GatewayMemorySyncBatch =
                GatewayMemorySyncBatch(vaultId = "vault_B", memories = emptyList(), cards = emptyList(), nextCursor = 0L)
        }
        memoryRepo.syncFromGateway(
            gatewayApi = vaultBApi,
            onCardsSynced = { active, revoked -> controller.applySyncedInsightCards(active, revoked) },
            onVaultReset = { oldCards -> controller.purgeCardsByIds(oldCards) },
        )
        assertTrue(vaultBReceivedDeletes.isEmpty())
        assertTrue(vaultBReceivedRevokes.isEmpty())
        assertTrue(controller.uiState.value.insightCards.isEmpty())

        // Reconnect to Vault A -> Vault A's preserved outbox flushes cleanly to Vault A!
        val vaultAReceivedDeletes = mutableListOf<String>()
        val vaultAReceivedRevokes = mutableListOf<Pair<String, String?>>()
        val vaultAReconnectApi = object : ReviewGatewayApi {
            override suspend fun fetchReview(
                sessionId: String,
                utterances: List<UtteranceEntity>,
                cues: List<CueEntity>,
                profile: SellerProfile,
            ): SessionReviewData? = null

            override suspend fun deleteGatewaySession(sessionId: String): Boolean {
                vaultAReceivedDeletes.add(sessionId)
                return true
            }

            override suspend fun revokeMemoryReturningUpdated(
                memoryId: String,
                sessionId: String?,
            ): Pair<Boolean, SyncedSecondBrainMemory?> {
                vaultAReceivedRevokes.add(memoryId to sessionId)
                return true to null
            }

            override suspend fun fetchMemorySync(afterCursor: Long, limit: Int): GatewayMemorySyncBatch =
                GatewayMemorySyncBatch(vaultId = "vault_A", memories = emptyList(), cards = emptyList(), nextCursor = 12L)
        }
        memoryRepo.syncFromGateway(
            gatewayApi = vaultAReconnectApi,
            onCardsSynced = { active, revoked -> controller.applySyncedInsightCards(active, revoked) },
            onVaultReset = { oldCards -> controller.purgeCardsByIds(oldCards) },
        )
        assertEquals(listOf("sess_offline_A"), vaultAReceivedDeletes)
        assertEquals(listOf("mem_race_1" to "sess_A"), vaultAReceivedRevokes)
    }

    @Test
    fun `r4 regressions failed probe blocks live revoke, legacy v2 prefs migrate to origin vault, cursor commits after card persist, and concurrent review deduplicates`() = runTest {
        // 1) [R4-P1-2] Bound to vault_A: if probe returns null (transient error), revokeMemoryFact MUST NOT call POST /revoke on Vault B!
        cursorStore.setVaultId("vault_A")
        cursorStore.setCursor(5L)
        var revokeCalledAfterFailedProbe = false
        val failedProbeApi = object : ReviewGatewayApi {
            override suspend fun fetchReview(
                sessionId: String,
                utterances: List<UtteranceEntity>,
                cues: List<CueEntity>,
                profile: SellerProfile,
            ): SessionReviewData? = null

            override suspend fun fetchMemorySync(afterCursor: Long, limit: Int): GatewayMemorySyncBatch? = null

            override suspend fun revokeMemoryReturningUpdated(
                memoryId: String,
                sessionId: String?,
            ): Pair<Boolean, SyncedSecondBrainMemory?> {
                revokeCalledAfterFailedProbe = true
                return true to null
            }
        }
        memoryRepo.revokeMemoryFact("mem_bound_A", gatewayApi = failedProbeApi, scopeSessionId = "sess_A")
        assertTrue(!revokeCalledAfterFailedProbe)
        assertTrue("mem_bound_A@sess_A" in cursorStore.getPendingRevokedMemories())

        // 2) [R4-P1-3] Cross-vault live WS push carrying vault_A is rejected once active mirror switches to vault_B!
        cursorStore.resetActiveVaultMirror("vault_B")
        val crossVaultPush = SyncedSecondBrainMemory(
            memoryId = "mem_from_A",
            vaultId = "vault_A",
            cursorSeq = 20L,
            sessionId = "sess_A",
            contributingSessionIds = listOf("sess_A"),
            category = "client_project",
            title = "Vault A 私密记忆",
            summary = "不应导入 Vault B",
            status = "active",
            createdAtMs = 1000L,
            updatedAtMs = 1000L,
        )
        assertTrue(!memoryRepo.applyLiveSyncedMemory(crossVaultPush))
        assertNull(db.memoryFactDao().getById("mem_from_A"))

        // 3) [R4-P1-4] Upgrading from 9daf7da legacy flat v2 SharedPreferences keys preserves origin vault_id on first switch to vault_B!
        val ctx = ApplicationProvider.getApplicationContext<Context>()
        val upgradePrefs = ctx.getSharedPreferences("telecue_r4_upgrade_test", Context.MODE_PRIVATE)
        upgradePrefs.edit()
            .clear()
            .putString("gateway_memory_vault_id_v2", "vault_legacy_A")
            .putString("gateway_pending_delete_sessions_v2", "[\"sess_legacy_del\"]")
            .putString("gateway_pending_revoke_memories_v2", "[\"mem_legacy_rev\"]")
            .commit()
        val upgradedStore = SharedPrefsMemorySyncCursorStore(upgradePrefs)
        val upgradedRepo = DailyMemoryRepository(
            sessionDao = db.sessionDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            shadowLogDao = db.shadowLogDao(),
            sessionReviewDao = db.sessionReviewDao(),
            reviewJobDao = db.reviewJobDao(),
            commitmentLedgerDao = db.commitmentLedgerDao(),
            memoryFactDao = db.memoryFactDao(),
            dailyReviewDao = db.dailyReviewDao(),
            database = db,
            syncCursorStore = upgradedStore,
        )
        var vaultBMutatedByUpgrade = false
        val vaultBUpgradeApi = object : ReviewGatewayApi {
            override suspend fun fetchReview(
                sessionId: String,
                utterances: List<UtteranceEntity>,
                cues: List<CueEntity>,
                profile: SellerProfile,
            ): SessionReviewData? = null

            override suspend fun deleteGatewaySession(sessionId: String): Boolean {
                vaultBMutatedByUpgrade = true
                return true
            }

            override suspend fun revokeMemoryReturningUpdated(
                memoryId: String,
                sessionId: String?,
            ): Pair<Boolean, SyncedSecondBrainMemory?> {
                vaultBMutatedByUpgrade = true
                return true to null
            }

            override suspend fun fetchMemorySync(afterCursor: Long, limit: Int): GatewayMemorySyncBatch =
                GatewayMemorySyncBatch(vaultId = "vault_new_B", nextCursor = 0L)
        }
        upgradedRepo.syncFromGateway(vaultBUpgradeApi)
        assertTrue(!vaultBMutatedByUpgrade)
        assertEquals("vault_new_B", upgradedStore.getVaultId())
        // Reconnecting to vault_legacy_A still has the migrated pending operations!
        upgradedStore.resetActiveVaultMirror("vault_legacy_A")
        assertEquals(setOf("sess_legacy_del"), upgradedStore.getPendingDeletedSessions())
        assertEquals(setOf("mem_legacy_rev"), upgradedStore.getPendingRevokedMemories())

        // 4) [R4-P2-2] Card sync invokes onCardsSynced BEFORE committing cursor!
        var cursorObservedInsideCardPersist = -1L
        val cardOrderApi = object : ReviewGatewayApi {
            override suspend fun fetchReview(
                sessionId: String,
                utterances: List<UtteranceEntity>,
                cues: List<CueEntity>,
                profile: SellerProfile,
            ): SessionReviewData? = null

            override suspend fun fetchMemorySync(afterCursor: Long, limit: Int): GatewayMemorySyncBatch =
                GatewayMemorySyncBatch(
                    vaultId = "vault_B",
                    memories = emptyList(),
                    cards = listOf(
                        SyncedInsightCardDelta(
                            card = SecondBrainInsightCard(
                                cardId = "card_order_1",
                                traceId = "tr_1",
                                sessionId = "sess_card_1",
                                triggerTurnId = "u_1",
                                kind = "voice_answer",
                                headline = "顺序校验卡",
                                summary = "落盘先于游标推进",
                                keyPoints = emptyList(),
                                suggestedAction = "",
                                contextVersion = 1,
                                createdAtMs = 5000L,
                            ),
                            cursorSeq = 33L,
                            status = "active",
                            updatedAtMs = 5000L,
                        ),
                    ),
                    nextCursor = 33L,
                    hasMore = false,
                )
        }
        cursorStore.setCursor(0L)
        memoryRepo.syncFromGateway(
            gatewayApi = cardOrderApi,
            onCardsSynced = { _, _ -> cursorObservedInsideCardPersist = cursorStore.getCursor() },
        )
        assertEquals(0L, cursorObservedInsideCardPersist)
        assertEquals(33L, cursorStore.getCursor())

        // 5) [R4-P2-5] Concurrent preferCachedOnline review loads make ONLY ONE online fetchReview call!
        db.sessionDao().upsert(SessionEntity("sess_dedup_rev", "Dedup", "ENDED", "NONE", 1000L, 2000L))
        val sellerReviewRepo = SellerReviewRepository(
            reviewDao = db.sessionReviewDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            profileRepository = SellerProfileRepository(db.sellerProfileDao()),
            sessionDao = db.sessionDao(),
        )
        var onlineReviewCalls = 0
        val gate = CompletableDeferred<Unit>()
        val singleFlightApi = object : ReviewGatewayApi {
            override suspend fun fetchReview(
                sessionId: String,
                utterances: List<UtteranceEntity>,
                cues: List<CueEntity>,
                profile: SellerProfile,
            ): SessionReviewData {
                onlineReviewCalls += 1
                gate.await()
                return SessionReviewData(
                    sessionId = sessionId,
                    newKnowledgeAndBlindSpots = listOf("GEO权威引用优化"),
                    requirementGapsAndNextSteps = emptyList(),
                    commitmentCandidates = emptyList(),
                    sellerCommunicationUpgrades = emptyList(),
                    channel = "slow",
                )
            }
        }
        val d1 = async { sellerReviewRepo.loadOfflineOrRefresh("sess_dedup_rev", singleFlightApi, preferCachedOnline = true) }
        val d2 = async {
            delay(10L)
            sellerReviewRepo.loadOfflineOrRefresh("sess_dedup_rev", singleFlightApi, preferCachedOnline = true)
        }
        delay(20L)
        gate.complete(Unit)
        assertEquals("slow", d1.await().channel)
        assertEquals("slow", d2.await().channel)
        assertEquals(1, onlineReviewCalls)
    }

    @Test
    fun `r5 regressions ws binds unbound vault, triple vault switch A-B-C isolates cursor, manual mem_ note & 31 Room cards & review job respect vault boundaries`() = runTest {
        // 1) [R5-P1-7] Unbound store (vaultId="", cursor=0): first live WS push binds to vault_A so switching to vault_B blocks undo leak!
        val firstWsPush = SyncedSecondBrainMemory(
            memoryId = "mem_ws_bind_1",
            vaultId = "vault_A",
            cursorSeq = 1L,
            sessionId = "sess_ws_1",
            triggerSessionId = "sess_ws_1",
            contributingSessionIds = listOf("sess_ws_1"),
            category = "client_project",
            title = "首条WS绑定记忆",
            summary = "自动绑定Vault A",
            status = "active",
            createdAtMs = 1000L,
            updatedAtMs = 1000L,
        )
        assertTrue(memoryRepo.applyLiveSyncedMemory(firstWsPush))
        assertEquals("vault_A", cursorStore.getVaultId())

        var sentToWrongVaultB = false
        val wrongVaultBApi = object : ReviewGatewayApi {
            override suspend fun fetchReview(
                sessionId: String,
                utterances: List<UtteranceEntity>,
                cues: List<CueEntity>,
                profile: SellerProfile,
            ): SessionReviewData? = null

            override suspend fun fetchMemorySync(afterCursor: Long, limit: Int): GatewayMemorySyncBatch =
                GatewayMemorySyncBatch(vaultId = "vault_B", nextCursor = 0L)

            override suspend fun revokeMemoryReturningUpdated(
                memoryId: String,
                sessionId: String?,
            ): Pair<Boolean, SyncedSecondBrainMemory?> {
                sentToWrongVaultB = true
                return true to null
            }
        }
        memoryRepo.revokeMemoryFact("mem_ws_bind_1", gatewayApi = wrongVaultBApi, scopeSessionId = "sess_ws_1")
        assertTrue(!sentToWrongVaultB)
        assertTrue("mem_ws_bind_1@sess_ws_1" in cursorStore.getPendingRevokedMemories())
        cursorStore.removePendingRevokedMemory("mem_ws_bind_1@sess_ws_1")

        // 2) [R5-P1-9] Gateway-backed manual note (`mem_manual_A`) saved on vault_A is wiped on vault_B switch!
        db.sessionDao().upsert(SessionEntity("sess_ws_1", "WS1", "ACTIVE", "NONE", 1000L, null))
        assertTrue(
            memoryRepo.saveKnowledgeNoteFact(
                sessionId = "sess_ws_1",
                factId = "mem_manual_A",
                title = "Vault A 知识卡",
                summary = "切到 Vault B 后不可残留",
                keyPoints = emptyList(),
                tags = listOf("GEO"),
                sourceExcerpt = "excerpt",
                originVaultId = "vault_A",
            ),
        )
        assertNotNull(db.memoryFactDao().getById("mem_manual_A"))

        // 3) [R5-P1-10] Live WS insight card from vault_A is cleared on vault reset!
        val controller = SessionController(
            audioSource = SilentAudioSource(),
            gatewayClient = MemoryPushFakeGateway(),
            sessionDao = db.sessionDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            sellerProfileRepository = SellerProfileRepository(db.sellerProfileDao()),
            onInsightCardReceived = { card -> memoryRepo.applyLiveInsightCard(card) },
        )
        val liveCardA = SecondBrainInsightCard(
            cardId = "card_live_A",
            traceId = "tr_live",
            sessionId = "sess_ws_1",
            triggerTurnId = "u_1",
            kind = "voice_answer",
            headline = "Vault A 实时洞察卡",
            summary = "切库后应清空",
            createdAtMs = 1500L,
            vaultId = "vault_A",
        )
        assertTrue(memoryRepo.applyLiveInsightCard(liveCardA))
        controller.replaceInsightCards(listOf(liveCardA))
        assertEquals(listOf("card_live_A"), controller.uiState.value.insightCards.map { it.cardId })

        // 4) [R5-P1-8] & [R5-P2-4] & [R5-P2-5] Triple vault transition A -> B -> C during syncFromGateway
        // resets twice cleanly, persists all 31 cards of C in Room, and recovers card #31 when card #1 is dismissed!
        cursorStore.setCursor(25L)
        var callIdx = 0
        val cards31 = (1..31).map { idx ->
            SyncedInsightCardDelta(
                card = SecondBrainInsightCard(
                    cardId = "card_C_$idx",
                    traceId = "tr_$idx",
                    sessionId = "sess_C",
                    triggerTurnId = "u_$idx",
                    kind = "voice_answer",
                    headline = "卡片 $idx",
                    summary = "内容 $idx",
                    createdAtMs = 10_000L + idx,
                    vaultId = "vault_C",
                ),
                cursorSeq = idx.toLong(),
                status = "active",
                updatedAtMs = 10_000L + idx,
            )
        }
        val tripleSwitchApi = object : ReviewGatewayApi {
            override suspend fun fetchReview(
                sessionId: String,
                utterances: List<UtteranceEntity>,
                cues: List<CueEntity>,
                profile: SellerProfile,
            ): SessionReviewData? = null

            override suspend fun fetchMemorySync(afterCursor: Long, limit: Int): GatewayMemorySyncBatch {
                callIdx += 1
                return if (callIdx == 1) {
                    // First call (afterCursor=25) responds from B -> triggers reset #1 to B (cursor=0)
                    GatewayMemorySyncBatch(vaultId = "vault_B", nextCursor = 5L, hasMore = false)
                } else {
                    // Restarted call (afterCursor=0) now responds from C -> triggers reset #2 to C!
                    GatewayMemorySyncBatch(
                        vaultId = "vault_C",
                        memories = emptyList(),
                        cards = cards31,
                        nextCursor = 31L,
                        hasMore = false,
                    )
                }
            }
        }
        memoryRepo.syncFromGateway(
            gatewayApi = tripleSwitchApi,
            onCardsSynced = { active, revoked -> controller.applySyncedInsightCards(active, revoked) },
            onVaultReset = { _ ->
                controller.clearLatestAutoSavedMemory()
                controller.replaceInsightCards(emptyList())
            },
        )
        assertEquals("vault_C", cursorStore.getVaultId())
        assertEquals(31L, cursorStore.getCursor())
        assertNull(db.memoryFactDao().getById("mem_manual_A"))
        assertTrue("card_live_A" !in controller.uiState.value.insightCards.map { it.cardId })
        assertEquals(30, controller.uiState.value.insightCards.size)

        // Dismiss newest card_C_31 -> 31st card (card_C_1) is immediately recovered from Room!
        val afterDismiss = memoryRepo.dismissSyncedInsightCard("card_C_31", limit = 30)
        controller.replaceInsightCards(afterDismiss)
        assertEquals(30, controller.uiState.value.insightCards.size)
        assertTrue("card_C_1" in controller.uiState.value.insightCards.map { it.cardId })

        // [R5-P2-5] Remote revocation delta clears latestAutoSavedMemory live banner!
        val liveC = firstWsPush.copy(memoryId = "mem_live_C", vaultId = "vault_C", cursorSeq = 32L)
        assertTrue(memoryRepo.applyLiveSyncedMemory(liveC))
        var revokedCallbackIds: Set<String> = emptySet()
        val remoteRevokeApi = object : ReviewGatewayApi {
            override suspend fun fetchReview(
                sessionId: String,
                utterances: List<UtteranceEntity>,
                cues: List<CueEntity>,
                profile: SellerProfile,
            ): SessionReviewData? = null

            override suspend fun fetchMemorySync(afterCursor: Long, limit: Int): GatewayMemorySyncBatch =
                GatewayMemorySyncBatch(
                    vaultId = "vault_C",
                    memories = listOf(liveC.copy(cursorSeq = 33L, status = "revoked")),
                    nextCursor = 33L,
                )
        }
        memoryRepo.syncFromGateway(
            gatewayApi = remoteRevokeApi,
            onMemoriesRevoked = { ids -> revokedCallbackIds = ids },
        )
        assertEquals(setOf("mem_live_C"), revokedCallbackIds)

        // 5) [R5-P1-11] & [R5-P2-2] Review job recorded on vault_C MUST NOT upload transcript when switched to vault_D,
        // and preferCachedOnline regenerates review once new utterances arrive!
        db.sessionDao().upsert(SessionEntity("sess_rev_C", "RevC", "ACTIVE", "NONE", 5000L, null))
        db.utteranceDao().upsert(UtteranceEntity("u_r1", "sess_rev_C", "首轮探讨独立站架构", "OWNER", null, 0L, 1000L))
        val sellerReviewRepo = SellerReviewRepository(
            reviewDao = db.sessionReviewDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            profileRepository = SellerProfileRepository(db.sellerProfileDao()),
            sessionDao = db.sessionDao(),
        )
        var reviewFetchCalls = 0
        val reviewApiC = object : ReviewGatewayApi {
            override suspend fun fetchReview(
                sessionId: String,
                utterances: List<UtteranceEntity>,
                cues: List<CueEntity>,
                profile: SellerProfile,
            ): SessionReviewData {
                reviewFetchCalls += 1
                return SessionReviewData(
                    sessionId = sessionId,
                    newKnowledgeAndBlindSpots = listOf("已覆盖${utterances.size}条语句"),
                    requirementGapsAndNextSteps = emptyList(),
                    commitmentCandidates = emptyList(),
                    sellerCommunicationUpgrades = emptyList(),
                    channel = "slow",
                )
            }
        }
        // Mid-session online review with 1 utterance
        val midRev = sellerReviewRepo.loadOfflineOrRefresh("sess_rev_C", reviewApiC, preferCachedOnline = true)
        assertEquals(listOf("已覆盖1条语句"), midRev.newKnowledgeAndBlindSpots)
        assertEquals(1, reviewFetchCalls)

        // Add second utterance and end session -> preferCachedOnline detects new fingerprint and regenerates!
        db.utteranceDao().upsert(UtteranceEntity("u_r2", "sess_rev_C", "周五前发GEO方案清单", "OWNER", null, 1100L, 2000L))
        db.sessionDao().upsert(SessionEntity("sess_rev_C", "RevC", "ENDED", "NONE", 5000L, 7000L))
        val endRev = sellerReviewRepo.loadOfflineOrRefresh("sess_rev_C", reviewApiC, preferCachedOnline = true)
        assertEquals(listOf("已覆盖2条语句"), endRev.newKnowledgeAndBlindSpots)
        assertEquals(2, reviewFetchCalls)

        // Enqueue review job on vault_C for another session, switch mirror to vault_D -> transcript MUST NOT upload to vault_D!
        db.sessionDao().upsert(SessionEntity("sess_secret_C", "SecretC", "ENDED", "NONE", 8000L, 9000L))
        memoryRepo.enqueueReviewJob("sess_secret_C", originEndpoint = "https://vault-c.example")
        cursorStore.resetActiveVaultMirror("vault_D")
        var leakedTranscriptToD = false
        val vaultDReviewApi = object : ReviewGatewayApi {
            override suspend fun fetchReview(
                sessionId: String,
                utterances: List<UtteranceEntity>,
                cues: List<CueEntity>,
                profile: SellerProfile,
            ): SessionReviewData? {
                leakedTranscriptToD = true
                return null
            }
        }
        memoryRepo.processPendingReviewJobs(
            reviewRepository = sellerReviewRepo,
            gatewayApi = vaultDReviewApi,
            currentEndpoint = "https://vault-d.example",
        )
        assertTrue(!leakedTranscriptToD)
        assertEquals("PENDING", db.reviewJobDao().getBySessionId("sess_secret_C")!!.status)
    }

    @Test
    fun `r6 regressions ui review & mid-session endpoint switch enforce origin, delayed ws card respects revoked cursor, and in-flight review & commitment edit keep exact fingerprint`() = runTest {
        val sellerReviewRepo = SellerReviewRepository(
            reviewDao = db.sessionReviewDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            profileRepository = SellerProfileRepository(db.sellerProfileDao()),
            sessionDao = db.sessionDao(),
        )

        // 1) [R6-P1-1] & [R6-P1-2] Start active session on Vault A (stamping origin at session start),
        // switch endpoint/vault to B mid-session, end session & open UI Review -> ZERO transcript uploaded to B!
        cursorStore.setVaultId("vault_A")
        db.sessionDao().upsert(SessionEntity("sess_mid_switch", "MidSwitch", "ACTIVE", "NONE", 1000L, null))
        db.utteranceDao().upsert(UtteranceEntity("u_ms_1", "sess_mid_switch", "Vault A 绝密商业谈判", "OWNER", null, 0L, 1000L))
        cursorStore.recordReviewJobOrigin("sess_mid_switch", "vault_A", "https://vault-a.example")

        // Mid-session switch to Vault B!
        cursorStore.resetActiveVaultMirror("vault_B")
        db.sessionDao().upsert(SessionEntity("sess_mid_switch", "MidSwitch", "ENDED", "NONE", 1000L, 3000L))
        // Ending session calls enqueueReviewJob with current endpoint B, which MUST NOT overwrite A's origin!
        memoryRepo.enqueueReviewJob("sess_mid_switch", originEndpoint = "https://vault-b.example")
        assertEquals("vault_A", cursorStore.getReviewJobOriginVault("sess_mid_switch"))
        assertEquals("https://vault-a.example", cursorStore.getReviewJobOriginEndpoint("sess_mid_switch"))

        var uploadedToB = false
        val vaultBApi = object : ReviewGatewayApi {
            override suspend fun fetchReview(
                sessionId: String,
                utterances: List<UtteranceEntity>,
                cues: List<CueEntity>,
                profile: SellerProfile,
            ): SessionReviewData? {
                uploadedToB = true
                return null
            }
        }
        val uiReviewOnB = memoryRepo.loadSessionReviewWithOriginGuard(
            sessionId = "sess_mid_switch",
            reviewRepository = sellerReviewRepo,
            gatewayApi = vaultBApi,
            currentEndpoint = "https://vault-b.example",
            preferCachedOnline = true,
        )
        assertEquals("offline_local_fallback", uiReviewOnB.channel)
        assertTrue(!uploadedToB)

        // 2) [R6-P1-8] Remote card revocation at cursorSeq=10 permanently blocks delayed live WS card at cursorSeq=9!
        val revokedDeltaApi = object : ReviewGatewayApi {
            override suspend fun fetchReview(
                sessionId: String,
                utterances: List<UtteranceEntity>,
                cues: List<CueEntity>,
                profile: SellerProfile,
            ): SessionReviewData? = null

            override suspend fun fetchMemorySync(afterCursor: Long, limit: Int): GatewayMemorySyncBatch =
                GatewayMemorySyncBatch(
                    vaultId = "vault_B",
                    cards = listOf(
                        SyncedInsightCardDelta(
                            card = SecondBrainInsightCard(
                                cardId = "card_delayed_ws",
                                traceId = "tr_d",
                                sessionId = "sess_remote",
                                triggerTurnId = "u_1",
                                kind = "voice_answer",
                                headline = "",
                                summary = "",
                                vaultId = "vault_B",
                                cursorSeq = 10L,
                            ),
                            cursorSeq = 10L,
                            status = "revoked",
                            updatedAtMs = 2000L,
                        ),
                    ),
                    nextCursor = 10L,
                )
        }
        memoryRepo.syncFromGateway(revokedDeltaApi)
        val delayedLiveCard = SecondBrainInsightCard(
            cardId = "card_delayed_ws",
            traceId = "tr_d",
            sessionId = "sess_remote",
            triggerTurnId = "u_1",
            kind = "voice_answer",
            headline = "不应复活的旧WS卡片",
            summary = "游标9已被游标10撤销",
            vaultId = "vault_B",
            cursorSeq = 9L,
        )
        assertTrue(!memoryRepo.applyLiveInsightCard(delayedLiveCard))
        assertTrue(memoryRepo.loadActiveInsightCards().none { it.cardId == "card_delayed_ws" })

        // 3) [R6-P2-3] Remote scoped revocation of trigger session clears latestAutoSavedMemory banner!
        val controller = SessionController(
            audioSource = SilentAudioSource(),
            gatewayClient = MemoryPushFakeGateway(),
            sessionDao = db.sessionDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            sellerProfileRepository = SellerProfileRepository(db.sellerProfileDao()),
            tickIntervalMs = 0L,
            onMemorySavedReceived = { mem -> memoryRepo.applyLiveSyncedMemory(mem) },
        )
        val fakeGw = MemoryPushFakeGateway()
        val controller2 = SessionController(
            audioSource = SilentAudioSource(),
            gatewayClient = fakeGw,
            sessionDao = db.sessionDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            sellerProfileRepository = SellerProfileRepository(db.sellerProfileDao()),
            tickIntervalMs = 0L,
            onMemorySavedReceived = { mem -> memoryRepo.applyLiveSyncedMemory(mem) },
        )
        controller2.startSession(this, "sess_B_live")
        advanceUntilIdle()
        fakeGw.eventsChannel.trySend(
            GatewayEvent.MemorySavedReceived(
                SyncedSecondBrainMemory(
                    memoryId = "mem_scoped_banner",
                    vaultId = "vault_B",
                    cursorSeq = 15L,
                    sessionId = "sess_A_prev",
                    triggerSessionId = "sess_B_live",
                    contributingSessionIds = listOf("sess_A_prev", "sess_B_live"),
                    title = "合并记忆",
                    summary = "A与B内容",
                    status = "active",
                ),
            ),
        )
        advanceUntilIdle()
        assertNotNull(controller2.uiState.value.latestAutoSavedMemory)
        // Remote scoped undo removes sess_B_live while keeping sess_A_prev active -> banner clears!
        controller2.reconcileLatestAutoSavedMemory(
            listOf(
                SyncedSecondBrainMemory(
                    memoryId = "mem_scoped_banner",
                    vaultId = "vault_B",
                    cursorSeq = 16L,
                    sessionId = "sess_A_prev",
                    triggerSessionId = "sess_A_prev",
                    contributingSessionIds = listOf("sess_A_prev"),
                    title = "合并记忆",
                    summary = "仅A内容",
                    status = "active",
                ),
            ),
        )
        assertNull(controller2.uiState.value.latestAutoSavedMemory)
        controller2.endSession()
        assertNotNull(controller)

        // 4) [R6-P2-1] & [R6-P2-4] In-flight 1-utterance review persists 1-utt fingerprint (regenerating when 2nd utt arrived mid-flight),
        // and confirming a commitment preserves the fingerprint without triggering an extra online request!
        db.sessionDao().upsert(SessionEntity("sess_fp_race", "FpRace", "ACTIVE", "NONE", 5000L, null))
        db.utteranceDao().upsert(UtteranceEntity("u_fp_1", "sess_fp_race", "下周发方案", "OWNER", null, 0L, 1000L))
        var fpCalls = 0
        val fpGate = CompletableDeferred<Unit>()
        val enteredFetch = CompletableDeferred<Unit>()
        val fpApi = object : ReviewGatewayApi {
            override suspend fun fetchReview(
                sessionId: String,
                utterances: List<UtteranceEntity>,
                cues: List<CueEntity>,
                profile: SellerProfile,
            ): SessionReviewData {
                fpCalls += 1
                if (fpCalls == 1) {
                    enteredFetch.complete(Unit)
                    fpGate.await()
                }
                return SessionReviewData(
                    sessionId = sessionId,
                    newKnowledgeAndBlindSpots = listOf("count=${utterances.size}"),
                    requirementGapsAndNextSteps = emptyList(),
                    commitmentCandidates = listOf(
                        CommitmentCandidate(
                            commitmentId = "cm_1",
                            summary = "下周发方案",
                            sourceUtteranceId = "u_fp_1",
                            sourceQuote = "下周发方案",
                            confidence = 0.9f,
                            status = CommitmentStatus.UNCONFIRMED,
                        ),
                    ),
                    sellerCommunicationUpgrades = emptyList(),
                    channel = "slow",
                )
            }
        }
        val firstCall = async { sellerReviewRepo.loadOfflineOrRefresh("sess_fp_race", fpApi, preferCachedOnline = true) }
        enteredFetch.await()
        // Insert 2nd utterance & end session WHILE 1st request is in flight!
        db.utteranceDao().upsert(UtteranceEntity("u_fp_2", "sess_fp_race", "周五对报价", "OWNER", null, 1100L, 2000L))
        db.sessionDao().upsert(SessionEntity("sess_fp_race", "FpRace", "ENDED", "NONE", 5000L, 7000L))
        fpGate.complete(Unit)
        assertEquals(listOf("count=1"), firstCall.await().newKnowledgeAndBlindSpots)

        // Next preferCachedOnline call MUST detect that 1st review only covered 1 utterance and regenerate!
        val secondCall = sellerReviewRepo.loadOfflineOrRefresh("sess_fp_race", fpApi, preferCachedOnline = true)
        assertEquals(listOf("count=2"), secondCall.newKnowledgeAndBlindSpots)
        assertEquals(2, fpCalls)

        // Confirm commitment -> reopening with preferCachedOnline MUST NOT make a 3rd online call!
        val cid = secondCall.commitmentCandidates.first().commitmentId
        sellerReviewRepo.updateCommitmentStatus("sess_fp_race", cid, CommitmentStatus.CONFIRMED)
        val thirdCall = sellerReviewRepo.loadOfflineOrRefresh("sess_fp_race", fpApi, preferCachedOnline = true)
        assertEquals(CommitmentStatus.CONFIRMED, thirdCall.commitmentCandidates.first().status)
        assertEquals(2, fpCalls)
    }

    @Test
    fun `r7 regressions ws reconnect origin guard failed probe pinned api delete target delayed note profile fp and dismissed roundtrip`() = runTest {
        // 1) [R7-P1-1] & [R7-P2-6] WS reconnect/resume MUST NOT transmit recentUtterances when endpoint changes,
        // and blank InsightLoading clears stuck loading indicator!
        var connectCalls = 0
        var activeHttpEp = "https://ep-a.example"
        val wsGw = MemoryPushFakeGateway()
        val countingGw = object : GatewayClient by wsGw {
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
            ): GatewayConnectionHandle {
                connectCalls += 1
                return wsGw.connectV3(
                    sessionId,
                    sellerProfile,
                    contextVersion,
                    streamEpoch,
                    recentUtterances,
                    profileRevision,
                    protocolVersion,
                    topicEpoch,
                    ambientAuto,
                    expectedVaultId,
                    overrideWsUrl,
                )
            }
        }
        val profileRepo = SellerProfileRepository(db.sellerProfileDao())
        val wsController = SessionController(
            audioSource = SilentAudioSource(),
            gatewayClient = countingGw,
            sessionDao = db.sessionDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            sellerProfileRepository = profileRepo,
            tickIntervalMs = 0L,
            canConnectSessionToGateway = { sid ->
                cursorStore.recordReviewJobOrigin(sid, "vault_A", activeHttpEp)
                cursorStore.getReviewJobOriginEndpoint(sid) == activeHttpEp
            },
        )
        wsController.startSession(this, "sess_ws_a")
        advanceUntilIdle()
        assertEquals(1, connectCalls)
        wsGw.eventsChannel.trySend(GatewayEvent.InsightLoading("tr_1", "turn_1", 1, "第二大脑思考中…"))
        advanceUntilIdle()
        assertEquals("第二大脑思考中…", wsController.uiState.value.insightLoadingMessage)
        wsGw.eventsChannel.trySend(GatewayEvent.InsightLoading("tr_1", "turn_1", 1, ""))
        advanceUntilIdle()
        assertEquals(null, wsController.uiState.value.insightLoadingMessage)

        // Switch active endpoint to B and simulate WebSocket drop -> automatic reconnect MUST be blocked!
        activeHttpEp = "https://ep-b.example"
        wsGw.eventsChannel.trySend(GatewayEvent.Disconnected("network_drop"))
        advanceUntilIdle()
        assertEquals(1, connectCalls)
        wsController.pauseManual()
        assertTrue(!wsController.resumeManual(this))
        assertEquals(1, connectCalls)

        // 2) [R7-P1-2] Failed / 503 vault probe (fetchMemorySync == null) MUST block upload when originVaultId is non-blank!
        db.sessionDao().upsert(SessionEntity("sess_probe_503", "Probe503", "ENDED", "NONE", 1000L, 2000L))
        cursorStore.recordReviewJobOrigin("sess_probe_503", "vault_A", "https://ep-a.example")
        val failingProbeApi = object : ReviewGatewayApi {
            override suspend fun fetchReview(
                sessionId: String,
                utterances: List<UtteranceEntity>,
                cues: List<CueEntity>,
                profile: SellerProfile,
            ): SessionReviewData? = null

            override suspend fun fetchMemorySync(afterCursor: Long, limit: Int): GatewayMemorySyncBatch? = null
        }
        val (safeTargetOn503, _) = memoryRepo.resolveSafeReviewTarget(
            sessionId = "sess_probe_503",
            gatewayApi = failingProbeApi,
            currentEndpoint = "https://ep-a.example",
        )
        assertEquals(null, safeTargetOn503)

        // 3) [R7-P1-3] Pinned OkHttpReviewGatewayApi stays bound to fixed URL & X-Telecue-Vault-Id even if mutable provider changes!
        var mutableUrl = "http://127.0.0.1:9"
        val dynamicApi = com.telecue.app.review.OkHttpReviewGatewayApi(
            baseHttpUrlProvider = { mutableUrl },
            authTokenProvider = { "tok_a" },
        )
        val pinned = dynamicApi.pinnedTo("http://127.0.0.1:9", "tok_a", "vault_A")
        mutableUrl = "http://127.0.0.1:1"
        assertEquals(null, pinned.captureKnowledgeNote("sess_pin", emptyList(), SellerProfile()))

        // 4) [R7-P1-4] Deleting session S (recorded on vault_A) while active on vault_B queues deletion ONLY under vault_A!
        db.sessionDao().upsert(SessionEntity("sess_del_origin_a", "OriginA", "ENDED", "NONE", 1000L, 2000L))
        cursorStore.recordReviewJobOrigin("sess_del_origin_a", "vault_A", "https://ep-a.example")
        cursorStore.resetActiveVaultMirror("vault_B")
        memoryRepo.deleteSessionCascade("sess_del_origin_a")
        // Vault B's pending deletion outbox MUST NOT contain sess_del_origin_a!
        assertTrue("sess_del_origin_a" !in cursorStore.getPendingDeletedSessions())
        var deletedOnB = false
        var deletedOnA = false
        val syncBApi = object : ReviewGatewayApi {
            override suspend fun fetchReview(sessionId: String, utterances: List<UtteranceEntity>, cues: List<CueEntity>, profile: SellerProfile): SessionReviewData? = null
            override suspend fun fetchMemorySync(afterCursor: Long, limit: Int): GatewayMemorySyncBatch =
                GatewayMemorySyncBatch(vaultId = "vault_B", nextCursor = 1L)
            override suspend fun deleteGatewaySession(sessionId: String, expectedVaultId: String?): Boolean {
                deletedOnB = true
                return true
            }
        }
        memoryRepo.syncFromGateway(syncBApi, currentEndpoint = "https://ep-b.example")
        assertTrue(!deletedOnB)

        val syncAApi = object : ReviewGatewayApi {
            override suspend fun fetchReview(sessionId: String, utterances: List<UtteranceEntity>, cues: List<CueEntity>, profile: SellerProfile): SessionReviewData? = null
            override suspend fun fetchMemorySync(afterCursor: Long, limit: Int): GatewayMemorySyncBatch =
                GatewayMemorySyncBatch(vaultId = "vault_A", nextCursor = 5L)
            override suspend fun deleteGatewaySession(sessionId: String, expectedVaultId: String?): Boolean {
                if (sessionId == "sess_del_origin_a" && expectedVaultId == "vault_A") {
                    deletedOnA = true
                    return true
                }
                return false
            }
        }
        memoryRepo.syncFromGateway(syncAApi, currentEndpoint = "https://ep-a.example")
        assertTrue(deletedOnA)

        // 5) [R7-P1-5] & [R7-P2-5] Delayed knowledge-note response cannot resurrect remotely revoked memory,
        // and playback knowledge notes preserve external_unverified & ownerApproved=false!
        db.sessionDao().upsert(SessionEntity("sess_kn_race", "KnRace", "ACTIVE", "NONE", 1000L, null))
        val revokeSyncApi = object : ReviewGatewayApi {
            override suspend fun fetchReview(sessionId: String, utterances: List<UtteranceEntity>, cues: List<CueEntity>, profile: SellerProfile): SessionReviewData? = null
            override suspend fun fetchMemorySync(afterCursor: Long, limit: Int): GatewayMemorySyncBatch =
                GatewayMemorySyncBatch(
                    vaultId = "vault_A",
                    memories = listOf(
                        SyncedSecondBrainMemory(
                            memoryId = "mem_delayed_kn",
                            vaultId = "vault_A",
                            cursorSeq = 20L,
                            sessionId = "sess_kn_race",
                            status = "revoked",
                        ),
                    ),
                    nextCursor = 20L,
                )
        }
        memoryRepo.syncFromGateway(revokeSyncApi, currentEndpoint = "https://ep-a.example")
        val savedDelayed = memoryRepo.saveKnowledgeNoteFact(
            sessionId = "sess_kn_race",
            factId = "mem_delayed_kn",
            title = "不应复活的旧知识卡",
            summary = "游标19已被游标20撤销",
            keyPoints = emptyList(),
            tags = emptyList(),
            sourceExcerpt = "",
            originVaultId = "vault_A",
            cursorSeq = 19L,
            trustLevel = "session_memory",
        )
        assertTrue(!savedDelayed)
        assertNull(db.memoryFactDao().getById("mem_delayed_kn"))

        val savedPbKn = memoryRepo.saveKnowledgeNoteFact(
            sessionId = "sess_kn_race",
            factId = "mem_pb_kn",
            title = "[来源：耳机媒体] 播客洞察",
            summary = "播客媒体内容",
            keyPoints = emptyList(),
            tags = listOf("媒体"),
            sourceExcerpt = "播客媒体内容",
            originVaultId = "vault_A",
            cursorSeq = 21L,
            category = "media_insight",
            trustLevel = "external_unverified",
        )
        assertTrue(savedPbKn)
        val pbFact = db.memoryFactDao().getById("mem_pb_kn")!!
        assertEquals("external_unverified", pbFact.trustLevel)
        assertTrue(!pbFact.ownerApproved)

        // 6) [R7-P2-1] Session started on endpoint B while vaultId is unbound ("") is NEVER contaminated by vault_A!
        cursorStore.resetActiveVaultMirror("")
        cursorStore.recordReviewJobOrigin("sess_new_on_b", "", "https://ep-b.example")
        cursorStore.recordReviewJobOrigin("sess_new_on_b", "vault_A", "https://ep-a.example")
        assertEquals("", cursorStore.getReviewJobOriginVault("sess_new_on_b"))
        assertEquals("https://ep-b.example", cursorStore.getReviewJobOriginEndpoint("sess_new_on_b"))
        cursorStore.adoptUnboundPendingOperations("vault_B", "https://ep-b.example")
        assertEquals("vault_B", cursorStore.getReviewJobOriginVault("sess_new_on_b"))

        // 7) [R7-P2-3] Editing SellerProfile pricingBoundaries invalidates cached online review fingerprint!
        val sellerReviewRepo = SellerReviewRepository(
            reviewDao = db.sessionReviewDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            profileRepository = profileRepo,
            sessionDao = db.sessionDao(),
        )
        db.sessionDao().upsert(SessionEntity("sess_prof_fp", "ProfFp", "ENDED", "NONE", 1000L, 2000L))
        db.utteranceDao().upsert(UtteranceEntity("u_pf_1", "sess_prof_fp", "客户问报价底线", "INTERLOCUTOR", null, 0L, 1000L))
        var profReviewCalls = 0
        val profApi = object : ReviewGatewayApi {
            override suspend fun fetchReview(sessionId: String, utterances: List<UtteranceEntity>, cues: List<CueEntity>, profile: SellerProfile): SessionReviewData {
                profReviewCalls += 1
                return SessionReviewData(
                    sessionId = sessionId,
                    newKnowledgeAndBlindSpots = profile.pricingBoundaries,
                    requirementGapsAndNextSteps = emptyList(),
                    commitmentCandidates = emptyList(),
                    sellerCommunicationUpgrades = emptyList(),
                    channel = "slow",
                )
            }
        }
        profileRepo.save(SellerProfile(pricingBoundaries = listOf("年付最低9折")))
        assertEquals(listOf("年付最低9折"), sellerReviewRepo.loadOfflineOrRefresh("sess_prof_fp", profApi, preferCachedOnline = true).newKnowledgeAndBlindSpots)
        assertEquals(1, profReviewCalls)
        profileRepo.save(SellerProfile(pricingBoundaries = listOf("一口价不打折")))
        assertEquals(listOf("一口价不打折"), sellerReviewRepo.loadOfflineOrRefresh("sess_prof_fp", profApi, preferCachedOnline = true).newKnowledgeAndBlindSpots)
        assertEquals(2, profReviewCalls)

        // 8) [R7-P2-4] Dismissed card on vault_A stays dismissed after vault_A -> vault_B -> vault_A round trip!
        cursorStore.resetActiveVaultMirror("vault_A")
        val cardRoundTripApiA = object : ReviewGatewayApi {
            override suspend fun fetchReview(sessionId: String, utterances: List<UtteranceEntity>, cues: List<CueEntity>, profile: SellerProfile): SessionReviewData? = null
            override suspend fun fetchMemorySync(afterCursor: Long, limit: Int): GatewayMemorySyncBatch =
                if (afterCursor == 0L) {
                    GatewayMemorySyncBatch(
                        vaultId = "vault_A",
                        cards = listOf(
                            SyncedInsightCardDelta(
                                card = SecondBrainInsightCard("c_rt_a", "tr", "sess_a", "u", "voice_answer", "卡片A", "内容A", vaultId = "vault_A", cursorSeq = 1L),
                                cursorSeq = 1L,
                                status = "active",
                            ),
                        ),
                        nextCursor = 1L,
                    )
                } else {
                    GatewayMemorySyncBatch(vaultId = "vault_A", nextCursor = 1L)
                }
        }
        memoryRepo.syncFromGateway(cardRoundTripApiA, currentEndpoint = "https://ep-a.example")
        assertEquals(listOf("c_rt_a"), memoryRepo.loadActiveInsightCards().map { it.cardId })
        memoryRepo.dismissSyncedInsightCard("c_rt_a")
        assertTrue(memoryRepo.loadActiveInsightCards().isEmpty())
        memoryRepo.syncFromGateway(syncBApi, currentEndpoint = "https://ep-b.example")
        memoryRepo.syncFromGateway(cardRoundTripApiA, currentEndpoint = "https://ep-a.example")
        assertTrue(memoryRepo.loadActiveInsightCards().none { it.cardId == "c_rt_a" })
    }

    @Test
    fun `r8 regressions endpoint switch resume reconnect stale sync abort unbound delete isolation stale note preserves active and reset freeze isolation`() = runTest {
        // 1) [R8-P1-1] Switching A -> B (disconnectTransportForEndpointSwitch + pause) -> back to A -> resume MUST reconnect!
        var connectCount = 0
        var activeEp = "https://ep-a.example"
        val baseGw = MemoryPushFakeGateway()
        val trackingGw = object : GatewayClient by baseGw {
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
            ): GatewayConnectionHandle {
                connectCount += 1
                return baseGw.connectV3(
                    sessionId,
                    sellerProfile,
                    contextVersion,
                    streamEpoch,
                    recentUtterances,
                    profileRevision,
                    protocolVersion,
                    topicEpoch,
                    ambientAuto,
                    expectedVaultId,
                    overrideWsUrl,
                )
            }
        }
        val controller = SessionController(
            audioSource = SilentAudioSource(),
            gatewayClient = trackingGw,
            sessionDao = db.sessionDao(),
            utteranceDao = db.utteranceDao(),
            cueDao = db.cueDao(),
            sellerProfileRepository = SellerProfileRepository(db.sellerProfileDao()),
            tickIntervalMs = 0L,
            canConnectSessionToGateway = { sid ->
                cursorStore.recordReviewJobOrigin(sid, "vault_A", activeEp)
                cursorStore.getReviewJobOriginEndpoint(sid) == activeEp
            },
        )
        controller.startSession(this, "sess_aba")
        advanceUntilIdle()
        assertEquals(1, connectCount)
        assertTrue(controller.uiState.value.connected)

        // Simulate TelecueApplication.updateEndpointConfig switching to B
        activeEp = "https://ep-b.example"
        controller.disconnectTransportForEndpointSwitch()
        controller.pauseManual()
        assertTrue(!controller.uiState.value.connected)

        // Switch back to A and resume -> MUST open a fresh connection (connectCount == 2)!
        activeEp = "https://ep-a.example"
        assertTrue(controller.resumeManual(this))
        advanceUntilIdle()
        assertEquals(2, connectCount)
        assertTrue(controller.uiState.value.connected)
        controller.endSession()
        advanceUntilIdle()

        // 2) [R8-P1-2] Outstanding sync against A delayed until after switching to B MUST abort without restoring A's data!
        cursorStore.resetActiveVaultMirror("")
        db.memoryFactDao().deleteAllSecondBrainFacts()
        var currentEpoch = 1L
        val syncEntered = CompletableDeferred<Unit>()
        val releaseSync = CompletableDeferred<Unit>()
        val delayedAApi = object : ReviewGatewayApi {
            override suspend fun fetchReview(sessionId: String, utterances: List<UtteranceEntity>, cues: List<CueEntity>, profile: SellerProfile): SessionReviewData? = null
            override suspend fun fetchMemorySync(afterCursor: Long, limit: Int): GatewayMemorySyncBatch {
                syncEntered.complete(Unit)
                releaseSync.await()
                return GatewayMemorySyncBatch(
                    vaultId = "vault_A",
                    memories = listOf(
                        SyncedSecondBrainMemory(
                            memoryId = "mem_stale_a",
                            vaultId = "vault_A",
                            cursorSeq = 5L,
                            sessionId = "sess_a",
                            title = "旧库机密",
                            summary = "切换后不应恢复",
                            status = "active",
                        ),
                    ),
                    nextCursor = 5L,
                )
            }
        }
        val inflightSync = async {
            memoryRepo.syncFromGateway(
                gatewayApi = delayedAApi,
                currentEndpoint = "https://ep-a.example",
                isTargetStillCurrent = { currentEpoch == 1L },
            )
        }
        syncEntered.await()
        // Switch to B while A's response is still in flight!
        currentEpoch = 2L
        cursorStore.resetActiveVaultMirror("")
        releaseSync.complete(Unit)
        assertEquals(0, inflightSync.await())
        assertEquals("", cursorStore.getVaultId())
        assertNull(db.memoryFactDao().getById("mem_stale_a"))

        // 3) [R8-P1-3] & [R8-P2-3] Unbound session created & deleted offline on A MUST NOT migrate to B on B's first sync,
        // AND resetActiveVaultMirror("") after visiting B MUST NOT stamp vault_B onto A's unbound review session!
        cursorStore.resetActiveVaultMirror("")
        cursorStore.recordReviewJobOrigin("sess_unbound_del_a", "", "https://ep-a.example")
        cursorStore.recordReviewJobOrigin("sess_unbound_keep_a", "", "https://ep-a.example")
        db.sessionDao().upsert(SessionEntity("sess_unbound_del_a", "UnboundDelA", "ENDED", "NONE", 1000L, 2000L))
        memoryRepo.deleteSessionCascade("sess_unbound_del_a")

        var bReceivedDelete = false
        val firstSyncB = object : ReviewGatewayApi {
            override suspend fun fetchReview(sessionId: String, utterances: List<UtteranceEntity>, cues: List<CueEntity>, profile: SellerProfile): SessionReviewData? = null
            override suspend fun fetchMemorySync(afterCursor: Long, limit: Int): GatewayMemorySyncBatch =
                GatewayMemorySyncBatch(vaultId = "vault_B", nextCursor = 1L)
            override suspend fun deleteGatewaySession(sessionId: String, expectedVaultId: String?): Boolean {
                bReceivedDelete = true
                return true
            }
        }
        memoryRepo.syncFromGateway(firstSyncB, currentEndpoint = "https://ep-b.example")
        assertTrue(!bReceivedDelete)
        assertEquals("", cursorStore.getReviewJobOriginVault("sess_unbound_keep_a"))

        // Switch back to A -> resetActiveVaultMirror("") MUST leave sess_unbound_keep_a unbound ("") so it binds to vault_A!
        cursorStore.resetActiveVaultMirror("")
        assertEquals("", cursorStore.getReviewJobOriginVault("sess_unbound_keep_a"))
        var aReceivedDelete = false
        val firstSyncA = object : ReviewGatewayApi {
            override suspend fun fetchReview(sessionId: String, utterances: List<UtteranceEntity>, cues: List<CueEntity>, profile: SellerProfile): SessionReviewData? = null
            override suspend fun fetchMemorySync(afterCursor: Long, limit: Int): GatewayMemorySyncBatch =
                GatewayMemorySyncBatch(vaultId = "vault_A", nextCursor = 2L)
            override suspend fun deleteGatewaySession(sessionId: String, expectedVaultId: String?): Boolean {
                if (sessionId == "sess_unbound_del_a" && expectedVaultId == "vault_A") {
                    aReceivedDelete = true
                    return true
                }
                return false
            }
        }
        memoryRepo.syncFromGateway(firstSyncA, currentEndpoint = "https://ep-a.example")
        assertTrue(aReceivedDelete)
        assertEquals("vault_A", cursorStore.getReviewJobOriginVault("sess_unbound_keep_a"))

        // 4) [R8-P2-1] Delayed knowledge-note response at cursorSeq=1 MUST NOT delete newer active Room record at cursorSeq=2!
        db.sessionDao().upsert(SessionEntity("sess_kn_newer", "KnNewer", "ACTIVE", "NONE", 1000L, null))
        val newerActiveSync = object : ReviewGatewayApi {
            override suspend fun fetchReview(sessionId: String, utterances: List<UtteranceEntity>, cues: List<CueEntity>, profile: SellerProfile): SessionReviewData? = null
            override suspend fun fetchMemorySync(afterCursor: Long, limit: Int): GatewayMemorySyncBatch =
                GatewayMemorySyncBatch(
                    vaultId = "vault_A",
                    memories = listOf(
                        SyncedSecondBrainMemory(
                            memoryId = "mem_active_v2",
                            vaultId = "vault_A",
                            cursorSeq = 2L,
                            sessionId = "sess_kn_newer",
                            title = "合并后新版本",
                            summary = "最新版本摘要v2",
                            status = "active",
                        ),
                    ),
                    nextCursor = 3L,
                )
        }
        memoryRepo.syncFromGateway(newerActiveSync, currentEndpoint = "https://ep-a.example")
        assertNotNull(db.memoryFactDao().getById("mem_active_v2"))
        memoryRepo.saveKnowledgeNoteFact(
            sessionId = "sess_kn_newer",
            factId = "mem_active_v2",
            title = "延迟返回的旧版本v1",
            summary = "旧版本摘要v1",
            keyPoints = emptyList(),
            tags = emptyList(),
            sourceExcerpt = "",
            originVaultId = "vault_A",
            cursorSeq = 1L,
        )
        val preservedActive = db.memoryFactDao().getById("mem_active_v2")
        assertNotNull(preservedActive)
        assertTrue(preservedActive!!.summary.contains("最新版本摘要v2"))
    }
}
