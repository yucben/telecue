package com.telecue.app.review

import android.content.SharedPreferences
import androidx.room.withTransaction
import com.telecue.app.data.db.CommitmentLedgerDao
import com.telecue.app.data.db.CommitmentLedgerEntity
import com.telecue.app.data.db.CueDao
import com.telecue.app.data.db.DailyReviewDao
import com.telecue.app.data.db.DailyReviewEntity
import com.telecue.app.data.db.MemoryFactDao
import com.telecue.app.data.db.MemoryFactEntity
import com.telecue.app.data.db.ReviewJobDao
import com.telecue.app.data.db.ReviewJobEntity
import com.telecue.app.data.db.SessionDao
import com.telecue.app.data.db.SessionReviewDao
import com.telecue.app.data.db.ShadowLogDao
import com.telecue.app.data.db.TelecueDatabase
import com.telecue.app.data.db.UtteranceDao
import com.telecue.app.domain.CommitmentLifecycle
import com.telecue.app.domain.CommitmentStatus
import com.telecue.app.network.SecondBrainInsightCard
import com.telecue.app.network.SyncedSecondBrainMemory
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.serialization.Serializable
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import java.security.MessageDigest
import java.time.Instant
import java.time.LocalDate
import java.time.ZoneId

private val dailyJson = Json { ignoreUnknownKeys = true }

@Serializable
data class DailyCommitmentItem(
    val commitmentId: String,
    val sessionId: String,
    val summary: String,
    val sourceUtteranceId: String,
    val sourceQuote: String,
    val approvalStatus: String,
    val effectiveLifecycle: String,
    val dueAtMs: Long? = null,
)

data class DailyReviewData(
    val localDate: String,
    val zoneId: String,
    val sessionIds: List<String>,
    val newKnowledgeAndBlindSpots: List<String>,
    val requirementGapsAndNextSteps: List<String>,
    val commitments: List<DailyCommitmentItem>,
    val sellerCommunicationUpgrades: List<String>,
)

interface MemorySyncCursorStore {
    fun getVaultId(): String = ""
    fun setVaultId(vaultId: String) {}
    fun getCursor(): Long
    fun setCursor(cursor: Long)
    fun getLocallyDeletedSessions(): Set<String>
    fun recordLocallyDeletedSession(sessionId: String)
    fun getPendingDeletedSessions(): Set<String>
    fun removePendingDeletedSession(sessionId: String)
    fun getLocallyRevokedMemories(): Set<String>
    fun recordLocallyRevokedMemory(memoryId: String)
    fun recordPendingScopedRevoke(memoryId: String, sessionId: String) {}
    fun getPendingRevokedMemories(): Set<String>
    fun removePendingRevokedMemory(token: String)
    fun recordMemoryContributors(memoryId: String, sessionIds: List<String>) {}
    fun removeMemoryContributors(memoryId: String) {}
    fun getMemoriesContributingFrom(sessionId: String): Set<String> = emptySet()
}

class InMemoryMemorySyncCursorStore : MemorySyncCursorStore {
    private var vaultId: String = ""
    private var cursor: Long = 0L
    private val locallyDeletedSessions = LinkedHashSet<String>()
    private val pendingDeletedSessions = LinkedHashSet<String>()
    private val locallyRevokedMemories = LinkedHashSet<String>()
    private val pendingRevokedMemories = LinkedHashSet<String>()
    private val contributorsByMemory = LinkedHashMap<String, Set<String>>()

    @Synchronized
    override fun getVaultId(): String = vaultId

    @Synchronized
    override fun setVaultId(vaultId: String) {
        this.vaultId = vaultId.trim()
    }

    @Synchronized
    override fun getCursor(): Long = cursor

    @Synchronized
    override fun setCursor(cursor: Long) {
        this.cursor = maxOf(0L, cursor)
    }

    @Synchronized
    override fun getLocallyDeletedSessions(): Set<String> = locallyDeletedSessions.toSet()

    @Synchronized
    override fun recordLocallyDeletedSession(sessionId: String) {
        val clean = sessionId.trim()
        if (clean.isEmpty()) return
        locallyDeletedSessions.add(clean)
        while (locallyDeletedSessions.size > 4096) {
            val oldest = locallyDeletedSessions.first()
            locallyDeletedSessions.remove(oldest)
        }
        pendingDeletedSessions.add(clean)
    }

    @Synchronized
    override fun getPendingDeletedSessions(): Set<String> = pendingDeletedSessions.toSet()

    @Synchronized
    override fun removePendingDeletedSession(sessionId: String) {
        pendingDeletedSessions.remove(sessionId.trim())
    }

    @Synchronized
    override fun getLocallyRevokedMemories(): Set<String> = locallyRevokedMemories.toSet()

    @Synchronized
    override fun recordLocallyRevokedMemory(memoryId: String) {
        val clean = memoryId.trim()
        if (clean.isEmpty()) return
        locallyRevokedMemories.add(clean)
        while (locallyRevokedMemories.size > 8192) {
            val oldest = locallyRevokedMemories.first()
            locallyRevokedMemories.remove(oldest)
        }
        pendingRevokedMemories.add(clean)
    }

    @Synchronized
    override fun recordPendingScopedRevoke(memoryId: String, sessionId: String) {
        val cleanMid = memoryId.trim()
        val cleanSid = sessionId.trim()
        if (cleanMid.isEmpty() || cleanSid.isEmpty()) return
        pendingRevokedMemories.add("$cleanMid@$cleanSid")
    }

    @Synchronized
    override fun getPendingRevokedMemories(): Set<String> = pendingRevokedMemories.toSet()

    @Synchronized
    override fun removePendingRevokedMemory(token: String) {
        pendingRevokedMemories.remove(token.trim())
    }

    @Synchronized
    override fun recordMemoryContributors(memoryId: String, sessionIds: List<String>) {
        val cleanMid = memoryId.trim()
        if (cleanMid.isEmpty()) return
        val sids = sessionIds.map { it.trim() }.filter { it.isNotEmpty() }.toSet()
        if (sids.isEmpty()) {
            contributorsByMemory.remove(cleanMid)
        } else {
            contributorsByMemory[cleanMid] = sids
        }
    }

    @Synchronized
    override fun removeMemoryContributors(memoryId: String) {
        contributorsByMemory.remove(memoryId.trim())
    }

    @Synchronized
    override fun getMemoriesContributingFrom(sessionId: String): Set<String> {
        val cleanSid = sessionId.trim()
        if (cleanSid.isEmpty()) return emptySet()
        return contributorsByMemory.entries
            .filter { cleanSid in it.value }
            .mapTo(linkedSetOf()) { it.key }
    }
}

class SharedPrefsMemorySyncCursorStore(
    private val prefs: SharedPreferences,
) : MemorySyncCursorStore {
    @Synchronized
    override fun getVaultId(): String = prefs.getString(KEY_VAULT_ID, "")?.trim().orEmpty()

    @Synchronized
    override fun setVaultId(vaultId: String) {
        prefs.edit().putString(KEY_VAULT_ID, vaultId.trim()).commit()
    }

    @Synchronized
    override fun getCursor(): Long = prefs.getLong(KEY_CURSOR, 0L).coerceAtLeast(0L)

    @Synchronized
    override fun setCursor(cursor: Long) {
        prefs.edit().putLong(KEY_CURSOR, cursor.coerceAtLeast(0L)).commit()
    }

    @Synchronized
    override fun getLocallyDeletedSessions(): Set<String> = readList(KEY_DELETED_SESSIONS).toSet()

    @Synchronized
    override fun recordLocallyDeletedSession(sessionId: String) {
        val clean = sessionId.trim()
        if (clean.isEmpty()) return
        val deleted = (readList(KEY_DELETED_SESSIONS) + clean).distinct().takeLast(4096)
        val pending = (readList(KEY_PENDING_DELETE_SESSIONS) + clean).distinct().takeLast(4096)
        // P3-2: Synchronous commit() prevents crash-window loss of deletion tombstones & outbox.
        prefs.edit()
            .putString(KEY_DELETED_SESSIONS, dailyJson.encodeToString(deleted))
            .putString(KEY_PENDING_DELETE_SESSIONS, dailyJson.encodeToString(pending))
            .commit()
    }

    @Synchronized
    override fun getPendingDeletedSessions(): Set<String> = readList(KEY_PENDING_DELETE_SESSIONS).toSet()

    @Synchronized
    override fun removePendingDeletedSession(sessionId: String) {
        val clean = sessionId.trim()
        val pending = readList(KEY_PENDING_DELETE_SESSIONS).filterNot { it == clean }
        prefs.edit().putString(KEY_PENDING_DELETE_SESSIONS, dailyJson.encodeToString(pending)).commit()
    }

    @Synchronized
    override fun getLocallyRevokedMemories(): Set<String> = readList(KEY_REVOKED_MEMORIES).toSet()

    @Synchronized
    override fun recordLocallyRevokedMemory(memoryId: String) {
        val clean = memoryId.trim()
        if (clean.isEmpty()) return
        val revoked = (readList(KEY_REVOKED_MEMORIES) + clean).distinct().takeLast(8192)
        val pending = (readList(KEY_PENDING_REVOKE_MEMORIES) + clean).distinct().takeLast(8192)
        // P3-2: Synchronous commit() prevents crash-window loss of revocation tombstones & outbox.
        prefs.edit()
            .putString(KEY_REVOKED_MEMORIES, dailyJson.encodeToString(revoked))
            .putString(KEY_PENDING_REVOKE_MEMORIES, dailyJson.encodeToString(pending))
            .commit()
    }

    @Synchronized
    override fun recordPendingScopedRevoke(memoryId: String, sessionId: String) {
        val cleanMid = memoryId.trim()
        val cleanSid = sessionId.trim()
        if (cleanMid.isEmpty() || cleanSid.isEmpty()) return
        val pending = (readList(KEY_PENDING_REVOKE_MEMORIES) + "$cleanMid@$cleanSid").distinct().takeLast(8192)
        prefs.edit().putString(KEY_PENDING_REVOKE_MEMORIES, dailyJson.encodeToString(pending)).commit()
    }

    @Synchronized
    override fun getPendingRevokedMemories(): Set<String> = readList(KEY_PENDING_REVOKE_MEMORIES).toSet()

    @Synchronized
    override fun removePendingRevokedMemory(token: String) {
        val clean = token.trim()
        val pending = readList(KEY_PENDING_REVOKE_MEMORIES).filterNot { it == clean }
        prefs.edit().putString(KEY_PENDING_REVOKE_MEMORIES, dailyJson.encodeToString(pending)).commit()
    }

    @Synchronized
    override fun recordMemoryContributors(memoryId: String, sessionIds: List<String>) {
        val cleanMid = memoryId.trim()
        if (cleanMid.isEmpty()) return
        val map = readContributorsMap().toMutableMap()
        val sids = sessionIds.map { it.trim() }.filter { it.isNotEmpty() }.distinct()
        if (sids.isEmpty()) {
            map.remove(cleanMid)
        } else {
            map[cleanMid] = sids
        }
        prefs.edit().putString(KEY_MEMORY_CONTRIBUTORS, dailyJson.encodeToString(map)).commit()
    }

    @Synchronized
    override fun removeMemoryContributors(memoryId: String) {
        val cleanMid = memoryId.trim()
        val map = readContributorsMap().toMutableMap()
        if (map.remove(cleanMid) != null) {
            prefs.edit().putString(KEY_MEMORY_CONTRIBUTORS, dailyJson.encodeToString(map)).commit()
        }
    }

    @Synchronized
    override fun getMemoriesContributingFrom(sessionId: String): Set<String> {
        val cleanSid = sessionId.trim()
        if (cleanSid.isEmpty()) return emptySet()
        return readContributorsMap().entries
            .filter { cleanSid in it.value }
            .mapTo(linkedSetOf()) { it.key }
    }

    private fun readContributorsMap(): Map<String, List<String>> {
        val raw = prefs.getString(KEY_MEMORY_CONTRIBUTORS, null)?.takeIf { it.isNotBlank() } ?: return emptyMap()
        return runCatching { dailyJson.decodeFromString<Map<String, List<String>>>(raw) }.getOrDefault(emptyMap())
    }

    private fun readList(key: String): List<String> {
        val raw = prefs.getString(key, null)?.takeIf { it.isNotBlank() } ?: return emptyList()
        return runCatching { dailyJson.decodeFromString<List<String>>(raw) }.getOrDefault(emptyList())
    }

    companion object {
        private const val KEY_VAULT_ID = "gateway_memory_vault_id_v2"
        private const val KEY_CURSOR = "gateway_memory_sync_cursor_v2"
        private const val KEY_DELETED_SESSIONS = "gateway_locally_deleted_sessions_v2"
        private const val KEY_PENDING_DELETE_SESSIONS = "gateway_pending_delete_sessions_v2"
        private const val KEY_REVOKED_MEMORIES = "gateway_locally_revoked_memories_v2"
        private const val KEY_PENDING_REVOKE_MEMORIES = "gateway_pending_revoke_memories_v2"
        private const val KEY_MEMORY_CONTRIBUTORS = "gateway_memory_contributors_map_v2"
    }
}

/**
 * Long-term structured memory repository (U7):
 * - Separates commitment approval status (UNCONFIRMED/CONFIRMED/REJECTED) from execution lifecycle
 *   (OPEN/DONE/CANCELLED/OVERDUE).
 * - Never overwrites Owner decisions on idempotent review refresh.
 * - Aggregates cross-session Daily Reviews using true calendar capture timestamps (startedAtMs).
 * - Propagates session deletion across all derived artifacts.
 */
class DailyMemoryRepository(
    private val sessionDao: SessionDao,
    private val utteranceDao: UtteranceDao,
    private val cueDao: CueDao,
    private val shadowLogDao: ShadowLogDao,
    private val sessionReviewDao: SessionReviewDao,
    private val reviewJobDao: ReviewJobDao,
    private val commitmentLedgerDao: CommitmentLedgerDao,
    private val memoryFactDao: MemoryFactDao,
    private val dailyReviewDao: DailyReviewDao,
    private val database: TelecueDatabase? = null,
    private val onSessionDeleted: ((String) -> Unit)? = null,
    private val syncCursorStore: MemorySyncCursorStore = InMemoryMemorySyncCursorStore(),
) {
    private val ledgerMutex = Mutex()
    private val syncMutex = Mutex()

    fun computeEffectiveLifecycle(
        entry: CommitmentLedgerEntity,
        nowMs: Long,
    ): CommitmentLifecycle {
        if (entry.approvalStatus != CommitmentStatus.CONFIRMED.name) {
            return CommitmentLifecycle.OPEN
        }
        return when (entry.lifecycleStatus) {
            CommitmentLifecycle.DONE.name -> CommitmentLifecycle.DONE
            CommitmentLifecycle.CANCELLED.name -> CommitmentLifecycle.CANCELLED
            else -> {
                if (entry.dueAtMs != null && nowMs > entry.dueAtMs) {
                    CommitmentLifecycle.OVERDUE
                } else {
                    CommitmentLifecycle.OPEN
                }
            }
        }
    }

    /**
     * Idempotently syncs commitments from a SessionReview into commitments_ledger.
     * Existing Owner CONFIRMED/REJECTED decisions and lifecycle updates are NEVER overwritten.
     */
    suspend fun syncCommitmentsFromReview(
        sessionId: String,
        review: SessionReviewData,
        scopeId: String = "default",
        nowMs: Long = System.currentTimeMillis(),
    ): List<CommitmentLedgerEntity> = ledgerMutex.withLock {
        for (candidate in review.commitmentCandidates) {
            if (candidate.sourceUtteranceId.isBlank() || candidate.sourceQuote.isBlank()) continue
            val existing = commitmentLedgerDao.getById(candidate.commitmentId)
            if (existing == null) {
                commitmentLedgerDao.upsert(
                    CommitmentLedgerEntity(
                        commitmentId = candidate.commitmentId,
                        sessionId = sessionId,
                        scopeId = scopeId,
                        sourceUtteranceId = candidate.sourceUtteranceId,
                        sourceQuote = candidate.sourceQuote,
                        summary = candidate.summary,
                        approvalStatus = candidate.status.name,
                        lifecycleStatus = CommitmentLifecycle.OPEN.name,
                        dueAtMs = null,
                        updatedAtMs = nowMs,
                    ),
                )
            } else {
                // Preserve Owner approval and lifecycle status even if model regenerates summary.
                val preservedApproval = if (existing.approvalStatus != CommitmentStatus.UNCONFIRMED.name) {
                    existing.approvalStatus
                } else {
                    candidate.status.name
                }
                commitmentLedgerDao.upsert(
                    existing.copy(
                        approvalStatus = preservedApproval,
                        updatedAtMs = nowMs,
                    ),
                )
            }
        }
        commitmentLedgerDao.listForSession(sessionId)
    }

    suspend fun confirmCommitment(
        commitmentId: String,
        dueAtMs: Long? = null,
        nowMs: Long = System.currentTimeMillis(),
    ): CommitmentLedgerEntity? = ledgerMutex.withLock {
        val existing = commitmentLedgerDao.getById(commitmentId) ?: return@withLock null
        val updated = existing.copy(
            approvalStatus = CommitmentStatus.CONFIRMED.name,
            lifecycleStatus = CommitmentLifecycle.OPEN.name,
            dueAtMs = dueAtMs ?: existing.dueAtMs,
            updatedAtMs = nowMs,
        )
        commitmentLedgerDao.upsert(updated)
        updated
    }

    suspend fun rejectCommitment(
        commitmentId: String,
        nowMs: Long = System.currentTimeMillis(),
    ): CommitmentLedgerEntity? = ledgerMutex.withLock {
        val existing = commitmentLedgerDao.getById(commitmentId) ?: return@withLock null
        val updated = existing.copy(
            approvalStatus = CommitmentStatus.REJECTED.name,
            updatedAtMs = nowMs,
        )
        commitmentLedgerDao.upsert(updated)
        updated
    }

    suspend fun updateConfirmedLifecycle(
        commitmentId: String,
        lifecycle: CommitmentLifecycle,
        nowMs: Long = System.currentTimeMillis(),
    ): CommitmentLedgerEntity? = ledgerMutex.withLock {
        val existing = commitmentLedgerDao.getById(commitmentId) ?: return@withLock null
        // Unconfirmed candidates cannot enter formal execution lifecycle (U7).
        if (existing.approvalStatus != CommitmentStatus.CONFIRMED.name) return@withLock null
        val storedStatus = if (lifecycle == CommitmentLifecycle.OVERDUE) {
            CommitmentLifecycle.OPEN.name
        } else {
            lifecycle.name
        }
        val updated = existing.copy(lifecycleStatus = storedStatus, updatedAtMs = nowMs)
        commitmentLedgerDao.upsert(updated)
        updated
    }

    suspend fun listActiveTodos(nowMs: Long = System.currentTimeMillis()): List<DailyCommitmentItem> {
        val confirmed = commitmentLedgerDao.listByApprovalStatus(CommitmentStatus.CONFIRMED.name)
        return confirmed
            .filter {
                it.lifecycleStatus != CommitmentLifecycle.DONE.name &&
                    it.lifecycleStatus != CommitmentLifecycle.CANCELLED.name
            }
            .map { entry ->
                DailyCommitmentItem(
                    commitmentId = entry.commitmentId,
                    sessionId = entry.sessionId,
                    summary = entry.summary,
                    sourceUtteranceId = entry.sourceUtteranceId,
                    sourceQuote = entry.sourceQuote,
                    approvalStatus = entry.approvalStatus,
                    effectiveLifecycle = computeEffectiveLifecycle(entry, nowMs).name,
                    dueAtMs = entry.dueAtMs,
                )
            }
    }

    suspend fun enqueueReviewJob(
        sessionId: String,
        inputRevision: Int = 1,
        nowMs: Long = System.currentTimeMillis(),
    ): ReviewJobEntity {
        val existing = reviewJobDao.getBySessionId(sessionId)
        val job = if (existing != null && existing.inputRevision == inputRevision && existing.status == "SUCCEEDED") {
            existing
        } else {
            ReviewJobEntity(
                jobId = "rjob_$sessionId",
                sessionId = sessionId,
                inputRevision = inputRevision,
                status = "PENDING",
                retryCount = existing?.retryCount ?: 0,
                updatedAtMs = nowMs,
            )
        }
        reviewJobDao.upsert(job)
        return job
    }

    /**
     * Reclaims orphaned RUNNING review jobs strictly once on process startup (P1-11).
     * Never called by concurrent live workers so active jobs are never stolen.
     */
    suspend fun reclaimInterruptedJobsOnStartup(nowMs: Long = System.currentTimeMillis()): Int =
        reviewJobDao.reclaimInterruptedRunningJobs(nowMs)

    suspend fun processPendingReviewJobs(
        reviewRepository: SellerReviewRepository,
        gatewayApi: ReviewGatewayApi? = null,
        nowMs: Long = System.currentTimeMillis(),
    ): Int {
        val pending = reviewJobDao.listPendingOrFailed()
        var succeeded = 0
        for (job in pending) {
            if (sessionDao.getById(job.sessionId) == null) {
                reviewJobDao.deleteForSession(job.sessionId)
                continue
            }
            // Atomic claim on exact revision prevents concurrent double-processing (P1-11).
            val claimed = reviewJobDao.claimJob(job.jobId, job.inputRevision, nowMs)
            if (claimed == 0) continue

            val result = runCatching {
                reviewRepository.loadOfflineOrRefresh(job.sessionId, gatewayApi)
            }
            // Re-check session existence & revision atomically under ledgerMutex (P0-12 / P1-11).
            val committed = ledgerMutex.withLock {
                if (sessionDao.getById(job.sessionId) == null) {
                    sessionReviewDao.deleteBySessionId(job.sessionId)
                    reviewJobDao.deleteForSession(job.sessionId)
                    commitmentLedgerDao.deleteForSession(job.sessionId)
                    return@withLock false
                }
                val latestJob = reviewJobDao.getBySessionId(job.sessionId)
                if (latestJob == null || latestJob.inputRevision != job.inputRevision) {
                    // A newer revision was enqueued while this worker was running: do NOT overwrite it!
                    return@withLock false
                }
                val review = result.getOrNull()
                if (review != null) {
                    syncCommitmentsLocked(job.sessionId, review, scopeId = "default", nowMs = nowMs)
                    val updatedRows = reviewJobDao.finishClaimedJobIfRevisionMatches(
                        jobId = job.jobId,
                        expectedRevision = job.inputRevision,
                        newStatus = "SUCCEEDED",
                        retryCount = job.retryCount,
                        nowMs = nowMs,
                    )
                    updatedRows > 0
                } else {
                    reviewJobDao.finishClaimedJobIfRevisionMatches(
                        jobId = job.jobId,
                        expectedRevision = job.inputRevision,
                        newStatus = "FAILED",
                        retryCount = job.retryCount + 1,
                        nowMs = nowMs,
                    )
                    false
                }
            }
            if (committed) {
                succeeded += 1
            }
        }
        return succeeded
    }

    private suspend fun syncCommitmentsLocked(
        sessionId: String,
        review: SessionReviewData,
        scopeId: String,
        nowMs: Long,
    ): List<CommitmentLedgerEntity> {
        for (candidate in review.commitmentCandidates) {
            if (candidate.sourceUtteranceId.isBlank() || candidate.sourceQuote.isBlank()) continue
            val existing = commitmentLedgerDao.getById(candidate.commitmentId)
            if (existing == null) {
                commitmentLedgerDao.upsert(
                    CommitmentLedgerEntity(
                        commitmentId = candidate.commitmentId,
                        sessionId = sessionId,
                        scopeId = scopeId,
                        sourceUtteranceId = candidate.sourceUtteranceId,
                        sourceQuote = candidate.sourceQuote,
                        summary = candidate.summary,
                        approvalStatus = candidate.status.name,
                        lifecycleStatus = CommitmentLifecycle.OPEN.name,
                        dueAtMs = null,
                        updatedAtMs = nowMs,
                    ),
                )
            } else {
                val preservedApproval = if (existing.approvalStatus != CommitmentStatus.UNCONFIRMED.name) {
                    existing.approvalStatus
                } else {
                    candidate.status.name
                }
                commitmentLedgerDao.upsert(
                    existing.copy(
                        approvalStatus = preservedApproval,
                        updatedAtMs = nowMs,
                    ),
                )
            }
        }
        return commitmentLedgerDao.listForSession(sessionId)
    }

    /**
     * Generates or loads an offline-first cross-session Daily Review grouped by real capture
     * calendar date (startedAtMs in [zoneId]) with 100% traceable commitment evidence (U7 / P0-12B).
     */
    suspend fun generateOrLoadDailyReview(
        localDate: LocalDate,
        zoneId: ZoneId = ZoneId.systemDefault(),
        nowMs: Long = System.currentTimeMillis(),
    ): DailyReviewData = ledgerMutex.withLock {
        generateOrLoadDailyReviewLocked(localDate, zoneId, nowMs)
    }

    private suspend fun generateOrLoadDailyReviewLocked(
        localDate: LocalDate,
        zoneId: ZoneId,
        nowMs: Long,
    ): DailyReviewData {
        val dayStartMs = localDate.atStartOfDay(zoneId).toInstant().toEpochMilli()
        val dayEndMs = localDate.plusDays(1).atStartOfDay(zoneId).toInstant().toEpochMilli()
        val sessions = sessionDao.listInTimeRange(dayStartMs, dayEndMs)
        val sessionIds = sessions.map { it.sessionId }

        val knowledge = linkedSetOf<String>()
        val gaps = linkedSetOf<String>()
        val upgrades = linkedSetOf<String>()

        for (sid in sessionIds) {
            val review = sessionReviewDao.getBySessionId(sid) ?: continue
            decodeList(review.newKnowledgeJson).forEach { knowledge.add(it) }
            decodeList(review.requirementGapsJson).forEach { gaps.add(it) }
            decodeList(review.upgradesJson).forEach { upgrades.add(it) }
        }

        val ledgerEntries = if (sessionIds.isEmpty()) {
            emptyList()
        } else {
            commitmentLedgerDao.listForSessions(sessionIds)
        }
        val commitments = ledgerEntries
            .filter { it.sourceUtteranceId.isNotBlank() && it.sourceQuote.isNotBlank() }
            .map { entry ->
                DailyCommitmentItem(
                    commitmentId = entry.commitmentId,
                    sessionId = entry.sessionId,
                    summary = entry.summary,
                    sourceUtteranceId = entry.sourceUtteranceId,
                    sourceQuote = entry.sourceQuote,
                    approvalStatus = entry.approvalStatus,
                    effectiveLifecycle = computeEffectiveLifecycle(entry, nowMs).name,
                    dueAtMs = entry.dueAtMs,
                )
            }

        val dateKey = localDate.toString()
        val hashSource = listOf(
            sessionIds.joinToString(","),
            knowledge.joinToString("|"),
            gaps.joinToString("|"),
            commitments.joinToString("|") { "${it.commitmentId}:${it.approvalStatus}:${it.effectiveLifecycle}" },
            upgrades.joinToString("|"),
        ).joinToString("::")
        val inputHash = sha256Hex(hashSource)

        val existing = dailyReviewDao.getByDate(dateKey)
        val revision = if (existing != null && existing.inputHash != inputHash) {
            existing.revision + 1
        } else {
            existing?.revision ?: 1
        }

        dailyReviewDao.upsert(
            DailyReviewEntity(
                localDate = dateKey,
                zoneId = zoneId.id,
                inputHash = inputHash,
                revision = revision,
                sessionIdsJson = dailyJson.encodeToString(sessionIds),
                newKnowledgeJson = dailyJson.encodeToString(knowledge.toList()),
                requirementGapsJson = dailyJson.encodeToString(gaps.toList()),
                commitmentsJson = dailyJson.encodeToString(commitments),
                upgradesJson = dailyJson.encodeToString(upgrades.toList()),
                updatedAtMs = nowMs,
            ),
        )

        return DailyReviewData(
            localDate = dateKey,
            zoneId = zoneId.id,
            sessionIds = sessionIds,
            newKnowledgeAndBlindSpots = knowledge.toList(),
            requirementGapsAndNextSteps = gaps.toList(),
            commitments = commitments,
            sellerCommunicationUpgrades = upgrades.toList(),
        )
    }

    /**
     * Cascade-deletes a Session and all derived utterances, cues, shadow logs, reviews,
     * review jobs, commitments, memory facts, AND invalidates all cached DailyReview snapshots
     * referencing this session inside ONE atomic Room transaction (U7 / P0-12).
     */
    suspend fun deleteSessionCascade(
        sessionId: String,
        zoneId: ZoneId = ZoneId.systemDefault(),
        nowMs: Long = System.currentTimeMillis(),
    ) = ledgerMutex.withLock {
        // P3-2: Persist deletion tombstone & Gateway outbox BEFORE Room delete so crash windows never lose it.
        syncCursorStore.recordLocallyDeletedSession(sessionId)
        // R2-P2: Also purge any cross-session merged `second_brain` facts whose contributors included
        // this deleted session so deleted-session text NEVER lingers in Room while offline!
        val taintedMergedMemoryIds = syncCursorStore.getMemoriesContributingFrom(sessionId)
        val existingSession = sessionDao.getById(sessionId)
        val affectedSnapshots = dailyReviewDao.listAll().filter { snap ->
            decodeList(snap.sessionIdsJson).contains(sessionId)
        }
        val runDeletes: suspend () -> Unit = {
            utteranceDao.deleteForSession(sessionId)
            cueDao.deleteForSession(sessionId)
            shadowLogDao.deleteForSession(sessionId)
            sessionReviewDao.deleteBySessionId(sessionId)
            reviewJobDao.deleteForSession(sessionId)
            commitmentLedgerDao.deleteForSession(sessionId)
            memoryFactDao.deleteForSession(sessionId)
            for (mid in taintedMergedMemoryIds) {
                memoryFactDao.deleteById(mid)
                syncCursorStore.removeMemoryContributors(mid)
            }
            // Purge stale daily_reviews rows atomically inside the SAME transaction so crash never leaks (P0-12C).
            for (snap in affectedSnapshots) {
                dailyReviewDao.deleteByDate(snap.localDate)
            }
            sessionDao.deleteById(sessionId)
        }
        if (database != null) {
            database.withTransaction { runDeletes() }
        } else {
            runDeletes()
        }

        val refreshedDates = mutableSetOf<String>()
        for (snap in affectedSnapshots) {
            val snapDate = runCatching { LocalDate.parse(snap.localDate) }.getOrNull() ?: continue
            val snapZone = runCatching { ZoneId.of(snap.zoneId) }.getOrDefault(zoneId)
            generateOrLoadDailyReviewLocked(snapDate, snapZone, nowMs)
            refreshedDates.add("${snap.localDate}@${snapZone.id}")
        }
        if (existingSession != null) {
            val localDate = Instant.ofEpochMilli(existingSession.startedAtMs).atZone(zoneId).toLocalDate()
            val key = "$localDate@${zoneId.id}"
            if (refreshedDates.add(key)) {
                generateOrLoadDailyReviewLocked(localDate, zoneId, nowMs)
            }
        }
        onSessionDeleted?.invoke(sessionId)
    }

    /**
     * Applies a real-time WebSocket `memory_saved` push into Room `memory_facts` unless the
     * memory or its contributing sessions were already revoked/deleted locally.
     */
    suspend fun applyLiveSyncedMemory(item: SyncedSecondBrainMemory): Boolean = ledgerMutex.withLock {
        applySyncedMemoryLocked(item)
    }

    /**
     * One-tap undo/revoke for a Second Brain memory:
     * - When [scopeSessionId] is supplied (Live auto-save undo, R2-P1), revokes ONLY that session's
     *   contribution so earlier sessions' merged memories and utterances survive untouched.
     * - When [scopeSessionId] is null (explicit delete from Second Brain library), revokes globally.
     */
    suspend fun revokeMemoryFact(
        factId: String,
        gatewayApi: ReviewGatewayApi? = null,
        scopeSessionId: String? = null,
    ): Boolean {
        val cleanId = factId.trim()
        val cleanScopeSid = scopeSessionId?.trim().orEmpty()
        if (cleanId.isEmpty()) return false
        val outboxToken = if (cleanScopeSid.isNotEmpty()) "$cleanId@$cleanScopeSid" else cleanId
        ledgerMutex.withLock {
            memoryFactDao.deleteById(cleanId)
            syncCursorStore.removeMemoryContributors(cleanId)
            if (cleanScopeSid.isNotEmpty()) {
                syncCursorStore.recordPendingScopedRevoke(cleanId, cleanScopeSid)
            } else {
                syncCursorStore.recordLocallyRevokedMemory(cleanId)
            }
        }
        if (!cleanId.startsWith("mem_")) {
            syncCursorStore.removePendingRevokedMemory(outboxToken)
            return true
        }
        if (gatewayApi != null) {
            val (ok, updatedMem) = gatewayApi.revokeMemoryReturningUpdated(
                memoryId = cleanId,
                sessionId = cleanScopeSid.ifEmpty { null },
            )
            if (ok) {
                ledgerMutex.withLock {
                    syncCursorStore.removePendingRevokedMemory(outboxToken)
                    if (cleanScopeSid.isNotEmpty() && updatedMem != null && updatedMem.status == "active") {
                        applySyncedMemoryLocked(updatedMem)
                    }
                }
            }
        }
        return true
    }

    /**
     * Flushes pending offline session deletions & memory revocations to Gateway FIRST, then pulls
     * incremental cursor pages (`/api/v1/memories/sync`) into Room `memory_facts` and InsightCards.
     */
    suspend fun syncFromGateway(
        gatewayApi: ReviewGatewayApi,
        maxPages: Int = 8,
        onCardsSynced: ((List<SecondBrainInsightCard>, Set<String>) -> Unit)? = null,
    ): Int = syncMutex.withLock {
        for (pendingSid in syncCursorStore.getPendingDeletedSessions()) {
            if (gatewayApi.deleteGatewaySession(pendingSid)) {
                syncCursorStore.removePendingDeletedSession(pendingSid)
            } else {
                // P2-2: Refuse to pull merged summaries from Gateway while any session delete remains unflushed!
                return@withLock 0
            }
        }
        for (pendingToken in syncCursorStore.getPendingRevokedMemories()) {
            val parts = pendingToken.split('@', limit = 2)
            val mid = parts[0].trim()
            val scopedSid = parts.getOrNull(1)?.trim()?.takeIf { it.isNotEmpty() }
            val (ok, updatedMem) = gatewayApi.revokeMemoryReturningUpdated(mid, scopedSid)
            if (ok) {
                ledgerMutex.withLock {
                    syncCursorStore.removePendingRevokedMemory(pendingToken)
                    if (scopedSid != null && updatedMem != null && updatedMem.status == "active") {
                        applySyncedMemoryLocked(updatedMem)
                    }
                }
            } else {
                return@withLock 0
            }
        }

        var cursor = syncCursorStore.getCursor()
        var appliedCount = 0
        var pageCount = 0
        var didResetVaultEpoch = false
        while (pageCount < maxPages.coerceAtLeast(1)) {
            pageCount += 1
            val prevCursor = cursor
            val batch = gatewayApi.fetchMemorySync(afterCursor = cursor, limit = 100) ?: break

            // P2-6 / R2-P3: Detect recreated Gateway SQLite vault (or legacy cursor with blank vaultId)
            // and purge stale `second_brain` Room facts before re-pulling from cursor 0!
            if (batch.vaultId.isNotBlank()) {
                val storedVid = syncCursorStore.getVaultId()
                val vaultChanged = (storedVid.isNotBlank() && storedVid != batch.vaultId) ||
                    (storedVid.isBlank() && prevCursor > 0L)
                if (vaultChanged && !didResetVaultEpoch) {
                    didResetVaultEpoch = true
                    ledgerMutex.withLock {
                        memoryFactDao.deleteAllSecondBrainFacts()
                        syncCursorStore.setVaultId(batch.vaultId)
                        syncCursorStore.setCursor(0L)
                    }
                    cursor = 0L
                    if (prevCursor > 0L) {
                        pageCount -= 1
                        continue
                    }
                } else if (storedVid.isBlank()) {
                    syncCursorStore.setVaultId(batch.vaultId)
                }
            }

            val activeCards = mutableListOf<SecondBrainInsightCard>()
            val revokedCardIds = linkedSetOf<String>()

            ledgerMutex.withLock {
                val deletedSessions = syncCursorStore.getLocallyDeletedSessions()
                for (mem in batch.memories) {
                    if (applySyncedMemoryLocked(mem)) {
                        appliedCount += 1
                    }
                }
                for (delta in batch.cards) {
                    val card = delta.card
                    if (delta.status == "revoked" || card.sessionId in deletedSessions) {
                        revokedCardIds.add(card.cardId)
                    } else {
                        activeCards.add(card)
                    }
                }
                if (batch.nextCursor > cursor) {
                    cursor = batch.nextCursor
                    syncCursorStore.setCursor(cursor)
                }
            }

            if (activeCards.isNotEmpty() || revokedCardIds.isNotEmpty()) {
                onCardsSynced?.invoke(activeCards, revokedCardIds)
            }
            if (!batch.hasMore || batch.nextCursor <= prevCursor) {
                break
            }
        }
        appliedCount
    }

    private suspend fun applySyncedMemoryLocked(item: SyncedSecondBrainMemory): Boolean {
        val cleanId = item.memoryId.trim()
        if (cleanId.isEmpty()) return false
        val revokedIds = syncCursorStore.getLocallyRevokedMemories()
        val hasPendingRevoke = syncCursorStore.getPendingRevokedMemories().any { tok ->
            tok == cleanId || tok.startsWith("$cleanId@")
        }
        if (item.status == "revoked" || cleanId in revokedIds || hasPendingRevoke) {
            memoryFactDao.deleteById(cleanId)
            syncCursorStore.removeMemoryContributors(cleanId)
            return false
        }
        val deletedSessions = syncCursorStore.getLocallyDeletedSessions()
        val candidateSessions = item.contributingSessionIds
            .map { it.trim() }
            .filter { it.isNotEmpty() }
            .ifEmpty { listOf(item.sessionId.trim()).filter { it.isNotEmpty() } }
        val survivingSessions = candidateSessions.filterNot { it in deletedSessions }
        if (candidateSessions.isNotEmpty() && survivingSessions.isEmpty()) {
            memoryFactDao.deleteById(cleanId)
            syncCursorStore.removeMemoryContributors(cleanId)
            return false
        }
        val primarySid = survivingSessions.firstOrNull() ?: item.sessionId.trim().ifEmpty { "second_brain" }
        val formatted = formatSyncedMemorySummary(item)
        if (formatted.isBlank()) return false
        val tsMs = if (item.updatedAtMs > 0L) item.updatedAtMs else item.createdAtMs
        memoryFactDao.upsert(
            MemoryFactEntity(
                factId = cleanId,
                sessionId = primarySid,
                scopeId = "second_brain",
                summary = formatted,
                trustLevel = item.trustLevel.ifBlank { "session_memory" },
                sourceRefsJson = item.sourceQuote,
                ownerApproved = false,
                createdAtMs = tsMs,
            ),
        )
        syncCursorStore.recordMemoryContributors(cleanId, survivingSessions.ifEmpty { listOf(primarySid) })
        return true
    }

    private fun formatSyncedMemorySummary(item: SyncedSecondBrainMemory): String {
        val badge = when (item.category) {
            "client_project" -> "客户/项目"
            "media_insight" -> "媒体启发"
            "action_todo" -> "待跟进线索"
            "preference_fact" -> "个人原则"
            else -> "认知新知"
        }
        val headline = item.title.trim().ifEmpty { "第二大脑记忆" }
        return buildString {
            append("[").append(badge).append("] 【").append(headline).append("】\n")
            append(item.summary.trim())
            if (item.tags.isNotEmpty()) {
                append("\n#").append(item.tags.joinToString(" #") { it.trim() })
            }
        }.trim()
    }

    /**
     * Saves a SecondBrainInsightCard strictly under its originating `card.sessionId` and refuses
     * to recreate orphaned memory_facts if that session has already been deleted (B11).
     */
    suspend fun saveInsightCardFact(
        card: SecondBrainInsightCard,
        nowMs: Long = System.currentTimeMillis(),
    ): Boolean = ledgerMutex.withLock {
        val targetSid = card.sessionId.trim()
        if (targetSid.isEmpty() || sessionDao.getById(targetSid) == null) {
            return@withLock false
        }
        val formatted = buildString {
            append("【").append(card.headline).append("】\n")
            append(card.summary)
            if (card.keyPoints.isNotEmpty()) {
                append("\n")
                card.keyPoints.forEach { pt -> append("• ").append(pt).append("\n") }
            }
            if (card.suggestedAction.isNotBlank()) {
                append("→ ").append(card.suggestedAction)
            }
        }.trim()
        memoryFactDao.upsert(
            MemoryFactEntity(
                factId = "kn_${card.cardId}",
                sessionId = targetSid,
                scopeId = "knowledge_note",
                summary = formatted,
                trustLevel = "second_brain_card",
                sourceRefsJson = card.triggerTurnId,
                ownerApproved = true,
                createdAtMs = nowMs,
            ),
        )
        true
    }

    /**
     * Atomically verifies session existence under `ledgerMutex` before saving a manual knowledge note (N18).
     */
    suspend fun saveKnowledgeNoteFact(
        sessionId: String,
        factId: String,
        title: String,
        summary: String,
        keyPoints: List<String>,
        tags: List<String>,
        sourceExcerpt: String,
        nowMs: Long = System.currentTimeMillis(),
    ): Boolean = ledgerMutex.withLock {
        val targetSid = sessionId.trim()
        if (targetSid.isEmpty() || sessionDao.getById(targetSid) == null) {
            return@withLock false
        }
        val formatted = buildString {
            append("【").append(title).append("】\n")
            append(summary)
            if (keyPoints.isNotEmpty()) {
                append("\n")
                keyPoints.forEach { pt -> append("• ").append(pt).append("\n") }
            }
            if (tags.isNotEmpty()) {
                append("#").append(tags.joinToString(" #"))
            }
        }.trim()
        memoryFactDao.upsert(
            MemoryFactEntity(
                factId = factId,
                sessionId = targetSid,
                scopeId = "knowledge_note",
                summary = formatted,
                trustLevel = "knowledge_card",
                sourceRefsJson = sourceExcerpt,
                ownerApproved = true,
                createdAtMs = nowMs,
            ),
        )
        true
    }

    private fun decodeList(raw: String): List<String> =
        runCatching { dailyJson.decodeFromString<List<String>>(raw) }.getOrDefault(emptyList())

    private fun sha256Hex(input: String): String {
        val bytes = MessageDigest.getInstance("SHA-256").digest(input.toByteArray(Charsets.UTF_8))
        return bytes.take(12).joinToString("") { "%02x".format(it) }
    }
}
