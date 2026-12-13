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

@Serializable
private data class StoredSyncedCardPayload(
    val cardId: String,
    val traceId: String = "",
    val sessionId: String,
    val triggerTurnId: String = "",
    val kind: String = "voice_answer",
    val headline: String = "",
    val summary: String = "",
    val keyPoints: List<String> = emptyList(),
    val suggestedAction: String = "",
    val contextVersion: Int = 1,
    val createdAtMs: Long = 0L,
    val channel: String = "slow",
    val vaultId: String = "",
    val cursorSeq: Long = 0L,
)

interface MemorySyncCursorStore {
    fun getVaultId(): String = ""
    fun setVaultId(vaultId: String) {}
    fun getCursor(): Long
    fun setCursor(cursor: Long)
    fun getAppliedMemoryCursor(memoryId: String): Long = 0L
    fun setAppliedMemoryCursor(memoryId: String, cursorSeq: Long) {}
    fun getLocallyDeletedSessions(): Set<String>
    fun recordLocallyDeletedSession(sessionId: String)
    fun recordLocallyDeletedSessionForVault(sessionId: String, targetVaultId: String) {
        recordLocallyDeletedSession(sessionId)
    }
    fun getPendingDeletedSessions(): Set<String>
    fun removePendingDeletedSession(sessionId: String)
    fun getLocallyRevokedMemories(): Set<String>
    fun recordLocallyRevokedMemory(memoryId: String)
    fun recordLocallyRevokedMemoryForVault(memoryId: String, targetVaultId: String) {
        recordLocallyRevokedMemory(memoryId)
    }
    fun markMemoryTombstonedWithoutOutbox(memoryId: String) {}
    fun recordPendingScopedRevoke(memoryId: String, sessionId: String) {}
    fun recordPendingScopedRevokeForVault(memoryId: String, sessionId: String, targetVaultId: String) {
        recordPendingScopedRevoke(memoryId, sessionId)
    }
    fun getPendingRevokedMemories(): Set<String>
    fun removePendingRevokedMemory(token: String)
    fun removePendingRevokedMemoryForVault(token: String, targetVaultId: String) {
        removePendingRevokedMemory(token)
    }
    fun hasAnyPendingOperationsAcrossVaults(): Boolean =
        getPendingDeletedSessions().isNotEmpty() || getPendingRevokedMemories().isNotEmpty()
    fun adoptUnboundPendingOperations(targetVaultId: String, currentEndpoint: String = "") {
        setVaultId(targetVaultId)
    }
    fun resetActiveVaultMirror(newVaultId: String): Set<String> {
        setVaultId(newVaultId)
        setCursor(0L)
        return emptySet()
    }
    fun recordFactOriginVault(factId: String, originVaultId: String) {}
    fun getFactOriginVault(factId: String): String = ""
    fun recordDismissedCardId(cardId: String) {}
    fun getDismissedCardIds(): Set<String> = emptySet()
    fun recordReviewJobOrigin(sessionId: String, originVaultId: String, originEndpoint: String = "") {}
    fun getReviewJobOriginVault(sessionId: String): String = ""
    fun getReviewJobOriginEndpoint(sessionId: String): String = ""
    fun freezeUnboundReviewJobsToOrigin(originVaultId: String, originEndpoint: String = "") {}
    fun getAppliedCardCursor(cardId: String): Long = getAppliedMemoryCursor("card::$cardId")
    fun setAppliedCardCursor(cardId: String, cursorSeq: Long) {
        setAppliedMemoryCursor("card::$cardId", cursorSeq)
    }
    fun bindUnboundSessionsToOrigin(sessionIds: Collection<String>, originVaultId: String, originEndpoint: String = "") {
        for (sid in sessionIds) {
            recordReviewJobOrigin(sid, originVaultId, originEndpoint)
        }
    }
    fun recordMemoryContributors(memoryId: String, sessionIds: List<String>) {}
    fun removeMemoryContributors(memoryId: String) {}
    fun getMemoriesContributingFrom(sessionId: String): Set<String> = emptySet()
    fun getSyncedGatewayCardIds(): Set<String> = emptySet()
    fun recordSyncedGatewayCardIds(cardIds: Collection<String>) {}
    fun removeSyncedGatewayCardIds(cardIds: Collection<String>) {}
}

class InMemoryMemorySyncCursorStore : MemorySyncCursorStore {
    private var vaultId: String = ""
    private var cursor: Long = 0L
    private val appliedMemoryCursors = LinkedHashMap<String, Long>()
    private val locallyDeletedSessions = LinkedHashSet<String>()
    private val pendingDeletedByVault = LinkedHashMap<String, LinkedHashSet<String>>()
    private val locallyRevokedByVault = LinkedHashMap<String, LinkedHashSet<String>>()
    private val pendingRevokedByVault = LinkedHashMap<String, LinkedHashSet<String>>()
    private val contributorsByMemory = LinkedHashMap<String, Set<String>>()
    private val syncedGatewayCardIds = LinkedHashSet<String>()
    private val factOriginVaultMap = LinkedHashMap<String, String>()
    private val dismissedCardIdsByVault = LinkedHashMap<String, LinkedHashSet<String>>()
    private val reviewJobVaultMap = LinkedHashMap<String, String>()
    private val reviewJobEndpointMap = LinkedHashMap<String, String>()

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
    override fun getAppliedMemoryCursor(memoryId: String): Long =
        appliedMemoryCursors[memoryId.trim()] ?: 0L

    @Synchronized
    override fun setAppliedMemoryCursor(memoryId: String, cursorSeq: Long) {
        val clean = memoryId.trim()
        if (clean.isEmpty() || cursorSeq <= 0L) return
        val prev = appliedMemoryCursors[clean] ?: 0L
        if (cursorSeq >= prev) {
            appliedMemoryCursors.remove(clean)
            appliedMemoryCursors[clean] = cursorSeq
            while (appliedMemoryCursors.size > 8192) {
                val oldest = appliedMemoryCursors.keys.first()
                appliedMemoryCursors.remove(oldest)
            }
        }
    }

    @Synchronized
    override fun getLocallyDeletedSessions(): Set<String> = locallyDeletedSessions.toSet()

    @Synchronized
    override fun recordLocallyDeletedSession(sessionId: String) =
        recordLocallyDeletedSessionForVault(sessionId, vaultId)

    @Synchronized
    override fun recordLocallyDeletedSessionForVault(sessionId: String, targetVaultId: String) {
        val clean = sessionId.trim()
        if (clean.isEmpty()) return
        locallyDeletedSessions.add(clean)
        while (locallyDeletedSessions.size > 4096) {
            val oldest = locallyDeletedSessions.first()
            locallyDeletedSessions.remove(oldest)
        }
        pendingDeletedByVault.getOrPut(targetVaultId.trim()) { LinkedHashSet() }.add(clean)
    }

    @Synchronized
    override fun getPendingDeletedSessions(): Set<String> =
        pendingDeletedByVault[vaultId]?.toSet().orEmpty()

    @Synchronized
    override fun removePendingDeletedSession(sessionId: String) {
        val clean = sessionId.trim()
        pendingDeletedByVault[vaultId]?.remove(clean)
        if (pendingDeletedByVault[vaultId]?.isEmpty() == true) {
            pendingDeletedByVault.remove(vaultId)
        }
    }

    @Synchronized
    override fun getLocallyRevokedMemories(): Set<String> {
        val merged = LinkedHashSet<String>()
        locallyRevokedByVault[""]?.let { merged.addAll(it) }
        locallyRevokedByVault[vaultId]?.let { merged.addAll(it) }
        return merged
    }

    @Synchronized
    override fun recordLocallyRevokedMemory(memoryId: String) =
        recordLocallyRevokedMemoryForVault(memoryId, vaultId)

    @Synchronized
    override fun recordLocallyRevokedMemoryForVault(memoryId: String, targetVaultId: String) {
        val clean = memoryId.trim()
        if (clean.isEmpty()) return
        val bucketKey = targetVaultId.trim()
        val bucket = locallyRevokedByVault.getOrPut(bucketKey) { LinkedHashSet() }
        bucket.add(clean)
        while (bucket.size > 8192) {
            bucket.remove(bucket.first())
        }
        pendingRevokedByVault.getOrPut(bucketKey) { LinkedHashSet() }.add(clean)
    }

    @Synchronized
    override fun markMemoryTombstonedWithoutOutbox(memoryId: String) {
        val clean = memoryId.trim()
        if (clean.isEmpty()) return
        locallyRevokedByVault.getOrPut(vaultId) { LinkedHashSet() }.add(clean)
    }

    @Synchronized
    override fun recordPendingScopedRevoke(memoryId: String, sessionId: String) =
        recordPendingScopedRevokeForVault(memoryId, sessionId, vaultId)

    @Synchronized
    override fun recordPendingScopedRevokeForVault(memoryId: String, sessionId: String, targetVaultId: String) {
        val cleanMid = memoryId.trim()
        val cleanSid = sessionId.trim()
        if (cleanMid.isEmpty() || cleanSid.isEmpty()) return
        pendingRevokedByVault.getOrPut(targetVaultId.trim()) { LinkedHashSet() }.add("$cleanMid@$cleanSid")
    }

    @Synchronized
    override fun getPendingRevokedMemories(): Set<String> =
        pendingRevokedByVault[vaultId]?.toSet().orEmpty()

    @Synchronized
    override fun removePendingRevokedMemory(token: String) =
        removePendingRevokedMemoryForVault(token, vaultId)

    @Synchronized
    override fun removePendingRevokedMemoryForVault(token: String, targetVaultId: String) {
        val clean = token.trim()
        val bucketKey = targetVaultId.trim()
        pendingRevokedByVault[bucketKey]?.remove(clean)
        if (pendingRevokedByVault[bucketKey]?.isEmpty() == true) {
            pendingRevokedByVault.remove(bucketKey)
        }
    }

    @Synchronized
    override fun hasAnyPendingOperationsAcrossVaults(): Boolean =
        pendingDeletedByVault.values.any { it.isNotEmpty() } ||
            pendingRevokedByVault.values.any { it.isNotEmpty() }

    @Synchronized
    override fun adoptUnboundPendingOperations(targetVaultId: String, currentEndpoint: String) {
        val target = targetVaultId.trim()
        if (target.isEmpty()) return
        val cleanEp = currentEndpoint.trim().trimEnd('/')
        // R8-P1-3: Only migrate unbound deletions/revocations whose session endpoint is empty or matches currentEndpoint!
        pendingDeletedByVault[""]?.let { unbound ->
            val matching = unbound.filter { sid ->
                val jobEp = reviewJobEndpointMap[sid].orEmpty()
                cleanEp.isEmpty() || jobEp.isEmpty() || jobEp == cleanEp
            }
            if (matching.isNotEmpty()) {
                unbound.removeAll(matching.toSet())
                pendingDeletedByVault.getOrPut(target) { LinkedHashSet() }.addAll(matching)
            }
            if (unbound.isEmpty()) pendingDeletedByVault.remove("")
        }
        pendingRevokedByVault[""]?.let { unbound ->
            val matching = unbound.filter { tok ->
                val scopedSid = tok.substringAfter('@', "").trim()
                val jobEp = if (scopedSid.isNotEmpty()) reviewJobEndpointMap[scopedSid].orEmpty() else ""
                cleanEp.isEmpty() || jobEp.isEmpty() || jobEp == cleanEp
            }
            if (matching.isNotEmpty()) {
                unbound.removeAll(matching.toSet())
                pendingRevokedByVault.getOrPut(target) { LinkedHashSet() }.addAll(matching)
            }
            if (unbound.isEmpty()) pendingRevokedByVault.remove("")
        }
        locallyRevokedByVault.remove("")?.let { unbound ->
            locallyRevokedByVault.getOrPut(target) { LinkedHashSet() }.addAll(unbound)
        }
        dismissedCardIdsByVault.remove("")?.let { unbound ->
            dismissedCardIdsByVault.getOrPut(target) { LinkedHashSet() }.addAll(unbound)
        }
        for ((k, v) in factOriginVaultMap.entries) {
            if (v.isEmpty()) factOriginVaultMap[k] = target
        }
        for ((k, v) in reviewJobVaultMap.entries) {
            val jobEp = reviewJobEndpointMap[k].orEmpty()
            // R8-P2-3: Never assign a vault onto a session already bound to a non-empty endpoint unless currentEndpoint matches it!
            if (v.isEmpty() && (jobEp.isEmpty() || jobEp == cleanEp)) {
                reviewJobVaultMap[k] = target
            }
        }
        this.vaultId = target
    }

    @Synchronized
    override fun resetActiveVaultMirror(newVaultId: String): Set<String> {
        val prevVid = this.vaultId
        if (prevVid.isNotEmpty()) {
            // R8-P2-3: Only freeze truly endpoint-unbound jobs; never overwrite jobs already bound to another endpoint!
            for ((sid, v) in reviewJobVaultMap.entries) {
                if (v.isEmpty() && reviewJobEndpointMap[sid].isNullOrEmpty()) {
                    reviewJobVaultMap[sid] = prevVid
                }
            }
        }
        val oldCards = syncedGatewayCardIds.toSet()
        syncedGatewayCardIds.clear()
        appliedMemoryCursors.clear()
        contributorsByMemory.clear()
        this.vaultId = newVaultId.trim()
        this.cursor = 0L
        return oldCards
    }

    @Synchronized
    override fun recordFactOriginVault(factId: String, originVaultId: String) {
        val cleanId = factId.trim()
        val cleanVid = originVaultId.trim()
        if (cleanId.isEmpty() || cleanVid.isEmpty()) return
        factOriginVaultMap.remove(cleanId)
        factOriginVaultMap[cleanId] = cleanVid
        while (factOriginVaultMap.size > 8192) {
            factOriginVaultMap.remove(factOriginVaultMap.keys.first())
        }
    }

    @Synchronized
    override fun getFactOriginVault(factId: String): String =
        factOriginVaultMap[factId.trim()].orEmpty()

    @Synchronized
    override fun recordDismissedCardId(cardId: String) {
        val clean = cardId.trim()
        if (clean.isEmpty()) return
        val bucket = dismissedCardIdsByVault.getOrPut(vaultId) { LinkedHashSet() }
        bucket.add(clean)
        while (bucket.size > 2048) {
            bucket.remove(bucket.first())
        }
    }

    @Synchronized
    override fun getDismissedCardIds(): Set<String> {
        val merged = LinkedHashSet<String>()
        dismissedCardIdsByVault[""]?.let { merged.addAll(it) }
        dismissedCardIdsByVault[vaultId]?.let { merged.addAll(it) }
        return merged
    }

    @Synchronized
    override fun recordReviewJobOrigin(sessionId: String, originVaultId: String, originEndpoint: String) {
        val cleanSid = sessionId.trim()
        if (cleanSid.isEmpty()) return
        val cleanVid = originVaultId.trim()
        val cleanEp = originEndpoint.trim().trimEnd('/')
        val existingEp = reviewJobEndpointMap[cleanSid].orEmpty()
        // R6-P1-2 / R7-P2-1: First-non-empty-write-wins, and NEVER bind a vault from endpoint A onto a session already bound to endpoint B!
        if (existingEp.isNotEmpty() && cleanEp.isNotEmpty() && existingEp != cleanEp) {
            return
        }
        if (reviewJobVaultMap[cleanSid].isNullOrEmpty()) {
            reviewJobVaultMap[cleanSid] = cleanVid
        }
        if (existingEp.isEmpty()) {
            reviewJobEndpointMap[cleanSid] = cleanEp
        }
    }

    @Synchronized
    override fun getReviewJobOriginVault(sessionId: String): String =
        reviewJobVaultMap[sessionId.trim()].orEmpty()

    @Synchronized
    override fun getReviewJobOriginEndpoint(sessionId: String): String =
        reviewJobEndpointMap[sessionId.trim()].orEmpty()

    @Synchronized
    override fun freezeUnboundReviewJobsToOrigin(originVaultId: String, originEndpoint: String) {
        val cleanVid = originVaultId.trim()
        val cleanEp = originEndpoint.trim().trimEnd('/')
        if (cleanVid.isNotEmpty()) {
            for ((sid, v) in reviewJobVaultMap.entries) {
                val existingEp = reviewJobEndpointMap[sid].orEmpty()
                if (v.isEmpty() && (existingEp.isEmpty() || existingEp == cleanEp)) {
                    reviewJobVaultMap[sid] = cleanVid
                }
            }
        }
        if (cleanEp.isNotEmpty()) {
            for ((sid, ep) in reviewJobEndpointMap.entries) {
                if (ep.isEmpty()) reviewJobEndpointMap[sid] = cleanEp
            }
        }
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

    @Synchronized
    override fun getSyncedGatewayCardIds(): Set<String> = syncedGatewayCardIds.toSet()

    @Synchronized
    override fun recordSyncedGatewayCardIds(cardIds: Collection<String>) {
        cardIds.map { it.trim() }.filter { it.isNotEmpty() }.forEach { syncedGatewayCardIds.add(it) }
    }

    @Synchronized
    override fun removeSyncedGatewayCardIds(cardIds: Collection<String>) {
        cardIds.map { it.trim() }.filter { it.isNotEmpty() }.forEach { syncedGatewayCardIds.remove(it) }
    }
}

class SharedPrefsMemorySyncCursorStore(
    private val prefs: SharedPreferences,
) : MemorySyncCursorStore {
    init {
        migrateLegacyV2ListsLocked()
    }

    @Synchronized
    private fun migrateLegacyV2ListsLocked() {
        val originVid = prefs.getString(KEY_VAULT_ID, "")?.trim().orEmpty()
        var dirty = false
        val editor = prefs.edit()
        fun migrateOne(mapKey: String, legacyListKey: String, maxItems: Int) {
            val legacy = readList(legacyListKey)
            if (legacy.isNotEmpty()) {
                val existingMap = prefs.getString(mapKey, null)?.takeIf { it.isNotBlank() }?.let { raw ->
                    runCatching { dailyJson.decodeFromString<Map<String, List<String>>>(raw) }.getOrDefault(emptyMap())
                }.orEmpty().toMutableMap()
                existingMap[originVid] = (existingMap[originVid].orEmpty() + legacy).distinct().takeLast(maxItems)
                editor.putString(mapKey, dailyJson.encodeToString(existingMap))
                editor.remove(legacyListKey)
                dirty = true
            }
        }
        migrateOne(KEY_PENDING_DELETE_BY_VAULT, KEY_PENDING_DELETE_SESSIONS, 4096)
        migrateOne(KEY_PENDING_REVOKE_BY_VAULT, KEY_PENDING_REVOKE_MEMORIES, 8192)
        migrateOne(KEY_REVOKED_MEMORIES_BY_VAULT, KEY_REVOKED_MEMORIES, 8192)
        if (dirty) {
            editor.commit()
        }
    }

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
    override fun getAppliedMemoryCursor(memoryId: String): Long =
        readAppliedCursorsMap()[memoryId.trim()] ?: 0L

    @Synchronized
    override fun setAppliedMemoryCursor(memoryId: String, cursorSeq: Long) {
        val clean = memoryId.trim()
        if (clean.isEmpty() || cursorSeq <= 0L) return
        val map = readAppliedCursorsMap().toMutableMap()
        val prev = map[clean] ?: 0L
        if (cursorSeq >= prev) {
            map.remove(clean)
            map[clean] = cursorSeq
            while (map.size > 8192) {
                map.remove(map.keys.first())
            }
            prefs.edit().putString(KEY_APPLIED_MEMORY_CURSORS, dailyJson.encodeToString(map)).commit()
        }
    }

    @Synchronized
    override fun getLocallyDeletedSessions(): Set<String> = readList(KEY_DELETED_SESSIONS).toSet()

    @Synchronized
    override fun recordLocallyDeletedSession(sessionId: String) =
        recordLocallyDeletedSessionForVault(sessionId, getVaultId())

    @Synchronized
    override fun recordLocallyDeletedSessionForVault(sessionId: String, targetVaultId: String) {
        val clean = sessionId.trim()
        if (clean.isEmpty()) return
        val bucketVid = targetVaultId.trim()
        val activeVid = getVaultId()
        val deleted = (readList(KEY_DELETED_SESSIONS) + clean).distinct().takeLast(4096)
        val pendingMap = readVaultListsMap(KEY_PENDING_DELETE_BY_VAULT, KEY_PENDING_DELETE_SESSIONS, activeVid)
            .toMutableMap()
        pendingMap[bucketVid] = ((pendingMap[bucketVid].orEmpty()) + clean).distinct().takeLast(4096)
        // P3-2 / R3-P1 / R7-P1-4: Synchronous commit() with session's originating vault outbox prevents leaks.
        prefs.edit()
            .putString(KEY_DELETED_SESSIONS, dailyJson.encodeToString(deleted))
            .putString(KEY_PENDING_DELETE_BY_VAULT, dailyJson.encodeToString(pendingMap))
            .remove(KEY_PENDING_DELETE_SESSIONS)
            .commit()
    }

    @Synchronized
    override fun getPendingDeletedSessions(): Set<String> {
        val activeVid = getVaultId()
        val map = readVaultListsMap(KEY_PENDING_DELETE_BY_VAULT, KEY_PENDING_DELETE_SESSIONS, activeVid)
        return map[activeVid].orEmpty().toSet()
    }

    @Synchronized
    override fun removePendingDeletedSession(sessionId: String) {
        val clean = sessionId.trim()
        val activeVid = getVaultId()
        val map = readVaultListsMap(KEY_PENDING_DELETE_BY_VAULT, KEY_PENDING_DELETE_SESSIONS, activeVid)
            .toMutableMap()
        val updated = map[activeVid].orEmpty().filterNot { it == clean }
        if (updated.isEmpty()) map.remove(activeVid) else map[activeVid] = updated
        prefs.edit()
            .putString(KEY_PENDING_DELETE_BY_VAULT, dailyJson.encodeToString(map))
            .remove(KEY_PENDING_DELETE_SESSIONS)
            .commit()
    }

    @Synchronized
    override fun getLocallyRevokedMemories(): Set<String> {
        val activeVid = getVaultId()
        val map = readVaultListsMap(KEY_REVOKED_MEMORIES_BY_VAULT, KEY_REVOKED_MEMORIES, activeVid)
        return (map[""].orEmpty() + map[activeVid].orEmpty()).toSet()
    }

    @Synchronized
    override fun recordLocallyRevokedMemory(memoryId: String) =
        recordLocallyRevokedMemoryForVault(memoryId, getVaultId())

    @Synchronized
    override fun recordLocallyRevokedMemoryForVault(memoryId: String, targetVaultId: String) {
        val clean = memoryId.trim()
        if (clean.isEmpty()) return
        val bucketVid = targetVaultId.trim()
        val activeVid = getVaultId()
        val revokedMap = readVaultListsMap(KEY_REVOKED_MEMORIES_BY_VAULT, KEY_REVOKED_MEMORIES, activeVid)
            .toMutableMap()
        revokedMap[bucketVid] = ((revokedMap[bucketVid].orEmpty()) + clean).distinct().takeLast(8192)
        val pendingMap = readVaultListsMap(KEY_PENDING_REVOKE_BY_VAULT, KEY_PENDING_REVOKE_MEMORIES, activeVid)
            .toMutableMap()
        pendingMap[bucketVid] = ((pendingMap[bucketVid].orEmpty()) + clean).distinct().takeLast(8192)
        prefs.edit()
            .putString(KEY_REVOKED_MEMORIES_BY_VAULT, dailyJson.encodeToString(revokedMap))
            .putString(KEY_PENDING_REVOKE_BY_VAULT, dailyJson.encodeToString(pendingMap))
            .remove(KEY_REVOKED_MEMORIES)
            .remove(KEY_PENDING_REVOKE_MEMORIES)
            .commit()
    }

    @Synchronized
    override fun markMemoryTombstonedWithoutOutbox(memoryId: String) {
        val clean = memoryId.trim()
        if (clean.isEmpty()) return
        val activeVid = getVaultId()
        val revokedMap = readVaultListsMap(KEY_REVOKED_MEMORIES_BY_VAULT, KEY_REVOKED_MEMORIES, activeVid)
            .toMutableMap()
        revokedMap[activeVid] = ((revokedMap[activeVid].orEmpty()) + clean).distinct().takeLast(8192)
        prefs.edit()
            .putString(KEY_REVOKED_MEMORIES_BY_VAULT, dailyJson.encodeToString(revokedMap))
            .remove(KEY_REVOKED_MEMORIES)
            .commit()
    }

    @Synchronized
    override fun recordPendingScopedRevoke(memoryId: String, sessionId: String) =
        recordPendingScopedRevokeForVault(memoryId, sessionId, getVaultId())

    @Synchronized
    override fun recordPendingScopedRevokeForVault(memoryId: String, sessionId: String, targetVaultId: String) {
        val cleanMid = memoryId.trim()
        val cleanSid = sessionId.trim()
        if (cleanMid.isEmpty() || cleanSid.isEmpty()) return
        val bucketVid = targetVaultId.trim()
        val activeVid = getVaultId()
        val pendingMap = readVaultListsMap(KEY_PENDING_REVOKE_BY_VAULT, KEY_PENDING_REVOKE_MEMORIES, activeVid)
            .toMutableMap()
        pendingMap[bucketVid] = ((pendingMap[bucketVid].orEmpty()) + "$cleanMid@$cleanSid").distinct().takeLast(8192)
        prefs.edit()
            .putString(KEY_PENDING_REVOKE_BY_VAULT, dailyJson.encodeToString(pendingMap))
            .remove(KEY_PENDING_REVOKE_MEMORIES)
            .commit()
    }

    @Synchronized
    override fun getPendingRevokedMemories(): Set<String> {
        val activeVid = getVaultId()
        val map = readVaultListsMap(KEY_PENDING_REVOKE_BY_VAULT, KEY_PENDING_REVOKE_MEMORIES, activeVid)
        return map[activeVid].orEmpty().toSet()
    }

    @Synchronized
    override fun removePendingRevokedMemory(token: String) =
        removePendingRevokedMemoryForVault(token, getVaultId())

    @Synchronized
    override fun removePendingRevokedMemoryForVault(token: String, targetVaultId: String) {
        val clean = token.trim()
        val bucketVid = targetVaultId.trim()
        val activeVid = getVaultId()
        val map = readVaultListsMap(KEY_PENDING_REVOKE_BY_VAULT, KEY_PENDING_REVOKE_MEMORIES, activeVid)
            .toMutableMap()
        val updated = map[bucketVid].orEmpty().filterNot { it == clean }
        if (updated.isEmpty()) map.remove(bucketVid) else map[bucketVid] = updated
        prefs.edit()
            .putString(KEY_PENDING_REVOKE_BY_VAULT, dailyJson.encodeToString(map))
            .remove(KEY_PENDING_REVOKE_MEMORIES)
            .commit()
    }

    @Synchronized
    override fun hasAnyPendingOperationsAcrossVaults(): Boolean {
        val activeVid = getVaultId()
        val delMap = readVaultListsMap(KEY_PENDING_DELETE_BY_VAULT, KEY_PENDING_DELETE_SESSIONS, activeVid)
        val revMap = readVaultListsMap(KEY_PENDING_REVOKE_BY_VAULT, KEY_PENDING_REVOKE_MEMORIES, activeVid)
        return delMap.values.any { it.isNotEmpty() } || revMap.values.any { it.isNotEmpty() }
    }

    @Synchronized
    override fun adoptUnboundPendingOperations(targetVaultId: String, currentEndpoint: String) {
        val target = targetVaultId.trim()
        if (target.isEmpty()) return
        val cleanEp = currentEndpoint.trim().trimEnd('/')
        val rjobEndpoints = readStringMap(KEY_REVIEW_JOB_ENDPOINTS)
        // R8-P1-3: Only migrate unbound deletions/revocations whose session endpoint is empty or matches currentEndpoint!
        val delMap = readVaultListsMap(KEY_PENDING_DELETE_BY_VAULT, KEY_PENDING_DELETE_SESSIONS, "").toMutableMap()
        delMap[""]?.takeIf { it.isNotEmpty() }?.let { unbound ->
            val (matching, remaining) = unbound.partition { sid ->
                val jobEp = rjobEndpoints[sid].orEmpty()
                cleanEp.isEmpty() || jobEp.isEmpty() || jobEp == cleanEp
            }
            if (matching.isNotEmpty()) {
                delMap[target] = (delMap[target].orEmpty() + matching).distinct().takeLast(4096)
            }
            if (remaining.isEmpty()) delMap.remove("") else delMap[""] = remaining
        }
        val revMap = readVaultListsMap(KEY_PENDING_REVOKE_BY_VAULT, KEY_PENDING_REVOKE_MEMORIES, "").toMutableMap()
        revMap[""]?.takeIf { it.isNotEmpty() }?.let { unbound ->
            val (matching, remaining) = unbound.partition { tok ->
                val scopedSid = tok.substringAfter('@', "").trim()
                val jobEp = if (scopedSid.isNotEmpty()) rjobEndpoints[scopedSid].orEmpty() else ""
                cleanEp.isEmpty() || jobEp.isEmpty() || jobEp == cleanEp
            }
            if (matching.isNotEmpty()) {
                revMap[target] = (revMap[target].orEmpty() + matching).distinct().takeLast(8192)
            }
            if (remaining.isEmpty()) revMap.remove("") else revMap[""] = remaining
        }
        val localRevMap = readVaultListsMap(KEY_REVOKED_MEMORIES_BY_VAULT, KEY_REVOKED_MEMORIES, "").toMutableMap()
        localRevMap.remove("")?.takeIf { it.isNotEmpty() }?.let { unbound ->
            localRevMap[target] = (localRevMap[target].orEmpty() + unbound).distinct().takeLast(8192)
        }
        val dismissedMap = readVaultListsMap(KEY_DISMISSED_CARDS_BY_VAULT, KEY_DISMISSED_CARD_IDS, "").toMutableMap()
        dismissedMap.remove("")?.takeIf { it.isNotEmpty() }?.let { unbound ->
            dismissedMap[target] = (dismissedMap[target].orEmpty() + unbound).distinct().takeLast(2048)
        }
        val rjobVaults = readStringMap(KEY_REVIEW_JOB_VAULTS).toMutableMap()
        for ((sid, vid) in rjobVaults.entries) {
            val jobEp = rjobEndpoints[sid].orEmpty()
            // R8-P2-3: Never assign a vault onto a session already bound to a non-empty endpoint unless currentEndpoint matches it!
            if (vid.isEmpty() && (jobEp.isEmpty() || jobEp == cleanEp)) {
                rjobVaults[sid] = target
            }
        }
        prefs.edit()
            .putString(KEY_VAULT_ID, target)
            .putString(KEY_PENDING_DELETE_BY_VAULT, dailyJson.encodeToString(delMap))
            .putString(KEY_PENDING_REVOKE_BY_VAULT, dailyJson.encodeToString(revMap))
            .putString(KEY_REVOKED_MEMORIES_BY_VAULT, dailyJson.encodeToString(localRevMap))
            .putString(KEY_DISMISSED_CARDS_BY_VAULT, dailyJson.encodeToString(dismissedMap))
            .putString(KEY_REVIEW_JOB_VAULTS, dailyJson.encodeToString(rjobVaults))
            .remove(KEY_PENDING_DELETE_SESSIONS)
            .remove(KEY_PENDING_REVOKE_MEMORIES)
            .remove(KEY_REVOKED_MEMORIES)
            .remove(KEY_DISMISSED_CARD_IDS)
            .commit()
    }

    @Synchronized
    override fun resetActiveVaultMirror(newVaultId: String): Set<String> {
        migrateLegacyV2ListsLocked()
        val prevVid = getVaultId()
        if (prevVid.isNotEmpty()) {
            val existingDismissed = readVaultListsMap(KEY_DISMISSED_CARDS_BY_VAULT, KEY_DISMISSED_CARD_IDS, prevVid)
            if (prefs.contains(KEY_DISMISSED_CARD_IDS)) {
                prefs.edit()
                    .putString(KEY_DISMISSED_CARDS_BY_VAULT, dailyJson.encodeToString(existingDismissed))
                    .remove(KEY_DISMISSED_CARD_IDS)
                    .commit()
            }
            // R8-P2-3: Only freeze truly endpoint-unbound jobs; never overwrite jobs already bound to another endpoint!
            val vMap = readStringMap(KEY_REVIEW_JOB_VAULTS).toMutableMap()
            val epMap = readStringMap(KEY_REVIEW_JOB_ENDPOINTS)
            var dirty = false
            for ((sid, v) in vMap.entries) {
                if (v.isEmpty() && epMap[sid].isNullOrEmpty()) {
                    vMap[sid] = prevVid
                    dirty = true
                }
            }
            if (dirty) {
                prefs.edit().putString(KEY_REVIEW_JOB_VAULTS, dailyJson.encodeToString(vMap)).commit()
            }
        }
        val oldCards = readList(KEY_SYNCED_GATEWAY_CARDS).toSet()
        prefs.edit()
            .putString(KEY_VAULT_ID, newVaultId.trim())
            .putLong(KEY_CURSOR, 0L)
            .remove(KEY_APPLIED_MEMORY_CURSORS)
            .remove(KEY_MEMORY_CONTRIBUTORS)
            .remove(KEY_SYNCED_GATEWAY_CARDS)
            .commit()
        return oldCards
    }

    @Synchronized
    override fun recordFactOriginVault(factId: String, originVaultId: String) {
        val cleanId = factId.trim()
        val cleanVid = originVaultId.trim()
        if (cleanId.isEmpty() || cleanVid.isEmpty()) return
        val map = readStringMap(KEY_FACT_ORIGIN_VAULTS).toMutableMap()
        map.remove(cleanId)
        map[cleanId] = cleanVid
        while (map.size > 8192) {
            map.remove(map.keys.first())
        }
        prefs.edit().putString(KEY_FACT_ORIGIN_VAULTS, dailyJson.encodeToString(map)).commit()
    }

    @Synchronized
    override fun getFactOriginVault(factId: String): String =
        readStringMap(KEY_FACT_ORIGIN_VAULTS)[factId.trim()].orEmpty()

    @Synchronized
    override fun recordDismissedCardId(cardId: String) {
        val clean = cardId.trim()
        if (clean.isEmpty()) return
        val activeVid = getVaultId()
        val map = readVaultListsMap(KEY_DISMISSED_CARDS_BY_VAULT, KEY_DISMISSED_CARD_IDS, activeVid).toMutableMap()
        map[activeVid] = ((map[activeVid].orEmpty()) + clean).distinct().takeLast(2048)
        prefs.edit()
            .putString(KEY_DISMISSED_CARDS_BY_VAULT, dailyJson.encodeToString(map))
            .remove(KEY_DISMISSED_CARD_IDS)
            .commit()
    }

    @Synchronized
    override fun getDismissedCardIds(): Set<String> {
        val activeVid = getVaultId()
        val map = readVaultListsMap(KEY_DISMISSED_CARDS_BY_VAULT, KEY_DISMISSED_CARD_IDS, activeVid)
        return (map[""].orEmpty() + map[activeVid].orEmpty()).toSet()
    }

    @Synchronized
    override fun recordReviewJobOrigin(sessionId: String, originVaultId: String, originEndpoint: String) {
        val cleanSid = sessionId.trim()
        if (cleanSid.isEmpty()) return
        val cleanVid = originVaultId.trim()
        val cleanEp = originEndpoint.trim().trimEnd('/')
        val vMap = readStringMap(KEY_REVIEW_JOB_VAULTS).toMutableMap()
        val epMap = readStringMap(KEY_REVIEW_JOB_ENDPOINTS).toMutableMap()
        val existingEp = epMap[cleanSid].orEmpty()
        if (existingEp.isNotEmpty() && cleanEp.isNotEmpty() && existingEp != cleanEp) {
            return
        }
        if (vMap[cleanSid].isNullOrEmpty()) {
            vMap[cleanSid] = cleanVid
        }
        if (existingEp.isEmpty()) {
            epMap[cleanSid] = cleanEp
        }
        prefs.edit()
            .putString(KEY_REVIEW_JOB_VAULTS, dailyJson.encodeToString(vMap))
            .putString(KEY_REVIEW_JOB_ENDPOINTS, dailyJson.encodeToString(epMap))
            .commit()
    }

    @Synchronized
    override fun getReviewJobOriginVault(sessionId: String): String =
        readStringMap(KEY_REVIEW_JOB_VAULTS)[sessionId.trim()].orEmpty()

    @Synchronized
    override fun getReviewJobOriginEndpoint(sessionId: String): String =
        readStringMap(KEY_REVIEW_JOB_ENDPOINTS)[sessionId.trim()].orEmpty()

    @Synchronized
    override fun freezeUnboundReviewJobsToOrigin(originVaultId: String, originEndpoint: String) {
        val cleanVid = originVaultId.trim()
        val cleanEp = originEndpoint.trim().trimEnd('/')
        val vMap = readStringMap(KEY_REVIEW_JOB_VAULTS).toMutableMap()
        val epMap = readStringMap(KEY_REVIEW_JOB_ENDPOINTS).toMutableMap()
        var dirty = false
        if (cleanVid.isNotEmpty()) {
            for ((sid, v) in vMap.entries) {
                val existingEp = epMap[sid].orEmpty()
                if (v.isEmpty() && (existingEp.isEmpty() || existingEp == cleanEp)) {
                    vMap[sid] = cleanVid
                    dirty = true
                }
            }
        }
        if (cleanEp.isNotEmpty()) {
            for ((sid, ep) in epMap.entries) {
                if (ep.isEmpty()) {
                    epMap[sid] = cleanEp
                    dirty = true
                }
            }
        }
        if (dirty) {
            prefs.edit()
                .putString(KEY_REVIEW_JOB_VAULTS, dailyJson.encodeToString(vMap))
                .putString(KEY_REVIEW_JOB_ENDPOINTS, dailyJson.encodeToString(epMap))
                .commit()
        }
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

    @Synchronized
    override fun getSyncedGatewayCardIds(): Set<String> = readList(KEY_SYNCED_GATEWAY_CARDS).toSet()

    @Synchronized
    override fun recordSyncedGatewayCardIds(cardIds: Collection<String>) {
        val incoming = cardIds.map { it.trim() }.filter { it.isNotEmpty() }
        if (incoming.isEmpty()) return
        val merged = (readList(KEY_SYNCED_GATEWAY_CARDS) + incoming).distinct().takeLast(2048)
        prefs.edit().putString(KEY_SYNCED_GATEWAY_CARDS, dailyJson.encodeToString(merged)).commit()
    }

    @Synchronized
    override fun removeSyncedGatewayCardIds(cardIds: Collection<String>) {
        val target = cardIds.map { it.trim() }.filter { it.isNotEmpty() }.toSet()
        if (target.isEmpty()) return
        val remaining = readList(KEY_SYNCED_GATEWAY_CARDS).filterNot { it in target }
        prefs.edit().putString(KEY_SYNCED_GATEWAY_CARDS, dailyJson.encodeToString(remaining)).commit()
    }

    private fun readAppliedCursorsMap(): Map<String, Long> {
        val raw = prefs.getString(KEY_APPLIED_MEMORY_CURSORS, null)?.takeIf { it.isNotBlank() } ?: return emptyMap()
        return runCatching { dailyJson.decodeFromString<Map<String, Long>>(raw) }.getOrDefault(emptyMap())
    }

    private fun readVaultListsMap(mapKey: String, legacyListKey: String, legacyVaultBucket: String): Map<String, List<String>> {
        val raw = prefs.getString(mapKey, null)?.takeIf { it.isNotBlank() }
        if (raw != null) {
            return runCatching { dailyJson.decodeFromString<Map<String, List<String>>>(raw) }.getOrDefault(emptyMap())
        }
        val legacy = readList(legacyListKey)
        return if (legacy.isNotEmpty()) mapOf(legacyVaultBucket to legacy) else emptyMap()
    }

    private fun readContributorsMap(): Map<String, List<String>> {
        val raw = prefs.getString(KEY_MEMORY_CONTRIBUTORS, null)?.takeIf { it.isNotBlank() } ?: return emptyMap()
        return runCatching { dailyJson.decodeFromString<Map<String, List<String>>>(raw) }.getOrDefault(emptyMap())
    }

    private fun readStringMap(key: String): Map<String, String> {
        val raw = prefs.getString(key, null)?.takeIf { it.isNotBlank() } ?: return emptyMap()
        return runCatching { dailyJson.decodeFromString<Map<String, String>>(raw) }.getOrDefault(emptyMap())
    }

    private fun readList(key: String): List<String> {
        val raw = prefs.getString(key, null)?.takeIf { it.isNotBlank() } ?: return emptyList()
        return runCatching { dailyJson.decodeFromString<List<String>>(raw) }.getOrDefault(emptyList())
    }

    companion object {
        private const val KEY_VAULT_ID = "gateway_memory_vault_id_v2"
        private const val KEY_CURSOR = "gateway_memory_sync_cursor_v2"
        private const val KEY_APPLIED_MEMORY_CURSORS = "gateway_applied_memory_cursors_v3"
        private const val KEY_DELETED_SESSIONS = "gateway_locally_deleted_sessions_v2"
        private const val KEY_PENDING_DELETE_SESSIONS = "gateway_pending_delete_sessions_v2"
        private const val KEY_PENDING_DELETE_BY_VAULT = "gateway_pending_delete_by_vault_v3"
        private const val KEY_REVOKED_MEMORIES = "gateway_locally_revoked_memories_v2"
        private const val KEY_REVOKED_MEMORIES_BY_VAULT = "gateway_revoked_memories_by_vault_v3"
        private const val KEY_PENDING_REVOKE_MEMORIES = "gateway_pending_revoke_memories_v2"
        private const val KEY_PENDING_REVOKE_BY_VAULT = "gateway_pending_revoke_by_vault_v3"
        private const val KEY_MEMORY_CONTRIBUTORS = "gateway_memory_contributors_map_v2"
        private const val KEY_SYNCED_GATEWAY_CARDS = "gateway_synced_card_ids_v3"
        private const val KEY_FACT_ORIGIN_VAULTS = "gateway_fact_origin_vaults_v4"
        private const val KEY_DISMISSED_CARD_IDS = "gateway_dismissed_card_ids_v4"
        private const val KEY_DISMISSED_CARDS_BY_VAULT = "gateway_dismissed_cards_by_vault_v5"
        private const val KEY_REVIEW_JOB_VAULTS = "gateway_review_job_vaults_v4"
        private const val KEY_REVIEW_JOB_ENDPOINTS = "gateway_review_job_endpoints_v4"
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
        originEndpoint: String = "",
    ): ReviewJobEntity {
        syncCursorStore.recordReviewJobOrigin(sessionId, syncCursorStore.getVaultId(), originEndpoint)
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

    suspend fun resolveSafeReviewTarget(
        sessionId: String,
        gatewayApi: ReviewGatewayApi?,
        currentEndpoint: String = "",
    ): Pair<ReviewGatewayApi?, String?> {
        if (gatewayApi == null) return null to null
        val cleanSid = sessionId.trim()
        val cleanCurrentEp = currentEndpoint.trim().trimEnd('/')
        val jobOriginVid = syncCursorStore.getReviewJobOriginVault(cleanSid)
        val jobOriginEp = syncCursorStore.getReviewJobOriginEndpoint(cleanSid)
        val activeVid = syncCursorStore.getVaultId()
        if (jobOriginEp.isNotBlank() && cleanCurrentEp.isNotBlank() && jobOriginEp != cleanCurrentEp) {
            return null to null
        }
        if (jobOriginVid.isNotBlank() && activeVid.isNotBlank() && jobOriginVid != activeVid) {
            return null to null
        }
        if (jobOriginVid.isNotBlank()) {
            val probe = gatewayApi.fetchMemorySync(afterCursor = syncCursorStore.getCursor(), limit = 1)
            // R7-P1-2: Require a positive live probe matching jobOriginVid; failed/503 probes MUST NOT upload!
            if (probe == null || probe.vaultId.trim() != jobOriginVid) {
                return null to null
            }
            return gatewayApi to jobOriginVid
        }
        return gatewayApi to activeVid.ifEmpty { null }
    }

    suspend fun loadSessionReviewWithOriginGuard(
        sessionId: String,
        reviewRepository: SellerReviewRepository,
        gatewayApi: ReviewGatewayApi?,
        currentEndpoint: String = "",
        preferCachedOnline: Boolean = true,
    ): SessionReviewData {
        val (safeApi, expectedVid) = resolveSafeReviewTarget(sessionId, gatewayApi, currentEndpoint)
        return reviewRepository.loadOfflineOrRefresh(
            sessionId = sessionId,
            onlineApi = safeApi,
            preferCachedOnline = preferCachedOnline,
            expectedVaultId = expectedVid,
        )
    }

    suspend fun processPendingReviewJobs(
        reviewRepository: SellerReviewRepository,
        gatewayApi: ReviewGatewayApi? = null,
        nowMs: Long = System.currentTimeMillis(),
        currentEndpoint: String = "",
    ): Int {
        val pending = reviewJobDao.listPendingOrFailed()
        var succeeded = 0
        for (job in pending) {
            if (sessionDao.getById(job.sessionId) == null) {
                reviewJobDao.deleteForSession(job.sessionId)
                continue
            }
            val (safeApi, expectedVid) = resolveSafeReviewTarget(job.sessionId, gatewayApi, currentEndpoint)
            if (safeApi == null && gatewayApi != null) {
                // Ensure offline local fallback exists on device without uploading transcript to the mismatched Gateway,
                // while keeping the job PENDING for its originating vault/endpoint!
                val offlineOnly = runCatching {
                    reviewRepository.loadOfflineOrRefresh(job.sessionId, onlineApi = null)
                }.getOrNull()
                if (offlineOnly != null) {
                    ledgerMutex.withLock {
                        if (sessionDao.getById(job.sessionId) != null) {
                            syncCommitmentsLocked(job.sessionId, offlineOnly, scopeId = "default", nowMs = nowMs)
                        }
                    }
                }
                continue
            }

            // Atomic claim on exact revision prevents concurrent double-processing (P1-11).
            val claimed = reviewJobDao.claimJob(job.jobId, job.inputRevision, nowMs)
            if (claimed == 0) continue

            val result = runCatching {
                reviewRepository.loadOfflineOrRefresh(
                    job.sessionId,
                    safeApi,
                    preferCachedOnline = true,
                    expectedVaultId = expectedVid,
                )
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
        // P3-2 / R7-P1-4: Persist deletion tombstone & queue Gateway outbox under the session's ORIGINATING vault!
        val targetDeleteVaultId = syncCursorStore.getReviewJobOriginVault(sessionId).ifEmpty {
            syncCursorStore.getVaultId()
        }
        syncCursorStore.recordLocallyDeletedSessionForVault(sessionId, targetDeleteVaultId)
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

    suspend fun applyLiveInsightCard(
        card: SecondBrainInsightCard,
        currentEndpoint: String = "",
    ): Boolean = ledgerMutex.withLock {
        val cleanCid = card.cardId.trim()
        val cleanSid = card.sessionId.trim()
        if (cleanCid.isEmpty() || cleanSid.isEmpty()) return@withLock false
        val cleanCardVid = card.vaultId.trim()
        val activeVid = syncCursorStore.getVaultId()
        if (cleanCardVid.isNotBlank()) {
            if (activeVid.isBlank() && syncCursorStore.getCursor() == 0L) {
                syncCursorStore.adoptUnboundPendingOperations(cleanCardVid, currentEndpoint)
            } else if (activeVid != cleanCardVid) {
                return@withLock false
            }
        }
        val incomingSeq = card.cursorSeq
        val appliedSeq = syncCursorStore.getAppliedCardCursor(cleanCid)
        // R6-P1-8: Reject delayed WebSocket cards whose cursorSeq is older than a remotely synced revocation!
        if (appliedSeq > 0L && (incomingSeq <= 0L || incomingSeq < appliedSeq)) {
            return@withLock false
        }
        if (cleanSid in syncCursorStore.getLocallyDeletedSessions() || cleanCid in syncCursorStore.getDismissedCardIds()) {
            return@withLock false
        }
        if (incomingSeq > appliedSeq) {
            syncCursorStore.setAppliedCardCursor(cleanCid, incomingSeq)
        }
        persistSyncedInsightCardLocked(card)
        syncCursorStore.recordSyncedGatewayCardIds(listOf(cleanCid))
        true
    }

    suspend fun loadActiveInsightCards(limit: Int = 30): List<SecondBrainInsightCard> = ledgerMutex.withLock {
        loadActiveInsightCardsLocked(limit)
    }

    suspend fun dismissSyncedInsightCard(cardId: String, limit: Int = 30): List<SecondBrainInsightCard> =
        ledgerMutex.withLock {
            val cleanCid = cardId.trim()
            if (cleanCid.isNotEmpty()) {
                syncCursorStore.recordDismissedCardId(cleanCid)
                syncCursorStore.removeSyncedGatewayCardIds(listOf(cleanCid))
                memoryFactDao.deleteById("ic_$cleanCid")
            }
            loadActiveInsightCardsLocked(limit)
        }

    private suspend fun persistSyncedInsightCardLocked(card: SecondBrainInsightCard) {
        val dto = StoredSyncedCardPayload(
            cardId = card.cardId,
            traceId = card.traceId,
            sessionId = card.sessionId,
            triggerTurnId = card.triggerTurnId,
            kind = card.kind,
            headline = card.headline,
            summary = card.summary,
            keyPoints = card.keyPoints,
            suggestedAction = card.suggestedAction,
            contextVersion = card.contextVersion,
            createdAtMs = card.createdAtMs,
            channel = card.channel,
            vaultId = card.vaultId,
            cursorSeq = card.cursorSeq,
        )
        memoryFactDao.upsert(
            MemoryFactEntity(
                factId = "ic_${card.cardId}",
                sessionId = card.sessionId,
                scopeId = "synced_insight_card",
                summary = "${card.headline}\n${card.summary}".trim(),
                trustLevel = "second_brain_card",
                sourceRefsJson = dailyJson.encodeToString(dto),
                ownerApproved = false,
                createdAtMs = card.createdAtMs,
            ),
        )
    }

    private suspend fun loadActiveInsightCardsLocked(limit: Int = 30): List<SecondBrainInsightCard> {
        val deletedSids = syncCursorStore.getLocallyDeletedSessions()
        val dismissedIds = syncCursorStore.getDismissedCardIds()
        val rows = memoryFactDao.listForScope("synced_insight_card")
        val decoded = mutableListOf<SecondBrainInsightCard>()
        for (row in rows) {
            val dto = runCatching { dailyJson.decodeFromString<StoredSyncedCardPayload>(row.sourceRefsJson) }.getOrNull()
                ?: continue
            if (dto.cardId in dismissedIds || dto.sessionId in deletedSids) {
                continue
            }
            decoded.add(
                SecondBrainInsightCard(
                    cardId = dto.cardId,
                    traceId = dto.traceId,
                    sessionId = dto.sessionId,
                    triggerTurnId = dto.triggerTurnId,
                    kind = dto.kind,
                    headline = dto.headline,
                    summary = dto.summary,
                    keyPoints = dto.keyPoints,
                    suggestedAction = dto.suggestedAction,
                    contextVersion = dto.contextVersion,
                    createdAtMs = dto.createdAtMs,
                    channel = dto.channel,
                    vaultId = dto.vaultId,
                    cursorSeq = dto.cursorSeq,
                ),
            )
            if (decoded.size >= limit.coerceAtLeast(1)) break
        }
        return decoded
    }

    /**
     * Applies a real-time WebSocket `memory_saved` push into Room `memory_facts` unless the
     * memory or its contributing sessions were already revoked/deleted locally.
     */
    suspend fun applyLiveSyncedMemory(
        item: SyncedSecondBrainMemory,
        currentEndpoint: String = "",
    ): Boolean = ledgerMutex.withLock {
        applySyncedMemoryLocked(item, currentEndpoint)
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
        currentEndpoint: String = "",
    ): Boolean {
        val cleanId = factId.trim()
        val cleanScopeSid = scopeSessionId?.trim().orEmpty()
        if (cleanId.isEmpty()) return false
        val outboxToken = if (cleanScopeSid.isNotEmpty()) "$cleanId@$cleanScopeSid" else cleanId
        val originVaultId = ledgerMutex.withLock {
            val resolvedOrigin = syncCursorStore.getFactOriginVault(cleanId).ifEmpty { syncCursorStore.getVaultId() }
            memoryFactDao.deleteById(cleanId)
            syncCursorStore.removeMemoryContributors(cleanId)
            if (cleanScopeSid.isNotEmpty()) {
                syncCursorStore.recordPendingScopedRevokeForVault(cleanId, cleanScopeSid, resolvedOrigin)
            } else {
                syncCursorStore.recordLocallyRevokedMemoryForVault(cleanId, resolvedOrigin)
            }
            resolvedOrigin
        }
        if (!cleanId.startsWith("mem_")) {
            ledgerMutex.withLock {
                syncCursorStore.removePendingRevokedMemoryForVault(outboxToken, originVaultId)
            }
            return true
        }
        if (gatewayApi != null) {
            // R4-P1-2 / R4-P1-3 / R5-P1-9: Serialize network revoke under syncMutex, route strictly to
            // the fact's true originVaultId, require an exact positive vault probe when bound, and re-verify!
            syncMutex.withLock {
                if (syncCursorStore.getVaultId() != originVaultId) {
                    return@withLock
                }
                if (originVaultId.isNotBlank()) {
                    val probe = gatewayApi.fetchMemorySync(afterCursor = syncCursorStore.getCursor(), limit = 1)
                    if (probe == null || probe.vaultId.trim() != originVaultId) {
                        return@withLock
                    }
                }
                val (ok, updatedMem) = gatewayApi.revokeMemoryReturningUpdated(
                    memoryId = cleanId,
                    sessionId = cleanScopeSid.ifEmpty { null },
                    expectedVaultId = originVaultId.ifEmpty { null },
                )
                if (ok) {
                    ledgerMutex.withLock {
                        if (syncCursorStore.getVaultId() == originVaultId) {
                            syncCursorStore.removePendingRevokedMemoryForVault(outboxToken, originVaultId)
                            if (updatedMem != null) {
                                applySyncedMemoryLocked(updatedMem, currentEndpoint)
                            } else if (cleanScopeSid.isNotEmpty()) {
                                syncCursorStore.markMemoryTombstonedWithoutOutbox(cleanId)
                            }
                        }
                    }
                }
            }
        }
        return true
    }

    private enum class VaultEpochOutcome {
        UNCHANGED,
        RESET_PERFORMED,
        RESET_LIMIT_EXCEEDED,
    }

    suspend fun resetMirrorForEndpointSwitch() = syncMutex.withLock {
        ledgerMutex.withLock {
            memoryFactDao.deleteAllSecondBrainFacts()
            syncCursorStore.resetActiveVaultMirror("")
        }
    }

    /**
     * Verifies remote `vault_id` BEFORE flushing vault-scoped offline session deletions & memory
     * revocations, then pulls incremental cursor pages (`/api/v1/memories/sync`) into Room & InsightCards.
     */
    suspend fun syncFromGateway(
        gatewayApi: ReviewGatewayApi,
        maxPages: Int = 8,
        currentEndpoint: String = "",
        isTargetStillCurrent: () -> Boolean = { true },
        onCardsSynced: ((List<SecondBrainInsightCard>, Set<String>) -> Unit)? = null,
        onVaultReset: ((Set<String>) -> Unit)? = null,
        onMemoriesRevoked: ((Set<String>) -> Unit)? = null,
        onMemoriesUpdated: ((List<SyncedSecondBrainMemory>) -> Unit)? = null,
    ): Int = syncMutex.withLock {
        if (!isTargetStillCurrent()) return@withLock 0
        var vaultResetCount = 0
        val maxVaultResets = 3

        suspend fun flushOutboxForActiveVault(): Boolean {
            if (!isTargetStillCurrent()) return false
            val activeFlushVid = syncCursorStore.getVaultId().ifEmpty { null }
            for (pendingSid in syncCursorStore.getPendingDeletedSessions()) {
                if (!isTargetStillCurrent()) return false
                if (gatewayApi.deleteGatewaySession(pendingSid, expectedVaultId = activeFlushVid)) {
                    if (!isTargetStillCurrent()) return false
                    syncCursorStore.removePendingDeletedSession(pendingSid)
                } else {
                    return false
                }
            }
            for (pendingToken in syncCursorStore.getPendingRevokedMemories()) {
                if (!isTargetStillCurrent()) return false
                val parts = pendingToken.split('@', limit = 2)
                val mid = parts[0].trim()
                val scopedSid = parts.getOrNull(1)?.trim()?.takeIf { it.isNotEmpty() }
                val (ok, updatedMem) = gatewayApi.revokeMemoryReturningUpdated(
                    mid,
                    scopedSid,
                    expectedVaultId = activeFlushVid,
                )
                if (!isTargetStillCurrent()) return false
                if (ok) {
                    ledgerMutex.withLock {
                        if (!isTargetStillCurrent()) return false
                        syncCursorStore.removePendingRevokedMemory(pendingToken)
                        if (updatedMem != null) {
                            applySyncedMemoryLocked(updatedMem, currentEndpoint)
                        } else if (scopedSid != null) {
                            syncCursorStore.markMemoryTombstonedWithoutOutbox(mid)
                        }
                    }
                } else {
                    return false
                }
            }
            return true
        }

        suspend fun inspectAndAlignVaultEpoch(remoteVaultId: String, prevCursor: Long): VaultEpochOutcome {
            if (!isTargetStillCurrent()) return VaultEpochOutcome.RESET_LIMIT_EXCEEDED
            val cleanRemoteVid = remoteVaultId.trim()
            val storedVid = syncCursorStore.getVaultId()
            val vaultChanged = when {
                storedVid.isNotBlank() && cleanRemoteVid != storedVid -> true
                storedVid.isBlank() && cleanRemoteVid.isNotBlank() && prevCursor > 0L -> true
                else -> false
            }
            if (vaultChanged) {
                if (vaultResetCount >= maxVaultResets) {
                    return VaultEpochOutcome.RESET_LIMIT_EXCEEDED
                }
                vaultResetCount += 1
                val oldSyncedCards = ledgerMutex.withLock {
                    if (!isTargetStillCurrent()) return VaultEpochOutcome.RESET_LIMIT_EXCEEDED
                    memoryFactDao.deleteAllSecondBrainFacts()
                    syncCursorStore.resetActiveVaultMirror(cleanRemoteVid)
                }
                if (isTargetStillCurrent()) {
                    onVaultReset?.invoke(oldSyncedCards)
                }
                return VaultEpochOutcome.RESET_PERFORMED
            }
            if (storedVid.isBlank() && cleanRemoteVid.isNotBlank()) {
                syncCursorStore.adoptUnboundPendingOperations(cleanRemoteVid, currentEndpoint)
            }
            return VaultEpochOutcome.UNCHANGED
        }

        // R3-P1: Inspect remote vault_id BEFORE flushing destructive outbox mutations so Vault A's
        // pending deletions/revocations are NEVER sent to or cleared against Vault B!
        if (syncCursorStore.hasAnyPendingOperationsAcrossVaults()) {
            val probe = gatewayApi.fetchMemorySync(afterCursor = syncCursorStore.getCursor(), limit = 1)
                ?: return@withLock 0
            if (!isTargetStillCurrent()) return@withLock 0
            if (inspectAndAlignVaultEpoch(probe.vaultId, syncCursorStore.getCursor()) == VaultEpochOutcome.RESET_LIMIT_EXCEEDED) {
                return@withLock 0
            }
        }

        if (!flushOutboxForActiveVault()) {
            return@withLock 0
        }

        var cursor = syncCursorStore.getCursor()
        var appliedCount = 0
        var pageCount = 0
        while (pageCount < maxPages.coerceAtLeast(1)) {
            if (!isTargetStillCurrent()) break
            pageCount += 1
            val prevCursor = cursor
            val batch = gatewayApi.fetchMemorySync(afterCursor = cursor, limit = 100) ?: break
            if (!isTargetStillCurrent()) break

            when (inspectAndAlignVaultEpoch(batch.vaultId, prevCursor)) {
                VaultEpochOutcome.RESET_LIMIT_EXCEEDED -> break
                VaultEpochOutcome.RESET_PERFORMED -> {
                    val hadTargetOutbox = syncCursorStore.getPendingDeletedSessions().isNotEmpty() ||
                        syncCursorStore.getPendingRevokedMemories().isNotEmpty()
                    if (!flushOutboxForActiveVault()) {
                        return@withLock 0
                    }
                    cursor = 0L
                    if (prevCursor > 0L || hadTargetOutbox) {
                        pageCount -= 1
                        continue
                    }
                }
                VaultEpochOutcome.UNCHANGED -> Unit
            }

            val activeCards = mutableListOf<SecondBrainInsightCard>()
            val revokedCardIds = linkedSetOf<String>()
            val revokedMemoryIds = linkedSetOf<String>()
            val appliedMemories = mutableListOf<SyncedSecondBrainMemory>()
            var topRoomCards: List<SecondBrainInsightCard> = emptyList()

            var abortedMidBatch = false
            ledgerMutex.withLock {
                if (!isTargetStillCurrent()) {
                    abortedMidBatch = true
                    return@withLock
                }
                val deletedSessions = syncCursorStore.getLocallyDeletedSessions()
                val dismissedCards = syncCursorStore.getDismissedCardIds()
                for (mem in batch.memories) {
                    if (mem.status == "revoked") {
                        revokedMemoryIds.add(mem.memoryId.trim())
                    }
                    if (applySyncedMemoryLocked(mem, currentEndpoint)) {
                        appliedCount += 1
                        appliedMemories.add(mem)
                    }
                }
                for (delta in batch.cards) {
                    val card = delta.card
                    val appliedCardSeq = syncCursorStore.getAppliedCardCursor(card.cardId)
                    if (appliedCardSeq > 0L && delta.cursorSeq > 0L && delta.cursorSeq < appliedCardSeq) {
                        continue
                    }
                    if (delta.cursorSeq > appliedCardSeq) {
                        syncCursorStore.setAppliedCardCursor(card.cardId, delta.cursorSeq)
                    }
                    if (delta.status == "revoked" || card.sessionId in deletedSessions) {
                        revokedCardIds.add(card.cardId)
                        syncCursorStore.recordDismissedCardId(card.cardId)
                        memoryFactDao.deleteById("ic_${card.cardId}")
                    } else if (card.cardId !in dismissedCards && card.cardId !in syncCursorStore.getDismissedCardIds()) {
                        activeCards.add(card)
                        persistSyncedInsightCardLocked(card)
                    }
                }
                if (activeCards.isNotEmpty()) {
                    syncCursorStore.recordSyncedGatewayCardIds(activeCards.map { it.cardId })
                }
                if (revokedCardIds.isNotEmpty()) {
                    syncCursorStore.removeSyncedGatewayCardIds(revokedCardIds)
                }
                if (activeCards.isNotEmpty() || revokedCardIds.isNotEmpty()) {
                    topRoomCards = loadActiveInsightCardsLocked(limit = 30)
                }
            }

            if (abortedMidBatch || !isTargetStillCurrent()) {
                break
            }
            if (revokedMemoryIds.isNotEmpty()) {
                onMemoriesRevoked?.invoke(revokedMemoryIds)
            }
            if (appliedMemories.isNotEmpty()) {
                onMemoriesUpdated?.invoke(appliedMemories)
            }
            // R4-P2-2 / R5-P2-4: Persist Room-backed InsightCard inbox synchronously BEFORE committing durable sync cursor!
            if (activeCards.isNotEmpty() || revokedCardIds.isNotEmpty()) {
                onCardsSynced?.invoke(topRoomCards.ifEmpty { activeCards }, revokedCardIds)
            }
            if (batch.nextCursor > cursor) {
                cursor = batch.nextCursor
                syncCursorStore.setCursor(cursor)
            }
            if (!batch.hasMore || batch.nextCursor <= prevCursor) {
                break
            }
        }
        appliedCount
    }

    private suspend fun applySyncedMemoryLocked(
        item: SyncedSecondBrainMemory,
        currentEndpoint: String = "",
    ): Boolean {
        val cleanId = item.memoryId.trim()
        if (cleanId.isEmpty()) return false
        val cleanItemVid = item.vaultId.trim()
        val activeVid = syncCursorStore.getVaultId()
        if (cleanItemVid.isNotBlank()) {
            if (activeVid.isBlank() && syncCursorStore.getCursor() == 0L) {
                // R5-P1-7 / R8-P1-3: Bind unbound cursor store using currentEndpoint so foreign-endpoint outboxes stay isolated!
                syncCursorStore.adoptUnboundPendingOperations(cleanItemVid, currentEndpoint)
            } else if (activeVid != cleanItemVid) {
                return false
            }
        }
        val incomingSeq = item.cursorSeq
        val appliedSeq = syncCursorStore.getAppliedMemoryCursor(cleanId)
        // R3-P1: Monotonic per-item cursorSeq guard prevents stale in-flight sync pages from overwriting newer live undo!
        if (appliedSeq > 0L && (incomingSeq <= 0L || incomingSeq < appliedSeq)) {
            return false
        }
        val revokedIds = syncCursorStore.getLocallyRevokedMemories()
        val hasPendingRevoke = syncCursorStore.getPendingRevokedMemories().any { tok ->
            tok == cleanId || tok.startsWith("$cleanId@")
        }
        if (item.status == "revoked" || cleanId in revokedIds || hasPendingRevoke) {
            if (item.status == "revoked") {
                syncCursorStore.markMemoryTombstonedWithoutOutbox(cleanId)
                if (incomingSeq > appliedSeq) {
                    syncCursorStore.setAppliedMemoryCursor(cleanId, incomingSeq)
                }
            }
            memoryFactDao.deleteById(cleanId)
            syncCursorStore.removeMemoryContributors(cleanId)
            return false
        }
        val deletedSessions = syncCursorStore.getLocallyDeletedSessions()
        val candidateSessions = (
            item.contributingSessionIds +
                listOf(item.sessionId, item.triggerSessionId)
            )
            .map { it.trim() }
            .filter { it.isNotEmpty() }
            .distinct()
        // R3-P1: Never rebind an uncleaned merged payload that still includes ANY locally deleted session!
        if (candidateSessions.any { it in deletedSessions }) {
            memoryFactDao.deleteById(cleanId)
            syncCursorStore.removeMemoryContributors(cleanId)
            return false
        }
        val primarySid = candidateSessions.firstOrNull() ?: "second_brain"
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
        if (incomingSeq > appliedSeq) {
            syncCursorStore.setAppliedMemoryCursor(cleanId, incomingSeq)
        }
        syncCursorStore.recordFactOriginVault(cleanId, cleanItemVid.ifEmpty { syncCursorStore.getVaultId() })
        syncCursorStore.recordMemoryContributors(cleanId, candidateSessions.ifEmpty { listOf(primarySid) })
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
        originVaultId: String = "",
        cursorSeq: Long = 0L,
        category: String = "knowledge_insight",
        trustLevel: String = "knowledge_card",
        currentEndpoint: String = "",
        isTargetStillCurrent: () -> Boolean = { true },
    ): Boolean = ledgerMutex.withLock {
        if (!isTargetStillCurrent()) {
            return@withLock false
        }
        val targetSid = sessionId.trim()
        val cleanId = factId.trim()
        if (targetSid.isEmpty() || cleanId.isEmpty() || sessionDao.getById(targetSid) == null) {
            return@withLock false
        }
        val cleanOriginVid = originVaultId.trim()
        val activeVid = syncCursorStore.getVaultId()
        if (cleanOriginVid.isNotBlank()) {
            if (activeVid.isBlank() && syncCursorStore.getCursor() == 0L) {
                syncCursorStore.adoptUnboundPendingOperations(cleanOriginVid, currentEndpoint)
            } else if (activeVid != cleanOriginVid) {
                return@withLock false
            }
        }
        val isGatewaySynced = cleanId.startsWith("mem_")
        if (isGatewaySynced) {
            // R7-P1-5 / R8-P2-1: Block resurrected revoked memories while preserving newer active Room records!
            val appliedSeq = syncCursorStore.getAppliedMemoryCursor(cleanId)
            val revokedIds = syncCursorStore.getLocallyRevokedMemories()
            val hasPendingRevoke = syncCursorStore.getPendingRevokedMemories().any { tok ->
                tok == cleanId || tok.startsWith("$cleanId@")
            }
            val deletedSessions = syncCursorStore.getLocallyDeletedSessions()
            if (targetSid in deletedSessions || cleanId in revokedIds || hasPendingRevoke) {
                memoryFactDao.deleteById(cleanId)
                return@withLock false
            }
            if (appliedSeq > 0L && (cursorSeq <= 0L || cursorSeq < appliedSeq)) {
                return@withLock (memoryFactDao.getById(cleanId) != null)
            }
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
        val resolvedTrust = if (isGatewaySynced) {
            trustLevel.trim().ifBlank {
                if (category == "media_insight") "external_unverified" else "session_memory"
            }
        } else {
            trustLevel.trim().ifBlank { "knowledge_card" }
        }
        val isOwnerApproved = resolvedTrust != "external_unverified"
        memoryFactDao.upsert(
            MemoryFactEntity(
                factId = cleanId,
                sessionId = targetSid,
                scopeId = "knowledge_note",
                summary = formatted,
                trustLevel = resolvedTrust,
                sourceRefsJson = sourceExcerpt,
                ownerApproved = isOwnerApproved,
                createdAtMs = nowMs,
            ),
        )
        if (isGatewaySynced) {
            val appliedSeq = syncCursorStore.getAppliedMemoryCursor(cleanId)
            if (cursorSeq > appliedSeq) {
                syncCursorStore.setAppliedMemoryCursor(cleanId, cursorSeq)
            }
            syncCursorStore.recordFactOriginVault(cleanId, cleanOriginVid.ifEmpty { syncCursorStore.getVaultId() })
            syncCursorStore.recordMemoryContributors(cleanId, listOf(targetSid))
        }
        true
    }

    private fun decodeList(raw: String): List<String> =
        runCatching { dailyJson.decodeFromString<List<String>>(raw) }.getOrDefault(emptyList())

    private fun sha256Hex(input: String): String {
        val bytes = MessageDigest.getInstance("SHA-256").digest(input.toByteArray(Charsets.UTF_8))
        return bytes.take(12).joinToString("") { "%02x".format(it) }
    }
}
