package com.telecue.app.cue

import com.telecue.app.domain.CueCategory
import com.telecue.app.domain.CueFeedback
import com.telecue.app.domain.CueSource

data class LiveCue(
    val cueId: String,
    val traceId: String,
    val triggerUtteranceId: String,
    val topicKey: String,
    val category: CueCategory,
    val priority: Int,
    val contextVersion: Int,
    val expiresAtMs: Long,
    val line1: String,
    val line2: String = "",
    val source: CueSource = CueSource.MANUAL,
    val profileRevision: Int = 1,
    val bookmarked: Boolean = false,
    val feedback: CueFeedback = CueFeedback.NONE,
    val renderedAtMs: Long = 0L,
)

sealed interface CueSlotState {
    data object Idle : CueSlotState
    data class Loading(
        val traceId: String,
        val contextVersion: Int,
        val startedAtMs: Long,
        val deadlineAtMs: Long,
        val streamingPreview: String = "",
    ) : CueSlotState

    data class Showing(val cue: LiveCue) : CueSlotState
}

enum class ArbiterDecision {
    ACCEPTED,
    DROPPED_EXPIRED,
    DROPPED_SUPERSEDED,
    DROPPED_COOLDOWN,
    DEFERRED_DWELL,
    IGNORED_SHADOW,
}

data class DismissedCueEvent(
    val cue: LiveCue,
    val reason: String,
    val dismissedAtMs: Long,
)

data class CueArbiterConfig(
    val minDwellMs: Long = 5_000L,
    val topicCooldownMs: Long = 90_000L,
    val shimmerTimeoutMs: Long = 4_000L,
) {
    init {
        require(minDwellMs in 4_000L..7_000L) { "minDwellMs must stay in 4000..7000ms" }
        require(topicCooldownMs in 60_000L..120_000L) { "topicCooldownMs must stay in 60000..120000ms" }
        require(shimmerTimeoutMs > 0L) { "shimmerTimeoutMs must be positive" }
    }
}

/**
 * Pure Kotlin single-slot rendering arbiter on Android (ADR-0002).
 * Sole authority on whether a Cue enters, stays in, or exits the live AMOLED card slot.
 */
class CueArbiter(
    private val config: CueArbiterConfig = CueArbiterConfig(),
) {
    var slotState: CueSlotState = CueSlotState.Idle
        private set

    var currentContextVersion: Int = 0
        private set

    private val topicLastShownAtMs = object : LinkedHashMap<String, Long>(64, 0.75f, true) {
        override fun removeEldestEntry(eldest: MutableMap.MutableEntry<String, Long>?): Boolean =
            size > MAX_TRACKED_TOPICS
    }
    private val dismissedLog = ArrayDeque<DismissedCueEvent>()

    fun dismissalHistory(): List<DismissedCueEvent> = dismissedLog.toList()

    /**
     * Explicitly resets arbitration state at Session boundaries so prior context versions,
     * topic cooldowns, or active cards never leak into a new Session.
     */
    fun resetForNewSession() {
        slotState = CueSlotState.Idle
        currentContextVersion = 0
        topicLastShownAtMs.clear()
        dismissedLog.clear()
    }

    fun advanceContextVersion(newVersion: Int) {
        if (newVersion <= currentContextVersion) return
        currentContextVersion = newVersion
        when (val current = slotState) {
            is CueSlotState.Loading -> {
                if (current.contextVersion < currentContextVersion) {
                    slotState = CueSlotState.Idle
                }
            }
            is CueSlotState.Showing -> {
                // Superseded cues are NEVER protected by minimum dwell.
                if (current.cue.contextVersion < currentContextVersion) {
                    slotState = CueSlotState.Idle
                }
            }
            CueSlotState.Idle -> Unit
        }
    }

    fun startLoading(traceId: String, contextVersion: Int, nowMs: Long) {
        if (contextVersion < currentContextVersion) return
        if (contextVersion > currentContextVersion) {
            currentContextVersion = contextVersion
        }
        slotState = CueSlotState.Loading(
            traceId = traceId,
            contextVersion = contextVersion,
            startedAtMs = nowMs,
            deadlineAtMs = nowMs + config.shimmerTimeoutMs,
        )
    }

    fun appendStreamingDelta(traceId: String, contextVersion: Int, delta: String) {
        if (contextVersion < currentContextVersion || delta.isEmpty()) return
        val current = slotState
        if (current is CueSlotState.Loading && current.traceId == traceId) {
            slotState = current.copy(streamingPreview = (current.streamingPreview + delta).take(160))
        }
    }

    fun onCueCancelled(traceId: String) {
        val current = slotState
        if (current is CueSlotState.Loading && current.traceId == traceId) {
            slotState = CueSlotState.Idle
        }
    }

    /**
     * Clears any active or loading non-manual cue immediately when ambient auto-mode is muted (B10).
     */
    fun clearNonManualIfActive(manualTraceIds: Set<String>) {
        when (val current = slotState) {
            is CueSlotState.Loading -> {
                if (current.traceId !in manualTraceIds) {
                    slotState = CueSlotState.Idle
                }
            }
            is CueSlotState.Showing -> {
                if (current.cue.source != CueSource.MANUAL) {
                    slotState = CueSlotState.Idle
                }
            }
            CueSlotState.Idle -> Unit
        }
    }

    fun offer(incoming: LiveCue, nowMs: Long): ArbiterDecision {
        if (incoming.source == CueSource.AUTO_SHADOW) {
            return ArbiterDecision.IGNORED_SHADOW
        }
        if (nowMs >= incoming.expiresAtMs) {
            return ArbiterDecision.DROPPED_EXPIRED
        }
        if (incoming.contextVersion < currentContextVersion) {
            return ArbiterDecision.DROPPED_SUPERSEDED
        }
        if (incoming.contextVersion > currentContextVersion) {
            currentContextVersion = incoming.contextVersion
        }

        if (incoming.source != CueSource.MANUAL) {
            val lastShown = topicLastShownAtMs[incoming.topicKey]
            if (lastShown != null && (nowMs - lastShown) < config.topicCooldownMs) {
                return ArbiterDecision.DROPPED_COOLDOWN
            }
        }

        val current = slotState
        if (current is CueSlotState.Showing) {
            val active = current.cue
            val activeExpired = nowMs >= active.expiresAtMs
            val activeSuperseded = active.contextVersion < currentContextVersion
            if (!activeExpired && !activeSuperseded) {
                val dwellElapsed = (nowMs - active.renderedAtMs) >= config.minDwellMs
                if (!dwellElapsed && incoming.priority <= active.priority) {
                    return ArbiterDecision.DEFERRED_DWELL
                }
            }
        }

        val rendered = incoming.copy(renderedAtMs = nowMs)
        slotState = CueSlotState.Showing(rendered)
        val iter = topicLastShownAtMs.entries.iterator()
        while (iter.hasNext()) {
            if ((nowMs - iter.next().value) >= config.topicCooldownMs) {
                iter.remove()
            }
        }
        topicLastShownAtMs[rendered.topicKey] = nowMs
        return ArbiterDecision.ACCEPTED
    }

    fun tick(nowMs: Long) {
        when (val current = slotState) {
            is CueSlotState.Loading -> {
                if (nowMs >= current.deadlineAtMs) {
                    slotState = CueSlotState.Idle
                }
            }
            is CueSlotState.Showing -> {
                if (nowMs >= current.cue.expiresAtMs || current.cue.contextVersion < currentContextVersion) {
                    slotState = CueSlotState.Idle
                }
            }
            CueSlotState.Idle -> Unit
        }
    }

    /**
     * Swipe-left dismissal clears the active slot and records an event for post-session review.
     * By design, it NEVER mutates SellerProfile directly (ADR-0002).
     */
    fun dismissActive(reason: String, nowMs: Long): DismissedCueEvent? {
        val current = slotState as? CueSlotState.Showing ?: return null
        slotState = CueSlotState.Idle
        val event = DismissedCueEvent(
            cue = current.cue,
            reason = reason.ifBlank { "swiped_left" },
            dismissedAtMs = nowMs,
        )
        dismissedLog.addLast(event)
        while (dismissedLog.size > MAX_DISMISSED_HISTORY) {
            dismissedLog.removeFirst()
        }
        return event
    }

    fun toggleBookmark(): LiveCue? {
        val current = slotState as? CueSlotState.Showing ?: return null
        val updated = current.cue.copy(bookmarked = !current.cue.bookmarked)
        slotState = CueSlotState.Showing(updated)
        return updated
    }

    fun setFeedback(feedback: CueFeedback): LiveCue? {
        val current = slotState as? CueSlotState.Showing ?: return null
        val updated = current.cue.copy(feedback = feedback)
        slotState = CueSlotState.Showing(updated)
        return updated
    }

    companion object {
        const val MAX_TRACKED_TOPICS = 256
        const val MAX_DISMISSED_HISTORY = 128
    }
}
