package com.telecue.app.cue

import com.telecue.app.domain.CueCategory
import com.telecue.app.domain.CueFeedback
import com.telecue.app.domain.CueSource
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test

class CueArbiterTest {

    private fun sampleCue(
        id: String,
        topic: String = "pricing",
        priority: Int = 70,
        contextVersion: Int = 1,
        expiresAtMs: Long = 20_000L,
        source: CueSource = CueSource.MANUAL,
    ) = LiveCue(
        cueId = id,
        traceId = "tr_$id",
        triggerUtteranceId = "utt_$id",
        topicKey = topic,
        category = CueCategory.BLIND_SPOT_RESCUE,
        priority = priority,
        contextVersion = contextVersion,
        expiresAtMs = expiresAtMs,
        line1 = "先确认边界，不口头承诺",
        line2 = "追问对方上线时间",
        source = source,
    )

    @Test
    fun dropsExpiredAndSupersededCuesImmediately() {
        val arbiter = CueArbiter()
        arbiter.advanceContextVersion(2)

        assertEquals(
            ArbiterDecision.DROPPED_EXPIRED,
            arbiter.offer(sampleCue("exp", contextVersion = 2, expiresAtMs = 5_000L), nowMs = 5_000L),
        )
        assertEquals(
            ArbiterDecision.DROPPED_SUPERSEDED,
            arbiter.offer(sampleCue("old", contextVersion = 1, expiresAtMs = 20_000L), nowMs = 5_000L),
        )
        assertEquals(CueSlotState.Idle, arbiter.slotState)
    }

    @Test
    fun enforcesMinDwellForFreshCueButNeverProtectsExpiredOrSupersededCue() {
        val arbiter = CueArbiter(CueArbiterConfig(minDwellMs = 5_000L))

        assertEquals(
            ArbiterDecision.ACCEPTED,
            arbiter.offer(sampleCue("c1", priority = 70, contextVersion = 1, expiresAtMs = 15_000L), nowMs = 1_000L),
        )
        // 2s later: equal priority deferred by 5s min dwell
        assertEquals(
            ArbiterDecision.DEFERRED_DWELL,
            arbiter.offer(sampleCue("c2", priority = 70, contextVersion = 1, expiresAtMs = 25_000L), nowMs = 3_000L),
        )
        assertEquals("c1", (arbiter.slotState as CueSlotState.Showing).cue.cueId)

        // Higher priority preempts immediately even during dwell
        assertEquals(
            ArbiterDecision.ACCEPTED,
            arbiter.offer(sampleCue("c3", priority = 90, contextVersion = 1, expiresAtMs = 6_000L), nowMs = 3_500L),
        )
        assertEquals("c3", (arbiter.slotState as CueSlotState.Showing).cue.cueId)

        // c3 expires at 6_000ms (only 2.5s after render < 5s dwell): expiry MUST override dwell!
        assertEquals(
            ArbiterDecision.ACCEPTED,
            arbiter.offer(sampleCue("c4", priority = 50, contextVersion = 1, expiresAtMs = 25_000L), nowMs = 6_000L),
        )
        assertEquals("c4", (arbiter.slotState as CueSlotState.Showing).cue.cueId)

        // Advancing contextVersion supersedes c4 immediately even 100ms after render
        arbiter.advanceContextVersion(2)
        assertEquals(CueSlotState.Idle, arbiter.slotState)
    }

    @Test
    fun topicCooldownBlocksAutoLiveCuesButAllowsManualRescue() {
        val arbiter = CueArbiter(CueArbiterConfig(minDwellMs = 4_000L, topicCooldownMs = 90_000L))

        assertEquals(
            ArbiterDecision.ACCEPTED,
            arbiter.offer(
                sampleCue("a1", topic = "soc2", contextVersion = 1, expiresAtMs = 20_000L, source = CueSource.AUTO_LIVE),
                nowMs = 1_000L,
            ),
        )
        // 30s later: same topic auto cue blocked by 90s cooldown
        assertEquals(
            ArbiterDecision.DROPPED_COOLDOWN,
            arbiter.offer(
                sampleCue("a2", topic = "soc2", contextVersion = 1, expiresAtMs = 60_000L, source = CueSource.AUTO_LIVE),
                nowMs = 31_000L,
            ),
        )
        // Manual rescue on same topic bypasses cooldown
        assertEquals(
            ArbiterDecision.ACCEPTED,
            arbiter.offer(
                sampleCue("m1", topic = "soc2", contextVersion = 1, expiresAtMs = 60_000L, source = CueSource.MANUAL),
                nowMs = 31_000L,
            ),
        )
        // Shadow cues are NEVER rendered
        assertEquals(
            ArbiterDecision.IGNORED_SHADOW,
            arbiter.offer(
                sampleCue("s1", topic = "other", contextVersion = 1, expiresAtMs = 60_000L, source = CueSource.AUTO_SHADOW),
                nowMs = 35_000L,
            ),
        )
    }

    @Test
    fun loadingShimmerClearsCleanlyOnTimeoutAndDismissLogsEvent() {
        val arbiter = CueArbiter(CueArbiterConfig(shimmerTimeoutMs = 3_500L))

        arbiter.startLoading(traceId = "tr_1", contextVersion = 1, nowMs = 1_000L)
        assertTrue(arbiter.slotState is CueSlotState.Loading)

        arbiter.tick(nowMs = 4_500L)
        assertEquals(CueSlotState.Idle, arbiter.slotState)

        assertEquals(
            ArbiterDecision.ACCEPTED,
            arbiter.offer(sampleCue("c_fb", contextVersion = 1, expiresAtMs = 20_000L), nowMs = 5_000L),
        )
        val bookmarked = arbiter.toggleBookmark()
        assertEquals(true, bookmarked?.bookmarked)
        val rated = arbiter.setFeedback(CueFeedback.UP)
        assertEquals(CueFeedback.UP, rated?.feedback)

        val dismissed = arbiter.dismissActive("already_known", nowMs = 6_000L)
        assertEquals("c_fb", dismissed?.cue?.cueId)
        assertEquals("already_known", dismissed?.reason)
        assertEquals(CueSlotState.Idle, arbiter.slotState)
        assertEquals(1, arbiter.dismissalHistory().size)
        assertNull(arbiter.dismissActive("again", nowMs = 7_000L))
    }
}
