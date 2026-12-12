# Dual-Channel Cue State Machine and Staged Validation Rollout

We will separate Telecue's intelligence into a **fast cue channel** (single merged gate-and-stream LLM call targeting P50 ≤ 2.5s / P90 ≤ 4s into a single active UI slot) and a **slow background/post-session channel** (deep synthesis, search, and Seller review), validated in strict stages: **Slice 0** (desktop replay eval) → **Slice 1** (Android MVP with manual tap-to-cue primary; auto-gating and voiceprint in shadow mode) → **V1.5** (live auto-gating, voiceprint routing, one search tool, cross-session Daily Review).

Running a multi-step agent on every utterance exceeds the 2–4 second live conversation window, while a pure fast prompt cannot handle web research or structured end-of-day synthesis. At the same time, building automated triggering, speaker attribution, and multi-tool agents before proving that an Owner actually reads and uses a 1–2 line cue during a real sales conversation risks polishing an unvalidated core loop.

## Considered Options

- **Single multi-step ReAct agent for live cues**: Too slow (5–20s) for live objections and blind spots.
- **Full automation (auto-gating + voiceprint routing + live web-search agent) in Slice 1**: Rejected because noisy auto-triggers, short-utterance voiceprint errors (e.g., 0.5–1.5s commitments like "周五发你"), and stale late-arriving search cards would confound whether live cues themselves are useful.
- **Immediate raw-audio deletion ("zero persistence") alongside high-trust commitment attribution**: Deferred for V1.5; if post-session acoustic re-verification is enabled, audio will live in an encrypted ring buffer deleted immediately after review (≤24h). Until then, all extracted commitments are presented as unconfirmed candidates with source quotes.

## Consequences

- Every `Cue` carries `trigger_utterance_id`, `topic_key`, `priority`, `context_version`, and `expires_at`; the Android client is the sole rendering arbiter and drops/demotes stale or superseded results rather than mutating a card the Owner is reading.
- Swiping away a cue never mutates the long-term `Seller Profile` directly; dismissals are logged and confirmed during review before updating profile rules.
- End-to-end per-stage latency telemetry and 👍/👎 usefulness capture are mandatory Slice 1 features, not post-launch polish.
