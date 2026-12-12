# Thin FastAPI Gateway and Provider Routing Boundaries

We will place a thin, self-hostable Python FastAPI Gateway between the Android client and all ASR/LLM providers behind minimal provider interfaces, starting in Slice 1 with **one domestic streaming ASR** and **one fast non-reasoning LLM** co-located in the same cloud region as the gateway.

Keeping orchestration, prompts, and credentials on a thin gateway lets us iterate on cue quality without rebuilding APKs and preserves a clean switch to a self-hosted PC Agent later using the same WebSocket/SSE contract. At the same time, Slice 1 avoids building a full multi-vendor failover matrix upfront, and strictly keeps tunneled reverse proxies (such as Magpie over NAT traversal) out of the latency-critical fast cue path.

## Considered Options

- **Direct Android-to-LLM/ASR API calls (no gateway)**: Avoids running a small server, but hardcodes prompt/agent orchestration in Kotlin, exposes API keys on-device, and breaks seamless switching to a local PC Agent later.
- **Multi-provider automatic failover and Magpie tunnel on the fast path in Slice 1**: Rejected because detecting a dead NAT tunnel requires waiting on timeouts that blow the 2–4s live cue budget, and switching ASR mid-session loses stream context.

## Consequences

- The gateway exposes a thin OpenAI-compatible LLM adapter (and native Gemini adapter when added) so domestic providers, overseas providers, and Magpie reverse-proxy endpoints share one configuration model.
- Fast-channel cues use only low-latency, co-located endpoints with hard deadlines (abandon on timeout rather than queuing stale answers); Magpie tunnels and heavier reasoning models are restricted to slow-channel enrichment, post-session review, or explicit experimental mode with health-check circuit breaking.
- Gateway logs must never persist raw conversation transcripts or audio by default; data retention boundaries across device, gateway, and third-party ASR/LLM vendors must be documented before moving from personal testing to hosted deployment.
