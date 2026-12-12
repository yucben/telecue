# Telecue

Telecue is a native Android Seller co-pilot paired with a thin Python FastAPI Gateway. During an active listening Session on the Owner's primary Android phone, Telecue streams built-in microphone speech through on-device VAD to the gateway, surfaces glanceable 1-to-2 line Cues in a single dark AMOLED slot under commercial fact guardrails, and generates offline-accessible post-session Seller reviews with unconfirmed Owner commitment candidates and Markdown export.

## Repository layout

- `gateway/` — FastAPI Gateway, WebSocket fast-cue coordinator, DashScope Paraformer & OpenAI-compatible adapters, slow-channel Seller review & Markdown export API, and Slice 0 `.m4a` replay eval CLI.
- `android/` — Native Kotlin + Jetpack Compose + Room Android client (`TelecueApplication`, `MainActivity`, `CueArbiter`, A2DP-safe built-in mic `AudioStreamSource`, `microphone` foreground service, bounded VAD pre/post buffering, `isClientSilenced()` / `TelephonyCallback` interruption state machine, non-destructive bounded weak-network WebSocket reconnect, shadow-mode auto-gating + 30s on-device Owner voiceprint enrollment, and post-session Seller review UI with targeted undo & Markdown export).
- `scripts/bootstrap_android_toolchain.sh` — Idempotent user-space installer (no `sudo`) for Temurin JDK 17, Android SDK 35, and Gradle 8.11.1.
- `scripts/verify_all.sh` — Single-command end-to-end verification across Gateway tests, Slice 0 `.m4a` replay, Android unit tests, debug APK inspection, and unquoted UTF-8 privacy/git hygiene audit.
- `GLOSSARY.md` & `docs/adr/` — Canonical domain vocabulary and Architecture Decision Records (`0001`–`0003`).

## Morning quick-start

### 1. First-time toolchain prerequisites

```bash
./scripts/bootstrap_android_toolchain.sh
(cd gateway && uv sync --extra dev)
```

### 2. Run all automated checks

```bash
./scripts/verify_all.sh
```

### 3. Configure live ASR & LLM credentials for the Gateway

Copy `gateway/.env.example` to `gateway/.env` (gitignored) and populate your real keys:

```bash
cp gateway/.env.example gateway/.env
```

- Fast Cue channel (`TELECUE_FAST_LLM_BASE_URL`): use a low-latency co-located OpenAI-compatible endpoint (such as DeepSeek or Qwen). Configuration validation rejects Magpie or NAT-tunneled hostnames on the fast channel.
- Slow / post-session review channel (`TELECUE_SLOW_LLM_BASE_URL`): Magpie NAT-tunneled reverse proxies and heavier reasoning models are supported here behind health-check circuit breaking.
- Network security: bind localhost by default (`127.0.0.1`). For local USB phone testing, forward port 8000 over USB (`adb reverse tcp:8000 tcp:8000`) so Android talks only to loopback (`ws://127.0.0.1:8000` / `http://127.0.0.1:8000`). Android's `network_security_config.xml` blocks cleartext traffic to all non-loopback hosts; for remote/LAN deployment, place the gateway behind a TLS reverse proxy (`wss://` / `https://`) and set a strong `TELECUE_GATEWAY_AUTH_TOKEN` sent via `Authorization: Bearer`.

Start the gateway locally:

```bash
cd gateway
uv run uvicorn telecue_gateway.server:app --host 127.0.0.1 --port 8000 --no-access-log
```

### 4. Run Slice 0 replay against local recordings (`素材/`)

Local `.m4a` recordings in `素材/` are strictly gitignored and decoded in user-space via PyAV without system `ffmpeg`:

```bash
cd gateway
# Offline mock smoke test
uv run python -m telecue_gateway.eval_cli \
  --audio "../素材/出海外贸.m4a" \
  --start 30 --duration 30 --mode mock --out-dir ../eval_runs

# Live DashScope ASR + fast LLM replay (requires gateway/.env keys)
uv run python -m telecue_gateway.eval_cli \
  --audio "../素材/出海外贸.m4a" \
  --start 30 --duration 30 --mode live --out-dir ../eval_runs
```

Evaluation outputs are written to gitignored `eval_runs/` (`<run_id>.jsonl` and `<run_id>_summary.json`).

### 5. Install the debug APK on your Android phone

The debug APK is generated at:

```text
android/app/build/outputs/apk/debug/app-debug.apk
```

Connect your Android phone over USB debugging (`adb`) or copy the APK directly:

```bash
"$HOME/.local/opt/android-sdk/platform-tools/adb" install -r \
  android/app/build/outputs/apk/debug/app-debug.apk
```

Then open **Profile** in the app to configure your Gateway WebSocket/HTTP URL, optional Auth Token, commercial guardrails, and optional 30-second local Owner voiceprint enrollment.

## Remaining physical-device & live-API checks

Automated tests verify both testing seams with deterministic fakes plus real local `.m4a` PCM decoding and real debug APK packaging. Validate these two items once you attach your keys and physical phone:

1. **Live cloud latency & usefulness**: run Slice 0 in `--mode live` against 2–3 real clips from `素材/` and confirm `llm_first_token_p50_ms` and human Cue usefulness (👍/👎).
2. **Physical Android audio preemption**: start a Session while wearing Bluetooth A2DP earphones, answer a real phone call or WeChat voice call, confirm the Session transitions to `SystemInterrupted` pause, and confirm manual resume works cleanly after hanging up.
