# Native Android (Kotlin + Jetpack Compose) and Phased Audio Capture

We will build the Telecue client natively in Kotlin and Jetpack Compose, defaulting to the primary phone's built-in microphone behind a thin `AudioStreamSource` interface, rather than using a cross-platform framework or shipping multi-mode Bluetooth/media capture in V1.

This product's core risk lives in Android's low-level audio and background-service lifecycle (foreground `microphone` service rules on Android 14+, call/VoIP silencing detection via `AudioRecordingConfiguration.isClientSilenced()`, `AudioManager.getMode()`, and `TelephonyCallback`, on-device Silero VAD with pre/post buffers, and future BLE audio bean streaming). Native Kotlin avoids platform-channel latency and bridging bugs while giving Compose direct control over glanceable AMOLED cue rendering.

## Considered Options

- **Flutter / React Native**: Faster path to a future iOS client, but real-time PCM capture, foreground microphone keep-alive, `isClientSilenced()` interruption handling, and on-device ONNX inference still require heavy native Kotlin bridges.
- **Shipping Bluetooth HFP mic mode and `AudioPlaybackCapture` in V1**: Rejected because Bluetooth A2DP headsets already fall back to the phone's built-in mic by default (preserving stereo output and far-field interlocutor pickup), whereas forcing HFP drops quality to narrowband 8–16kHz and `AudioPlaybackCapture` triggers per-session screen-capture prompts while many domestic media apps block capture. Both are deferred to V2.

## Consequences

- iOS support is deferred until Android validates core live-cue value; both clients will share the same gateway protocol.
- Pause state must explicitly distinguish **Owner manual pause** from **system interruption** (incoming call / WeChat VoIP); V1 pauses safely on interruption and requires manual resume rather than guessing background restart eligibility.
- `AudioStreamSource` stays a thin boundary from day one so future Bluetooth mics or open BLE pendants can plug in without rewriting the pipeline.
