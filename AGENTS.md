## Running & verification

- `gateway/` Python probes and tests run inside `uv`: `cd gateway && uv run --extra dev pytest -q --tb=short` (use `uv run python`, not bare `python3`).
- Quick local gate (gateway tests + privacy hygiene): `./scripts/verify_all.sh --quick` (or `local_ci.py ticiqi --tier quick`).
- Full local gate (adds Slice 0 replay + Android unit tests/APK): `./scripts/verify_all.sh` (pass `--rerun-tasks` when forcing uncached Gradle verification).
- Pre-commit privacy guardrail: `git config core.hooksPath .githooks`.

## Agent skills

### Issue tracker

GitHub Issues in `yucben/telecue` via the `gh` CLI (PRs as a request surface: off). See `docs/agents/issue-tracker.md`.

### Triage labels

Default five canonical labels (`needs-triage`, `needs-info`, `ready-for-agent`, `ready-for-human`, `wontfix`). See `docs/agents/triage-labels.md`.

### Domain docs

Single-context layout (`GLOSSARY.md` and `docs/adr/` at the repo root). See `docs/agents/domain.md`.

## Local evaluation corpus

- Real-world Owner recording fixtures live locally at `素材/` (`*.m4a`, including `出海外贸.m4a` and dated November recordings) for Slice 0 replay evaluation.
- **Privacy & git hygiene**: `素材/` and all audio/transcript evaluation outputs (`eval_runs/`, `local_eval/`) are strictly gitignored and read-only. Never commit raw audio or verbatim private transcripts to this public repository, GitHub Issues, or PRs.
- **Decoding note**: System `ffmpeg` is not preinstalled; Slice 0 replay tooling should decode `.m4a` to 16 kHz mono 16-bit PCM using user-space Python wheels (e.g., `av` / PyAV or `imageio-ffmpeg`) without requiring `sudo`.
