#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export JAVA_HOME="${JAVA_HOME:-$HOME/.local/opt/jdk-17}"
export ANDROID_HOME="${ANDROID_HOME:-$HOME/.local/opt/android-sdk}"
export ANDROID_SDK_ROOT="$ANDROID_HOME"
export PATH="$JAVA_HOME/bin:$ANDROID_HOME/platform-tools:$PATH"

MODE="full"
GRADLE_RERUN=""
for arg in "$@"; do
  case "$arg" in
    --quick) MODE="quick" ;;
    --privacy-only) MODE="privacy-only" ;;
    --rerun-tasks) GRADLE_RERUN="--rerun-tasks" ;;
    -h|--help)
      echo "Usage: $0 [--quick | --privacy-only] [--rerun-tasks]"
      exit 0
      ;;
    *)
      echo "Unknown argument: $arg" >&2
      exit 2
      ;;
  esac
done

run_privacy_audit() {
  echo "=== Privacy & git hygiene audit ==="
  python3 - "$ROOT_DIR" <<'PY'
import pathlib, re, subprocess, sys

root = pathlib.Path(sys.argv[1])
raw_tracked = subprocess.check_output(["git", "-C", str(root), "ls-files", "-z"])
raw_staged = subprocess.check_output(
    ["git", "-C", str(root), "diff", "--cached", "--name-only", "--diff-filter=ACM", "-z"]
)
paths = sorted({
    p.decode("utf-8", errors="surrogateescape")
    for raw in (raw_tracked, raw_staged)
    for p in raw.split(b"\x00")
    if p
})

forbidden_patterns = (
    r"^素材/",
    r"^eval_runs/",
    r"^local_eval/",
    r"(^|/)\.data/",
    r"(^|/)vault/",
    r"\.(db|sqlite|sqlite3)(-wal|-shm)?$",
    r"\.(m4a|wav|mp3|pcm|aac|ogg|flac)$",
    r":Zone\.Identifier$",
    r"(^|/)\.env$",
    r"(^|/)\.env\.(?!example$)",
)
for path in paths:
    for pat in forbidden_patterns:
        if re.search(pat, path, re.IGNORECASE):
            raise SystemExit(f"PRIVACY VIOLATION: tracked or staged forbidden file {path}")

# Verify Android sources never log via android.util.Log or println/System.out.
android_src = root / "android" / "app" / "src" / "main" / "java"
for kt in android_src.rglob("*.kt"):
    content = kt.read_text(encoding="utf-8")
    if re.search(r"android\.util\.Log|\bprintln\s*\(|System\.out\.", content):
        raise SystemExit(f"PRIVACY AUDIT: unexpected raw logging API in {kt}")

print(f"Privacy & git hygiene audit passed ({len(paths)} tracked/staged files checked).")
PY
}

if [[ "$MODE" == "privacy-only" ]]; then
  run_privacy_audit
  exit 0
fi

echo "=== [1/4] Gateway pytest seam verification ==="
(cd "$ROOT_DIR/gateway" && uv run --extra dev pytest -q --tb=short)

if [[ "$MODE" == "quick" ]]; then
  run_privacy_audit
  echo "=== TELECUE QUICK VERIFICATION GATES GREEN ==="
  exit 0
fi

echo "=== [2/4] Slice 0 real .m4a replay CLI verification ==="
SAMPLE_M4A="$ROOT_DIR/素材/出海外贸.m4a"
if [[ -f "$SAMPLE_M4A" ]]; then
  (cd "$ROOT_DIR/gateway" && uv run python -m telecue_gateway.eval_cli \
    --audio "$SAMPLE_M4A" \
    --start 15 \
    --duration 6 \
    --trigger-every-sec 3 \
    --mode mock \
    --feedback unrated \
    --out-dir "$ROOT_DIR/eval_runs")
else
  echo "Local private fixture not present; skipping local .m4a replay step."
fi

echo "=== [3/4] Android Gradle unit tests & debug APK build ==="
(cd "$ROOT_DIR/android" && ./gradlew testDebugUnitTest assembleDebug $GRADLE_RERUN)

APK_PATH="$ROOT_DIR/android/app/build/outputs/apk/debug/app-debug.apk"
python3 - "$APK_PATH" <<'PY'
import sys, zipfile
apk = sys.argv[1]
with zipfile.ZipFile(apk) as zf:
    names = zf.namelist()
    assert "AndroidManifest.xml" in names, "Missing AndroidManifest.xml in APK"
    assert any(n.endswith(".dex") for n in names), "Missing DEX bytecode in APK"
    print(f"Verified APK: {apk} ({len(names)} entries)")
PY

echo "=== [4/4] Privacy & git hygiene audit ==="
run_privacy_audit

echo "=== ALL TELECUE VERIFICATION GATES GREEN ==="
