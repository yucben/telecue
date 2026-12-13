#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export JAVA_HOME="${JAVA_HOME:-$HOME/.local/opt/jdk-17}"
export ANDROID_HOME="${ANDROID_HOME:-$HOME/.local/opt/android-sdk}"
export ANDROID_SDK_ROOT="$ANDROID_HOME"
export PATH="$JAVA_HOME/bin:$ANDROID_HOME/platform-tools:$PATH"

echo "=== [1/4] Gateway pytest seam verification ==="
(cd "$ROOT_DIR/gateway" && uv run pytest -v)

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
(cd "$ROOT_DIR/android" && ./gradlew testDebugUnitTest assembleDebug --rerun-tasks)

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
python3 - "$ROOT_DIR" <<'PY'
import pathlib, re, subprocess, sys

root = pathlib.Path(sys.argv[1])
raw_tracked = subprocess.check_output(["git", "-C", str(root), "ls-files", "-z"])
tracked = [p.decode("utf-8", errors="surrogateescape") for p in raw_tracked.split(b"\x00") if p]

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
for path in tracked:
    for pat in forbidden_patterns:
        if re.search(pat, path, re.IGNORECASE):
            raise SystemExit(f"PRIVACY VIOLATION: tracked forbidden file {path}")

# Verify Android sources never log via android.util.Log or println/System.out.
android_src = root / "android" / "app" / "src" / "main" / "java"
for kt in android_src.rglob("*.kt"):
    content = kt.read_text(encoding="utf-8")
    if re.search(r"android\.util\.Log|\bprintln\s*\(|System\.out\.", content):
        raise SystemExit(f"PRIVACY AUDIT: unexpected raw logging API in {kt}")

print(f"Privacy & git hygiene audit passed ({len(tracked)} tracked files checked).")
PY

echo "=== ALL TELECUE VERIFICATION GATES GREEN ==="
