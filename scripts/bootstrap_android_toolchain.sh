#!/usr/bin/env bash
set -euo pipefail

OPT_DIR="${TELECUE_OPT_DIR:-$HOME/.local/opt}"
JDK_DIR="$OPT_DIR/jdk-17"
SDK_DIR="${ANDROID_HOME:-$OPT_DIR/android-sdk}"
GRADLE_VERSION="${TELECUE_GRADLE_VERSION:-8.11.1}"
GRADLE_DIR="$OPT_DIR/gradle-$GRADLE_VERSION"

mkdir -p "$OPT_DIR"

if [[ ! -x "$JDK_DIR/bin/java" ]]; then
  echo "[bootstrap] Installing Temurin JDK 17 into $JDK_DIR ..."
  TMP_JDK=$(mktemp -d)
  curl -fsSL -L "https://api.adoptium.net/v3/binary/latest/17/ga/linux/x64/jdk/hotspot/normal/eclipse" -o "$TMP_JDK/jdk17.tar.gz"
  tar -xzf "$TMP_JDK/jdk17.tar.gz" -C "$TMP_JDK"
  EXTRACTED=$(find "$TMP_JDK" -maxdepth 1 -mindepth 1 -type d | head -n 1)
  rm -rf "$JDK_DIR"
  mv "$EXTRACTED" "$JDK_DIR"
  rm -rf "$TMP_JDK"
fi

export JAVA_HOME="$JDK_DIR"
export PATH="$JAVA_HOME/bin:$PATH"
echo "[bootstrap] Java: $(java -version 2>&1 | head -n 1)"

extract_zip() {
  local zip_file="$1"
  local dest_dir="$2"
  python3 - "$zip_file" "$dest_dir" <<'PY'
import os, stat, sys, zipfile
zip_path, out_dir = sys.argv[1], sys.argv[2]
with zipfile.ZipFile(zip_path) as zf:
    for info in zf.infolist():
        target = zf.extract(info, out_dir)
        mode = (info.external_attr >> 16) & 0o777
        if mode and not info.is_dir():
            os.chmod(target, mode)
PY
}

if [[ ! -x "$SDK_DIR/cmdline-tools/latest/bin/sdkmanager" ]]; then
  echo "[bootstrap] Installing Android cmdline-tools into $SDK_DIR ..."
  TMP_CMD=$(mktemp -d)
  curl -fsSL -L "https://dl.google.com/android/repository/commandlinetools-linux-11076708_latest.zip" -o "$TMP_CMD/cmdline-tools.zip"
  mkdir -p "$SDK_DIR/cmdline-tools"
  extract_zip "$TMP_CMD/cmdline-tools.zip" "$TMP_CMD/unpacked"
  rm -rf "$SDK_DIR/cmdline-tools/latest"
  mv "$TMP_CMD/unpacked/cmdline-tools" "$SDK_DIR/cmdline-tools/latest"
  rm -rf "$TMP_CMD"
fi

export ANDROID_HOME="$SDK_DIR"
export ANDROID_SDK_ROOT="$SDK_DIR"
export PATH="$SDK_DIR/cmdline-tools/latest/bin:$SDK_DIR/platform-tools:$PATH"

if [[ ! -d "$SDK_DIR/platforms/android-35" ]] || [[ ! -d "$SDK_DIR/build-tools/35.0.0" ]]; then
  echo "[bootstrap] Installing Android SDK platform-tools, android-35, build-tools 35.0.0 ..."
  yes | sdkmanager --sdk_root="$SDK_DIR" --licenses >/dev/null || true
  sdkmanager --sdk_root="$SDK_DIR" "platform-tools" "platforms;android-35" "build-tools;35.0.0"
fi

if [[ ! -x "$GRADLE_DIR/bin/gradle" ]]; then
  echo "[bootstrap] Installing Gradle $GRADLE_VERSION into $GRADLE_DIR ..."
  TMP_G=$(mktemp -d)
  curl -fsSL -L "https://services.gradle.org/distributions/gradle-${GRADLE_VERSION}-bin.zip" -o "$TMP_G/gradle.zip"
  extract_zip "$TMP_G/gradle.zip" "$OPT_DIR"
  rm -rf "$TMP_G"
fi

echo "[bootstrap] Ready:"
echo "  JAVA_HOME=$JAVA_HOME"
echo "  ANDROID_HOME=$ANDROID_HOME"
echo "  GRADLE_BIN=$GRADLE_DIR/bin/gradle"
