#!/usr/bin/env bash
set -euo pipefail

# Packages a native macOS `RD Agent Hub.app` menu-bar bundle (`LSUIElement = true`)
# from the Release Tauri binary, generating `AppIcon.icns` and ad-hoc signing it.

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
VERSION="$(awk -F '"' '/^version =/{print $2; exit}' "$ROOT_DIR/Cargo.toml")"
VERSION="${VERSION:-0.1.0}"
BUILD_NUMBER="${BUILD_NUMBER:-$(git -C "$ROOT_DIR" rev-list --count HEAD 2>/dev/null || echo 1)}"
APP_BUNDLE="${1:-$ROOT_DIR/target/release/bundle/macos/RD Agent Hub.app}"
BIN_PATH="$ROOT_DIR/target/release/rd-agent-hub-app"
ICON_PNG="$ROOT_DIR/app/src-tauri/icons/icon.png"

if [[ "${SKIP_BUILD:-0}" != "1" ]]; then
  echo "Building rd-agent-hub-app (release, custom-protocol)..."
  (cd "$ROOT_DIR/app/ui" && npm run build)
  # Panic messages carry source paths: without this the program would hold the builder's home folder, user name included.
  REMAP="--remap-path-prefix=${CARGO_HOME:-$HOME/.cargo}=/cargo --remap-path-prefix=$ROOT_DIR=/src --remap-path-prefix=$HOME=/home"
  (cd "$ROOT_DIR" && RUSTFLAGS="${RUSTFLAGS:-} $REMAP" CFLAGS="${CFLAGS:-} -ffile-prefix-map=$HOME=/home" \
    cargo build -p rd-agent-hub-app --release --features custom-protocol)
fi

rm -rf "$APP_BUNDLE"
mkdir -p "$APP_BUNDLE/Contents/MacOS" "$APP_BUNDLE/Contents/Resources"

cp "$BIN_PATH" "$APP_BUNDLE/Contents/MacOS/rd-agent-hub-app"
chmod +x "$APP_BUNDLE/Contents/MacOS/rd-agent-hub-app"

# Generate AppIcon.icns from icon.png via macOS sips + iconutil
if [[ -f "$ICON_PNG" ]] && command -v sips >/dev/null 2>&1 && command -v iconutil >/dev/null 2>&1; then
  TMP_ICONSET="$(mktemp -d)/AppIcon.iconset"
  mkdir -p "$TMP_ICONSET"
  for sz in 16 32 128 256 512; do
    sips -z "$sz" "$sz" "$ICON_PNG" --out "$TMP_ICONSET/icon_${sz}x${sz}.png" >/dev/null
    sz2=$((sz * 2))
    sips -z "$sz2" "$sz2" "$ICON_PNG" --out "$TMP_ICONSET/icon_${sz}x${sz}@2x.png" >/dev/null
  done
  iconutil -c icns "$TMP_ICONSET" -o "$APP_BUNDLE/Contents/Resources/AppIcon.icns"
  rm -rf "$(dirname "$TMP_ICONSET")"
fi

cat > "$APP_BUNDLE/Contents/Info.plist" <<PLIST
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>CFBundleDevelopmentRegion</key>
  <string>zh_CN</string>
  <key>CFBundleDisplayName</key>
  <string>RD Agent Hub</string>
  <key>CFBundleExecutable</key>
  <string>rd-agent-hub-app</string>
  <key>CFBundleIconFile</key>
  <string>AppIcon</string>
  <key>CFBundleIdentifier</key>
  <string>com.remotedesktop.agenthub</string>
  <key>CFBundleInfoDictionaryVersion</key>
  <string>6.0</string>
  <key>CFBundleName</key>
  <string>RD Agent Hub</string>
  <key>CFBundlePackageType</key>
  <string>APPL</string>
  <key>CFBundleShortVersionString</key>
  <string>${VERSION}</string>
  <key>CFBundleVersion</key>
  <string>${BUILD_NUMBER}</string>
  <key>NSHumanReadableCopyright</key>
  <string>MIT License · free and open source</string>
  <key>LSMinimumSystemVersion</key>
  <string>13.0</string>
  <key>LSUIElement</key>
  <true/>
  <key>NSHighResolutionCapable</key>
  <true/>
  <key>NSLocalNetworkUsageDescription</key>
  <string>RD Agent Hub advertises and accepts encrypted local-network connections from your paired HarmonyOS devices.</string>
</dict>
</plist>
PLIST

# A self-signed certificate of this name in the keychain gives local builds one lasting identity, so macOS keeps the
# permissions the user gave the app when it is replaced by the next build. Without it the build is signed ad hoc.
LOCAL_IDENTITY="RD Agent Hub Local Signing"
if [[ -z "${CODESIGN_IDENTITY:-}" ]] && security find-certificate -c "$LOCAL_IDENTITY" >/dev/null 2>&1; then
  CODESIGN_IDENTITY="$LOCAL_IDENTITY"
fi
CODESIGN_IDENTITY="${CODESIGN_IDENTITY:--}"
if command -v codesign >/dev/null 2>&1; then
  if [[ "$CODESIGN_IDENTITY" == "-" ]]; then
    codesign --force --deep --sign - "$APP_BUNDLE" >/dev/null 2>&1 || true
  elif [[ "$CODESIGN_IDENTITY" == "$LOCAL_IDENTITY" ]]; then
    codesign --force --deep --timestamp=none --sign "$CODESIGN_IDENTITY" "$APP_BUNDLE"
  else
    codesign --force --deep --options runtime --timestamp --sign "$CODESIGN_IDENTITY" "$APP_BUNDLE"
  fi
fi

echo "Packaged macOS app bundle: $APP_BUNDLE"
