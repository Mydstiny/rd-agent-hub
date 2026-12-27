#!/usr/bin/env bash
set -euo pipefail

# Builds `RD Agent Hub.app` and packages it as a compressed, drag-to-install DMG:
#   RD-Agent-Hub_<version>_<arch>.dmg   (+ SHA256SUMS next to it)
# Contents: the app, an `Applications` symlink, a bilingual 安装指南 / Install Guide, a designed
# Retina background (tools/dmg/make-background.swift) and a Finder icon layout.
#
# Env:
#   SKIP_BUILD=1        reuse target/release/rd-agent-hub-app (see package-macos-app.sh)
#   SKIP_FINDER=1       skip the Finder AppleScript layout (CI / sandboxes without Automation)
#   REUSE_APP=1         package the .app that is there (built and signed already)
#   OUT_DIR=...         output directory (default target/release/bundle/dmg)

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
case "$(uname -m)" in
  arm64) ARCH_TAG="arm64" ;;
  *) ARCH_TAG="x64" ;;
esac

VERSION="$(awk -F '"' '/^version =/{print $2; exit}' "$ROOT_DIR/Cargo.toml")"
VERSION="${VERSION:-0.1.0}"

OUT_DIR="${OUT_DIR:-$ROOT_DIR/target/release/bundle/dmg}"
APP_BUNDLE="${APP_BUNDLE:-$ROOT_DIR/target/release/bundle/macos/RD Agent Hub.app}"
DMG_NAME="RD-Agent-Hub_${VERSION}_${ARCH_TAG}.dmg"
FINAL_DMG="${1:-$OUT_DIR/$DMG_NAME}"
VOL_NAME="RD Agent Hub ${VERSION}"
GUIDE_NAME="安装指南 · Install Guide.txt"

echo "==> [1/5] Building macOS .app bundle"
if [[ "${REUSE_APP:-0}" == "1" ]]; then
  codesign --verify --deep "$APP_BUNDLE"
else
  bash "$ROOT_DIR/tools/package-macos-app.sh" "$APP_BUNDLE"
fi

mkdir -p "$OUT_DIR"
WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/rdhub-dmg.XXXXXX")"
DEVICE=""
cleanup() {
  if [[ -n "$DEVICE" ]]; then
    hdiutil detach "$DEVICE" -quiet 2>/dev/null || hdiutil detach "$DEVICE" -force -quiet 2>/dev/null || true
  fi
  rm -rf "$WORK_DIR"
}
trap cleanup EXIT

STAGE_DIR="$WORK_DIR/stage"
mkdir -p "$STAGE_DIR/.background"
ditto "$APP_BUNDLE" "$STAGE_DIR/RD Agent Hub.app"
ln -s /Applications "$STAGE_DIR/Applications"

cat > "$STAGE_DIR/$GUIDE_NAME" <<GUIDE
RD Agent Hub ${VERSION} — macOS 安装指南
========================================

【Beta】目前只有 Mac 版（Apple 芯片）。远程 AI 还在 Beta 阶段，可能不稳定，
功能和界面也会调整。遇到问题请到 github.com/Mydstiny/rd-agent-hub/issues 反馈。

RD Agent Hub 是免费、开源（MIT）的菜单栏应用，让鸿蒙设备上的 RemoteDesktop
通过局域网或虚拟组网驱动这台 Mac 上已安装的编程 AI（Codex、Claude Code、pi、
DSH、Antigravity）。它不读取、不保存任何 AI 工具的登录凭据，也不经过云端中转。

1. 安装
   把左边的「RD Agent Hub」拖到右边的「Applications（应用程序）」文件夹。
   已安装旧版本时选择「替换」，配对设备和设置都会保留。

2. 第一次打开（未签名应用的放行）
   本应用没有付费的开发者签名，macOS 第一次会拦截：
   - 在「应用程序」里双击 RD Agent Hub，看到“无法验证开发者”时点「完成」；
   - 打开「系统设置 → 隐私与安全性」，滑到底部，点 RD Agent Hub 旁边的「仍要打开」，
     输入密码确认；
   - 或者在「终端」里运行下面这行后再打开：
       xattr -dr com.apple.quarantine "/Applications/RD Agent Hub.app"
   之后每次更新到新版本时可能需要再放行一次。

3. 首次设置（菜单栏面板会自动打开）
   ① 欢迎与放行说明  ② 检测本机编程 AI  ③ 选择允许访问的项目目录
   ④ 网络权限：macOS 询问“允许传入网络连接 / 查找本地网络上的设备”时点「允许」；
      文字输入助手是可选项，需要在「隐私与安全性 → 辅助功能」里勾选 RD Agent Hub
   ⑤ 开机时静默启动：开启后每次登录只在菜单栏运行，不弹窗口
   ⑥ 用鸿蒙端 RemoteDesktop 扫码配对

4. 日常使用
   - 点菜单栏图标打开面板；在 Finder 里再次打开应用也会弹出面板。
   - 关闭开机启动：面板「设置 → 开机时静默启动」，或「系统设置 → 通用 → 登录项」。
   - 卸载：在菜单栏图标右键菜单选「退出」，把应用拖到废纸篓；
     数据在 ~/Library/Application Support/RD Agent Hub（需要时手动删除）。

5. 校验下载文件
   在终端运行：shasum -a 256 ${DMG_NAME}
   结果应与同目录 SHA256SUMS 中的值一致。

----------------------------------------
RD Agent Hub ${VERSION} — macOS Install Guide
----------------------------------------

BETA: Mac only for now (Apple silicon). Remote AI is in beta: it may be unstable, and
features and screens may change. Report problems at github.com/Mydstiny/rd-agent-hub/issues

RD Agent Hub is a free, open-source (MIT) menu-bar app that lets RemoteDesktop on
HarmonyOS drive the coding AIs already installed on this Mac over LAN or a virtual
network. It never reads or stores any AI tool credentials and uses no cloud relay.

1. Install: drag "RD Agent Hub" onto "Applications". Replacing an older copy keeps
   your paired devices and settings.

2. First launch (unsigned app):
   - Double-click the app; when macOS says it cannot verify the developer, click Done.
   - Open System Settings → Privacy & Security, scroll down and click "Open Anyway"
     next to RD Agent Hub, then confirm with your password.
   - Or run in Terminal, then open the app again:
       xattr -dr com.apple.quarantine "/Applications/RD Agent Hub.app"
   You may need to do this again after updating.

3. First-run setup (the menu-bar panel opens by itself):
   welcome → detected coding AIs → project folders → network permission (click
   Allow when macOS asks about incoming connections / local network; the optional
   text helper needs Accessibility) → start silently at login → scan the QR code
   in RemoteDesktop on your HarmonyOS device.

4. Everyday use: click the menu-bar icon. Opening the app again from Finder shows the
   panel. Turn off login start in Settings → "Start silently at login" or in System
   Settings → General → Login Items. To uninstall, quit from the menu-bar icon menu
   and move the app to the Trash; data lives in ~/Library/Application Support/RD Agent Hub.

5. Verify: shasum -a 256 ${DMG_NAME} must match SHA256SUMS.
GUIDE

echo "==> [2/5] Rendering the installer background"
BG_DIR="$WORK_DIR/bg"
mkdir -p "$BG_DIR"
HAS_BG=0
if command -v swift >/dev/null 2>&1 && swift "$ROOT_DIR/tools/dmg/make-background.swift" "$BG_DIR"; then
  if command -v tiffutil >/dev/null 2>&1; then
    tiffutil -cathidpicheck "$BG_DIR/bg.png" "$BG_DIR/bg@2x.png" -out "$STAGE_DIR/.background/bg.tiff" >/dev/null 2>&1 \
      && HAS_BG=1
  fi
  if [[ "$HAS_BG" != "1" ]]; then
    cp "$BG_DIR/bg.png" "$STAGE_DIR/.background/bg.png" && HAS_BG=1
  fi
else
  echo "    swift unavailable: the DMG keeps Finder's default background"
fi
BG_FILE="$(ls "$STAGE_DIR/.background" 2>/dev/null | head -1 || true)"


echo "==> [3/5] Creating a writable image and applying the Finder layout"
RW_DMG="$WORK_DIR/rw.dmg"
APP_MB="$(du -sm "$STAGE_DIR" | awk '{print $1}')"
hdiutil create \
  -srcfolder "$STAGE_DIR" \
  -volname "$VOL_NAME" \
  -fs HFS+ \
  -fsargs "-c c=64,a=16,e=16" \
  -format UDRW \
  -size "$((APP_MB + 40))m" \
  "$RW_DMG" >/dev/null

# Mount under /Volumes (Finder only treats volumes there as disks it can lay out). A leftover
# volume with the same name from an aborted run would shadow ours, so detach it first.
if [[ -d "/Volumes/$VOL_NAME" ]]; then
  hdiutil detach "/Volumes/$VOL_NAME" -force -quiet 2>/dev/null || true
fi
ATTACH_OUT="$(hdiutil attach -readwrite -noverify -noautoopen "$RW_DMG")"
DEVICE="$(awk '/^\/dev\//{print $1; exit}' <<<"$ATTACH_OUT")"
MOUNT_DIR="$(awk -F '\t' '/\/Volumes\//{print $NF; exit}' <<<"$ATTACH_OUT" | sed 's/[[:space:]]*$//')"
MOUNT_DIR="${MOUNT_DIR:-/Volumes/$VOL_NAME}"
DISK_NAME="$(basename "$MOUNT_DIR")"


# Finder layout needs Apple Events access to Finder. It is attempted with a watchdog so a
# sandbox (or a missing Automation grant) can never hang the build: the DMG is still valid,
# only the icon positions and background fall back to Finder defaults.
LAYOUT_OK=0
if [[ "${SKIP_FINDER:-0}" != "1" && -n "$DEVICE" ]] && command -v osascript >/dev/null 2>&1; then
  BG_CLAUSE=""
  if [[ "$HAS_BG" == "1" && -n "$BG_FILE" ]]; then
    # A Finder object specifier (resolved by Finder) rather than an HFS path string, which
    # osascript would try to resolve against the startup disk itself.
    # Absolute POSIX path: an HFS string such as ".background:bg.tiff" is resolved against the
    # startup disk by osascript, and Finder will not address the hidden folder by name.
    BG_CLAUSE="set background picture of viewOptions to (POSIX file \"${MOUNT_DIR}/.background/${BG_FILE}\" as alias)"
  fi
  cat > "$WORK_DIR/layout.applescript" <<APPLESCRIPT
tell application "Finder"
  set theDisk to disk "$DISK_NAME"
  open theDisk
  set theWindow to container window of theDisk
  set current view of theWindow to icon view
  set toolbar visible of theWindow to false
  set statusbar visible of theWindow to false
  set sidebar width of theWindow to 0
  set bounds of theWindow to {200, 120, 860, 562}
  set viewOptions to the icon view options of theWindow
  set arrangement of viewOptions to not arranged
  set icon size of viewOptions to 96
  set text size of viewOptions to 12
  set shows item info of viewOptions to false
  ${BG_CLAUSE}
  set position of item "RD Agent Hub.app" of theDisk to {170, 200}
  set position of item "Applications" of theDisk to {490, 200}
  set position of item "${GUIDE_NAME}" of theDisk to {330, 336}
  close theWindow
  open theDisk
  update theDisk without registering applications
  delay 1
  close container window of theDisk
end tell
APPLESCRIPT
  osascript "$WORK_DIR/layout.applescript" >/dev/null 2>"$WORK_DIR/layout.err" &
  OSA_PID=$!
  for _ in $(seq 1 40); do
    if ! kill -0 "$OSA_PID" 2>/dev/null; then break; fi
    sleep 0.5
  done
  if kill -0 "$OSA_PID" 2>/dev/null; then
    kill "$OSA_PID" 2>/dev/null || true
    echo "    Finder layout timed out (no Automation access?): using Finder defaults"
  elif wait "$OSA_PID"; then
    LAYOUT_OK=1
  else
    echo "    Finder layout skipped: $(tr '\n' ' ' < "$WORK_DIR/layout.err" | cut -c1-600)"
  fi
fi
if [[ "$LAYOUT_OK" == "1" ]]; then
  echo "    Finder layout applied"
  # Give Finder a moment to flush .DS_Store before the volume is detached.
  for _ in $(seq 1 10); do
    [[ -f "$MOUNT_DIR/.DS_Store" ]] && break
    sleep 0.5
  done
fi

# Volume icon (desktop / Finder sidebar while mounted). Added after the Finder layout because
# Finder drops a .VolumeIcon.icns that exists while it rewrites the window settings.
if [[ -f "$APP_BUNDLE/Contents/Resources/AppIcon.icns" ]]; then
  cp "$APP_BUNDLE/Contents/Resources/AppIcon.icns" "$MOUNT_DIR/.VolumeIcon.icns" || true
  if command -v SetFile >/dev/null 2>&1; then
    SetFile -c icnC "$MOUNT_DIR/.VolumeIcon.icns" 2>/dev/null || true
    SetFile -a C "$MOUNT_DIR" 2>/dev/null || true
  fi
fi

rm -rf "$MOUNT_DIR/.fseventsd" "$MOUNT_DIR/.Trashes" 2>/dev/null || true
chmod -Rf go-w "$MOUNT_DIR" 2>/dev/null || true
sync
hdiutil detach "$DEVICE" -quiet 2>/dev/null || hdiutil detach "$DEVICE" -force -quiet
DEVICE=""

echo "==> [4/5] Compressing the final image"
rm -f "$FINAL_DMG"
hdiutil convert "$RW_DMG" -format UDZO -imagekey zlib-level=9 -o "$FINAL_DMG" >/dev/null

echo "==> [5/5] Writing SHA256SUMS"
DMG_DIR="$(cd "$(dirname "$FINAL_DMG")" && pwd)"
(cd "$DMG_DIR" && shasum -a 256 "$(basename "$FINAL_DMG")" > SHA256SUMS)
hdiutil verify "$FINAL_DMG" >/dev/null
# What installed Hubs read to learn about a newer version: publish it beside the DMG. Every beta needs a higher version,
# and the GitHub release must not be marked "pre-release", which would leave it out of /releases/latest.
cat > "$DMG_DIR/latest.json" <<JSON
{
  "version": "${VERSION}",
  "pub_date": "$(date -u +%Y-%m-%dT%H:%M:%SZ)",
  "notes": "RD Agent Hub ${VERSION} Beta",
  "url": "https://github.com/Mydstiny/rd-agent-hub/releases/tag/v${VERSION}"
}
JSON

SIZE="$(du -h "$FINAL_DMG" | awk '{print $1}')"
echo "Packaged: $FINAL_DMG ($SIZE)"
cat "$DMG_DIR/SHA256SUMS"
