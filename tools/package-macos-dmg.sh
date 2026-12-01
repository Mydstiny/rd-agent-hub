#!/usr/bin/env bash
set -euo pipefail

# Builds `RD Agent Hub.app` and packages a polished, compressed macOS `.dmg`
# with custom Retina installer artwork, `/Applications` drag target, and bilingual
# first-run Gatekeeper & silent-autostart guidance.

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ARCH="$(uname -m)"
if [[ "$ARCH" == "arm64" ]]; then
  ARCH_TAG="arm64"
else
  ARCH_TAG="x64"
fi

VERSION="$(awk -F '"' '/^version =/{print $2; exit}' "$ROOT_DIR/Cargo.toml")"
VERSION="${VERSION:-0.1.0}"

OUT_DIR="${OUT_DIR:-$ROOT_DIR/target/release/bundle/dmg}"
APP_BUNDLE="${APP_BUNDLE:-$ROOT_DIR/target/release/bundle/macos/RD Agent Hub.app}"
DMG_NAME="RD-Agent-Hub_${VERSION}_${ARCH_TAG}.dmg"
FINAL_DMG="${1:-$OUT_DIR/$DMG_NAME}"
VOL_NAME="RD Agent Hub"

echo "==> Step 1/4: Building macOS .app bundle..."
bash "$ROOT_DIR/tools/package-macos-app.sh" "$APP_BUNDLE"

mkdir -p "$OUT_DIR"
WORK_DIR="$(mktemp -d)"
trap 'rm -rf "$WORK_DIR"' EXIT

STAGE_DIR="$WORK_DIR/stage"
mkdir -p "$STAGE_DIR/.background"
cp -R "$APP_BUNDLE" "$STAGE_DIR/RD Agent Hub.app"
ln -s /Applications "$STAGE_DIR/Applications"

# Bilingual install & first-run guide inside the DMG
cat > "$STAGE_DIR/安装与首次放行说明.txt" <<'GUIDE'
RD Agent Hub — macOS 安装与使用引导
====================================

1. 安装应用
   将左侧「RD Agent Hub.app」拖入右侧「Applications（应用程序）」文件夹即可。

2. 首次打开放行（开源自签名应用）
   首次双击打开时，如 macOS 提示“无法验证开发者”或“已损坏/来自身份不明开发者”：
   - 方法 A：打开「系统设置 → 隐私与安全性」，滑到底部点击「仍要打开」。
   - 方法 B：在终端执行以下命令移除隔离属性后重新打开：
       xattr -dr com.apple.quarantine "/Applications/RD Agent Hub.app"

3. 首次配置与开机静默启动
   - 首次启动会自动弹出 4 步引导，检测本机已安装的 AI 工具（Codex / Claude Code / pi / DSH / Antigravity），授权允许访问的项目目录，并生成扫码配对二维码。
   - 在引导第 4 步或「设置 → 开机静默启动」开启后，开机登录时自动在菜单栏静默运行，不会弹窗打扰。
   - 如 macOS 询问是否允许接收传入网络连接，请点击「允许」以放行局域网 / 虚拟组网端口 9450。

------------------------------------
RD Agent Hub — macOS Quick Start
------------------------------------
1. Drag "RD Agent Hub.app" into "Applications".
2. If macOS Gatekeeper warns on first launch, go to:
   System Settings -> Privacy & Security -> Open Anyway
   (or run: xattr -dr com.apple.quarantine "/Applications/RD Agent Hub.app")
3. Complete the 4-step popover onboarding, enable "Launch silently at login" if desired,
   and scan the QR code from RemoteDesktop AI Workbench on HarmonyOS.
GUIDE

echo "==> Step 2/4: Generating Retina DMG installer background..."
BG_PNG="$STAGE_DIR/.background/bg.png"
if command -v swift >/dev/null 2>&1; then
  swift - "$BG_PNG" <<'SWIFT' || true
import AppKit
import Foundation

let outPath = CommandLine.arguments[1]
let width = 660
let height = 420
let scale = 2
let pw = width * scale
let ph = height * scale

guard let rep = NSBitmapImageRep(
    bitmapDataPlanes: nil,
    pixelsWide: pw,
    pixelsHigh: ph,
    bitsPerSample: 8,
    samplesPerPixel: 4,
    hasAlpha: true,
    isPlanar: false,
    colorSpaceName: .deviceRGB,
    bytesPerRow: 0,
    bitsPerPixel: 0
) else { exit(1) }
rep.size = NSSize(width: width, height: height)

NSGraphicsContext.saveGraphicsState()
NSGraphicsContext.current = NSGraphicsContext(bitmapImageRep: rep)
guard let ctx = NSGraphicsContext.current?.cgContext else { exit(1) }

// Subtle light Liquid Glass backdrop gradient
let colors = [
    NSColor(calibratedRed: 0.955, green: 0.968, blue: 0.992, alpha: 1.0).cgColor,
    NSColor(calibratedRed: 0.918, green: 0.938, blue: 0.975, alpha: 1.0).cgColor,
] as CFArray
if let grad = CGGradient(colorsSpace: CGColorSpaceCreateDeviceRGB(), colors: colors, locations: [0.0, 1.0]) {
    ctx.drawLinearGradient(grad, start: CGPoint(x: 0, y: CGFloat(height)), end: CGPoint(x: CGFloat(width), y: 0), options: [])
}

// Soft ambient color blooms
func drawBloom(cx: CGFloat, cy: CGFloat, r: CGFloat, color: NSColor) {
    let cols = [color.cgColor, color.withAlphaComponent(0.0).cgColor] as CFArray
    if let g = CGGradient(colorsSpace: CGColorSpaceCreateDeviceRGB(), colors: cols, locations: [0, 1]) {
        ctx.drawRadialGradient(g, startCenter: CGPoint(x: cx, y: cy), startRadius: 0, endCenter: CGPoint(x: cx, y: cy), endRadius: r, options: [])
    }
}
drawBloom(cx: 170, cy: 250, r: 210, color: NSColor(calibratedRed: 0.25, green: 0.62, blue: 0.98, alpha: 0.14))
drawBloom(cx: 500, cy: 190, r: 220, color: NSColor(calibratedRed: 0.68, green: 0.36, blue: 0.94, alpha: 0.10))

// Frosted glass inner stage card
let cardRect = CGRect(x: 36, y: 120, width: 588, height: 216)
let cardPath = CGPath(roundedRect: cardRect, cornerWidth: 24, cornerHeight: 24, transform: nil)
ctx.setFillColor(NSColor(calibratedWhite: 1.0, alpha: 0.56).cgColor)
ctx.addPath(cardPath)
ctx.fillPath()
ctx.setStrokeColor(NSColor(calibratedWhite: 1.0, alpha: 0.88).cgColor)
ctx.setLineWidth(1.2)
ctx.addPath(cardPath)
ctx.strokePath()

// Glass arrow from left (.app) to right (Applications)
let arrowY: CGFloat = 228
ctx.setStrokeColor(NSColor(calibratedRed: 0.22, green: 0.28, blue: 0.38, alpha: 0.42).cgColor)
ctx.setLineWidth(3.0)
ctx.setLineCap(.round)
ctx.setLineJoin(.round)
ctx.move(to: CGPoint(x: 276, y: arrowY))
ctx.addLine(to: CGPoint(x: 382, y: arrowY))
ctx.move(to: CGPoint(x: 368, y: arrowY + 12))
ctx.addLine(to: CGPoint(x: 384, y: arrowY))
ctx.addLine(to: CGPoint(x: 368, y: arrowY - 12))
ctx.strokePath()

// Header & footer copy
let para = NSMutableParagraphStyle()
para.alignment = .center

let titleAttrs: [NSAttributedString.Key: Any] = [
    .font: NSFont.systemFont(ofSize: 22, weight: .bold),
    .foregroundColor: NSColor(calibratedRed: 0.10, green: 0.12, blue: 0.16, alpha: 1.0),
    .paragraphStyle: para,
]
let subAttrs: [NSAttributedString.Key: Any] = [
    .font: NSFont.systemFont(ofSize: 12.5, weight: .medium),
    .foregroundColor: NSColor(calibratedRed: 0.34, green: 0.38, blue: 0.46, alpha: 1.0),
    .paragraphStyle: para,
]
let tipAttrs: [NSAttributedString.Key: Any] = [
    .font: NSFont.systemFont(ofSize: 11, weight: .regular),
    .foregroundColor: NSColor(calibratedRed: 0.42, green: 0.46, blue: 0.54, alpha: 1.0),
    .paragraphStyle: para,
]

("RD Agent Hub" as NSString).draw(in: NSRect(x: 40, y: 368, width: 580, height: 30), withAttributes: titleAttrs)
("将应用拖到右侧「应用程序」完成安装 · Drag to Applications" as NSString)
    .draw(in: NSRect(x: 40, y: 344, width: 580, height: 22), withAttributes: subAttrs)
("首次打开如遇系统拦截：系统设置 → 隐私与安全性 → 仍要打开" as NSString)
    .draw(in: NSRect(x: 40, y: 20, width: 580, height: 18), withAttributes: tipAttrs)

NSGraphicsContext.restoreGraphicsState()

if let pngData = rep.representation(using: .png, properties: [:]) {
    try? pngData.write(to: URL(fileURLWithPath: outPath))
}
SWIFT
fi

echo "==> Step 3/4: Creating writable DMG and applying Finder layout..."
RW_DMG="$WORK_DIR/rw.dmg"
hdiutil create \
  -srcfolder "$STAGE_DIR" \
  -volname "$VOL_NAME" \
  -fs HFS+ \
  -fsargs "-c c=64,a=16,e=16" \
  -format UDRW \
  -size 120m \
  "$RW_DMG" >/dev/null

# Detach any leftover volume with the same name first
if [[ -d "/Volumes/$VOL_NAME" ]]; then
  hdiutil detach "/Volumes/$VOL_NAME" -force -quiet || true
fi

DEVICE="$(hdiutil attach -readwrite -noverify -noautoopen "$RW_DMG" | awk '/^\/dev\//{print $1; exit}')"
MOUNT_VOL="/Volumes/$VOL_NAME"
sleep 1

if [[ -n "$DEVICE" && -d "$MOUNT_VOL" && -f "$MOUNT_VOL/.background/bg.png" ]] && command -v osascript >/dev/null 2>&1; then
  osascript <<APPLESCRIPT || true
tell application "Finder"
  tell disk "$VOL_NAME"
    open
    set current view of container window to icon view
    set toolbar visible of container window to false
    set statusbar visible of container window to false
    set bounds of container window to {180, 120, 840, 540}
    set viewOptions to the icon view options of container window
    set arrangement of viewOptions to not arranged
    set icon size of viewOptions to 92
    set text size of viewOptions to 12
    set background picture of viewOptions to file ".background:bg.png"
    set position of item "RD Agent Hub.app" of container window to {175, 192}
    set position of item "Applications" of container window to {485, 192}
    set position of item "安装与首次放行说明.txt" of container window to {330, 344}
    close
    open
    update without registering applications
    delay 1
    close
  end tell
end tell
APPLESCRIPT
fi

sync
if [[ -n "${DEVICE:-}" ]]; then
  hdiutil detach "$DEVICE" -quiet || hdiutil detach "$DEVICE" -force -quiet || true
fi

echo "==> Step 4/4: Compressing final DMG..."
rm -f "$FINAL_DMG"
hdiutil convert "$RW_DMG" -format UDZO -imagekey zlib-level=9 -o "$FINAL_DMG" >/dev/null

SHA256="$(shasum -a 256 "$FINAL_DMG" | awk '{print $1}')"
echo "${SHA256}  $(basename "$FINAL_DMG")" > "$(dirname "$FINAL_DMG")/SHA256SUMS.txt"

echo "Packaged macOS DMG: $FINAL_DMG"
echo "SHA-256: $SHA256"
