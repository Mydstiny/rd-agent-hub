// Renders the RD Agent Hub DMG window background with CoreGraphics only (no extra deps).
//
//   swift tools/dmg/make-background.swift <out-dir>
//
// Writes bg.png (660×420) and bg@2x.png (1320×840). package-macos-dmg.sh merges them into a
// multi-resolution bg.tiff so Finder picks the sharp one on Retina displays.
// Layout contract with the Finder AppleScript in package-macos-dmg.sh (points, top-left origin):
//   app icon centre (170, 200), Applications centre (490, 200), guide file centre (330, 352).
import AppKit
import Foundation

let outDir = CommandLine.arguments.count > 1 ? CommandLine.arguments[1] : "."
let W: CGFloat = 660
let H: CGFloat = 420

func render(scale: CGFloat) -> Data? {
    let pw = Int(W * scale)
    let ph = Int(H * scale)
    guard let rep = NSBitmapImageRep(
        bitmapDataPlanes: nil, pixelsWide: pw, pixelsHigh: ph, bitsPerSample: 8,
        samplesPerPixel: 4, hasAlpha: true, isPlanar: false, colorSpaceName: .deviceRGB,
        bytesPerRow: 0, bitsPerPixel: 0)
    else { return nil }
    rep.size = NSSize(width: W, height: H)

    NSGraphicsContext.saveGraphicsState()
    defer { NSGraphicsContext.restoreGraphicsState() }
    guard let gctx = NSGraphicsContext(bitmapImageRep: rep) else { return nil }
    NSGraphicsContext.current = gctx
    let ctx = gctx.cgContext
    let space = CGColorSpaceCreateDeviceRGB()

    // Flip to a top-left origin so coordinates match Finder's icon positions.
    ctx.translateBy(x: 0, y: H)
    ctx.scaleBy(x: 1, y: -1)

    // Neutral, cool paper backdrop.
    let base = [
        NSColor(calibratedRed: 0.972, green: 0.975, blue: 0.984, alpha: 1).cgColor,
        NSColor(calibratedRed: 0.925, green: 0.933, blue: 0.952, alpha: 1).cgColor,
    ] as CFArray
    if let g = CGGradient(colorsSpace: space, colors: base, locations: [0, 1]) {
        ctx.drawLinearGradient(g, start: CGPoint(x: 0, y: 0), end: CGPoint(x: 0, y: H), options: [])
    }

    // Two very soft colour blooms behind the icons (restrained, no saturated fills).
    func bloom(_ c: CGPoint, _ r: CGFloat, _ color: NSColor) {
        let cols = [color.cgColor, color.withAlphaComponent(0).cgColor] as CFArray
        if let g = CGGradient(colorsSpace: space, colors: cols, locations: [0, 1]) {
            ctx.drawRadialGradient(g, startCenter: c, startRadius: 0, endCenter: c, endRadius: r, options: [])
        }
    }
    bloom(CGPoint(x: 170, y: 205), 190, NSColor(calibratedRed: 0.35, green: 0.55, blue: 0.95, alpha: 0.10))
    bloom(CGPoint(x: 490, y: 205), 190, NSColor(calibratedRed: 0.55, green: 0.45, blue: 0.90, alpha: 0.08))

    // Frosted stage with a hairline and a specular top rim.
    let stage = CGRect(x: 40, y: 96, width: 580, height: 214)
    let stagePath = CGPath(roundedRect: stage, cornerWidth: 26, cornerHeight: 26, transform: nil)
    ctx.saveGState()
    ctx.setShadow(offset: CGSize(width: 0, height: 6), blur: 24,
                  color: NSColor(calibratedWhite: 0, alpha: 0.06).cgColor)
    ctx.addPath(stagePath)
    ctx.setFillColor(NSColor(calibratedWhite: 1, alpha: 0.62).cgColor)
    ctx.fillPath()
    ctx.restoreGState()
    ctx.addPath(stagePath)
    ctx.setStrokeColor(NSColor(calibratedRed: 0.06, green: 0.09, blue: 0.16, alpha: 0.07).cgColor)
    ctx.setLineWidth(1)
    ctx.strokePath()
    ctx.saveGState()
    ctx.addPath(stagePath)
    ctx.clip()
    let rim = [NSColor(calibratedWhite: 1, alpha: 0.9).cgColor, NSColor(calibratedWhite: 1, alpha: 0).cgColor] as CFArray
    if let g = CGGradient(colorsSpace: space, colors: rim, locations: [0, 1]) {
        ctx.drawLinearGradient(g, start: CGPoint(x: 0, y: stage.minY), end: CGPoint(x: 0, y: stage.minY + 18), options: [])
    }
    ctx.restoreGState()

    // Drag arrow: a dashed arc from the app to Applications with a rounded head.
    let start = CGPoint(x: 248, y: 200)
    let end = CGPoint(x: 410, y: 200)
    let ctrl = CGPoint(x: 329, y: 168)
    ctx.setStrokeColor(NSColor(calibratedRed: 0.20, green: 0.24, blue: 0.32, alpha: 0.42).cgColor)
    ctx.setLineWidth(2.4)
    ctx.setLineCap(.round)
    ctx.setLineJoin(.round)
    ctx.setLineDash(phase: 0, lengths: [1, 7])
    ctx.move(to: start)
    ctx.addQuadCurve(to: end, control: ctrl)
    ctx.strokePath()
    ctx.setLineDash(phase: 0, lengths: [])
    ctx.setLineWidth(2.6)
    ctx.move(to: CGPoint(x: end.x - 11, y: end.y - 9))
    ctx.addLine(to: CGPoint(x: end.x + 1, y: end.y + 1))
    ctx.addLine(to: CGPoint(x: end.x - 13, y: end.y + 5))
    ctx.strokePath()

    // Copy. Drawing text needs the unflipped context, so place it with flipped rects.
    func text(_ s: String, _ rectTop: CGFloat, _ height: CGFloat, _ font: NSFont, _ color: NSColor) {
        let para = NSMutableParagraphStyle()
        para.alignment = .center
        let attrs: [NSAttributedString.Key: Any] = [.font: font, .foregroundColor: color, .paragraphStyle: para]
        ctx.saveGState()
        ctx.translateBy(x: 0, y: H)
        ctx.scaleBy(x: 1, y: -1)
        (s as NSString).draw(in: NSRect(x: 30, y: H - rectTop - height, width: W - 60, height: height), withAttributes: attrs)
        ctx.restoreGState()
    }
    let ink = NSColor(calibratedRed: 0.09, green: 0.10, blue: 0.13, alpha: 1)
    let mid = NSColor(calibratedRed: 0.32, green: 0.35, blue: 0.42, alpha: 1)
    let soft = NSColor(calibratedRed: 0.42, green: 0.45, blue: 0.52, alpha: 1)
    text("RD Agent Hub", 30, 28, NSFont.systemFont(ofSize: 21, weight: .semibold), ink)
    text("拖到「应用程序」完成安装  ·  Drag into Applications to install", 62, 20,
         NSFont.systemFont(ofSize: 12, weight: .medium), mid)
    text("首次打开被拦截：系统设置 → 隐私与安全性 → 仍要打开", 374, 16,
         NSFont.systemFont(ofSize: 10.5, weight: .regular), soft)
    text("Blocked on first launch? System Settings → Privacy & Security → Open Anyway", 390, 16,
         NSFont.systemFont(ofSize: 10.5, weight: .regular), soft)

    return rep.representation(using: .png, properties: [:])
}

for (scale, name) in [(CGFloat(1), "bg.png"), (CGFloat(2), "bg@2x.png")] {
    guard let data = render(scale: scale) else {
        FileHandle.standardError.write("failed to render \(name)\n".data(using: .utf8)!)
        exit(1)
    }
    try data.write(to: URL(fileURLWithPath: outDir).appendingPathComponent(name))
}
