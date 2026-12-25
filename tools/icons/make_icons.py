#!/usr/bin/env python3
"""Draws the Hub's logo and writes every icon file made from it (macOS, needs Google Chrome, sips and iconutil).

The mark is an H: two pillars and one ribbon that runs from the foot of the first to the head of the second, in the
ink-and-blue-light material of the RemoteDesktop app icon. Below 64 px a heavier drawing without shadow is used.
    python3 tools/icons/make_icons.py
"""
import math, os, shutil, struct, subprocess, tempfile, zlib

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
ICONS = os.path.join(ROOT, 'app/src-tauri/icons')
UI = os.path.join(ROOT, 'app/ui/src/assets')
CHROME = '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome'

LEFT, RIGHT = 'M356 316V708', 'M668 316V708'
RIBBON = 'M356 708V640C356 512 668 512 668 384V316'


def squircle(x, y, size, n=5.0, steps=200):
    r, pts = size / 2, []
    for i in range(steps):
        t = 2 * math.pi * i / steps
        c, s = math.cos(t), math.sin(t)
        pts.append((x + r + r * math.copysign(abs(c) ** (2 / n), c), y + r + r * math.copysign(abs(s) ** (2 / n), s)))
    return 'M' + ' L'.join(f'{a:.1f} {b:.1f}' for a, b in pts) + 'Z'


def ribbon(key, d, w, glows, shadow):
    line = 'fill="none" stroke-linecap="round" stroke-linejoin="round"'
    defs = [f'<mask id="{key}m" maskUnits="userSpaceOnUse" x="0" y="0" width="1024" height="1024">'
            f'<path d="{d}" {line} stroke="#fff" stroke-width="{w}"/></mask>']
    out = []
    if shadow:
        out.append(f'<path d="{d}" {line} stroke="#0B1A30" stroke-opacity=".3" stroke-width="{w}" filter="url(#drop)"/>')
    out.append(f'<path d="{d}" {line} stroke="url(#ink)" stroke-width="{w}"/>'
               f'<g mask="url(#{key}m)"><path d="{d}" {line} stroke="#BFE3FF" stroke-opacity=".4" stroke-width="{w}"/>'
               f'<path d="{d}" transform="translate(1.5 4)" {line} stroke="url(#ink)" stroke-width="{w - 3}" filter="url(#b2)"/></g>')
    # Light gathers where one band passes under another: a white rim, blue behind it, ink in the middle.
    for i, (x, y, r, k) in enumerate(glows):
        g = f'{key}g{i}'
        defs.append(f'<radialGradient id="{g}" gradientUnits="userSpaceOnUse" cx="{x}" cy="{y}" r="{r}"><stop offset="0" stop-color="#fff"/>'
                    f'<stop offset=".45" stop-color="#fff" stop-opacity=".6"/><stop offset="1" stop-color="#fff" stop-opacity="0"/></radialGradient>'
                    f'<mask id="{g}m" maskUnits="userSpaceOnUse" x="0" y="0" width="1024" height="1024"><rect width="1024" height="1024" fill="url(#{g})"/></mask>')
        out.append(f'<g mask="url(#{g}m)" opacity="{k}"><g mask="url(#{key}m)"><path d="{d}" {line} stroke="#E9F7FF" stroke-width="{w}"/>'
                   f'<path d="{d}" {line} stroke="#2FA6FF" stroke-width="{w - 7}" filter="url(#b4)"/>'
                   f'<path d="{d}" {line} stroke="#0A5FC4" stroke-width="{w - 34}" filter="url(#b9)"/>'
                   f'<path d="{d}" {line} stroke="#0D1B2E" stroke-width="{w * .46:.0f}" filter="url(#b16)"/></g></g>')
    return ''.join(defs), ''.join(out)


def logo(small=False, tile=False):
    """`small`: heavier, for a few pixels. `tile`: the plate fills the picture, for use inside our own windows."""
    w, shadow, plate = (134 if small else 114), not small, squircle(100, 100, 824)
    defs, body = [], []
    for key, d, glows in (('l', LEFT, [(356, 560, 190, 1)]), ('r', RIGHT, [(668, 464, 190, 1)]),
                          ('s', RIBBON, [] if small else [(430, 572, 105, .45), (594, 452, 105, .45)])):
        a, b = ribbon(key, d, w, glows, shadow)
        defs.append(a)
        body.append(b)
    art = ''.join(body)
    if small:
        art = f'<g transform="translate(512 512) scale(1.12) translate(-512 -512)">{art}</g>'
    blur = lambda i, v: (f'<filter id="{i}" filterUnits="userSpaceOnUse" x="0" y="0" width="1024" height="1024">'
                         f'<feGaussianBlur stdDeviation="{v}"/></filter>')
    fall = lambda i, y, v: (f'<filter id="{i}" filterUnits="userSpaceOnUse" x="0" y="0" width="1024" height="1024">'
                            f'<feOffset dy="{y}"/><feGaussianBlur stdDeviation="{v}"/></filter>')
    outer = '' if tile else f'<path d="{plate}" fill="#0B1A30" fill-opacity=".28" filter="url(#out)"/>'
    return (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="{"100 100 824 824" if tile else "0 0 1024 1024"}">'
            f'<defs><linearGradient id="ink" gradientUnits="userSpaceOnUse" x1="300" y1="250" x2="740" y2="780">'
            f'<stop offset="0" stop-color="#46586F"/><stop offset=".42" stop-color="#1C2737"/><stop offset="1" stop-color="#0A101A"/></linearGradient>'
            f'<linearGradient id="bg" x1=".2" y1="0" x2=".75" y2="1"><stop offset="0" stop-color="#fff"/><stop offset=".55" stop-color="#EEF3F9"/>'
            f'<stop offset="1" stop-color="#D7E2EE"/></linearGradient><linearGradient id="rim" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="#fff"/>'
            f'<stop offset=".5" stop-color="#fff" stop-opacity=".35"/><stop offset="1" stop-color="#fff" stop-opacity=".85"/></linearGradient>'
            f'<clipPath id="plate"><path d="{plate}"/></clipPath>{blur("b2", 2.2)}{blur("b4", 4)}{blur("b9", 9)}{blur("b16", 14)}'
            f'{fall("drop", 20, 22)}{fall("out", 14, 16)}{"".join(defs)}</defs>{outer}<path d="{plate}" fill="url(#bg)"/>'
            f'<g clip-path="url(#plate)">{art}</g><path d="{plate}" fill="none" stroke="url(#rim)" stroke-width="5" clip-path="url(#plate)"/></svg>')


def mark():
    """One colour, for menu bars and buttons; the ribbon passes over the pillars with a gap."""
    line = 'fill="none" stroke-linecap="round" stroke-width="3.5"'
    s = 'M5.8 19.8V17.1C5.8 12 18.2 12 18.2 6.9V4.2'
    return (f'<svg xmlns="http://www.w3.org/2000/svg" width="24" height="24" viewBox="0 0 24 24"><path d="M5.8 4.2V10" {line} stroke="#000"/>'
            f'<path d="M18.2 14V19.8" {line} stroke="#000"/><path d="{s}" {line} stroke="#000"/></svg>')


def render(svg, size, out, tmp):
    page = os.path.join(tmp, 'p.html')
    with open(page, 'w') as f:
        f.write(f'<style>*{{margin:0}}svg{{display:block;width:{size}px;height:{size}px}}</style>{svg}')
    subprocess.run([CHROME, '--headless=new', '--hide-scrollbars', '--default-background-color=00000000', f'--user-data-dir={tmp}/chrome',
                    f'--screenshot={out}', f'--window-size={size},{size}', 'file://' + page], check=True, capture_output=True, timeout=60)


def scale(src, size, out):
    subprocess.run(['sips', '-z', str(size), str(size), src, '--out', out], check=True, capture_output=True)


def pixels(path):
    """RGBA rows of an 8-bit PNG."""
    data = open(path, 'rb').read()
    pos, idat, head = 8, b'', None
    while pos < len(data):
        n, kind = struct.unpack('>I4s', data[pos:pos + 8])
        chunk = data[pos + 8:pos + 8 + n]
        if kind == b'IHDR': head = struct.unpack('>IIBBBBB', chunk)
        if kind == b'IDAT': idat += chunk
        pos += 12 + n
    w, h, depth, colour = head[:4]
    assert depth == 8 and colour in (2, 6)
    bpp = 4 if colour == 6 else 3
    raw, stride, prev, rows, at = zlib.decompress(idat), w * bpp, bytearray(w * bpp), [], 0
    for _ in range(h):
        f, row = raw[at], bytearray(raw[at + 1:at + 1 + stride])
        at += stride + 1
        for i in range(stride):
            a = row[i - bpp] if i >= bpp else 0
            b = prev[i]
            c = prev[i - bpp] if i >= bpp else 0
            if f == 1: row[i] = (row[i] + a) & 255
            elif f == 2: row[i] = (row[i] + b) & 255
            elif f == 3: row[i] = (row[i] + (a + b) // 2) & 255
            elif f == 4:
                p = a + b - c
                pa, pb, pc = abs(p - a), abs(p - b), abs(p - c)
                row[i] = (row[i] + (a if pa <= pb and pa <= pc else b if pb <= pc else c)) & 255
        prev = row
        rows.append([tuple(row[i:i + 4]) if bpp == 4 else (*row[i:i + 3], 255) for i in range(0, stride, bpp)])
    return rows


def ico(files, out):
    """Bitmaps up to 128 px (installers read nothing else), PNG for 256."""
    parts = []
    for size, path in files:
        if size >= 256:
            parts.append((size, open(path, 'rb').read()))
            continue
        rows = pixels(path)
        body = b''.join(bytes((b, g, r, a)) for row in reversed(rows) for r, g, b, a in row)
        mask = b'\0' * (((size + 31) // 32) * 4 * size)
        parts.append((size, struct.pack('<IiiHHIIiiII', 40, size, size * 2, 1, 32, 0, len(body), 0, 0, 0, 0) + body + mask))
    at = 6 + 16 * len(parts)
    head = struct.pack('<HHH', 0, 1, len(parts))
    for size, blob in parts:
        head += struct.pack('<BBBBHHII', size % 256, size % 256, 0, 0, 1, 32, len(blob), at)
        at += len(blob)
    with open(out, 'wb') as f:
        f.write(head + b''.join(p[1] for p in parts))


def main():
    os.makedirs(UI, exist_ok=True)
    with tempfile.TemporaryDirectory() as tmp:
        big, small, tile = (os.path.join(tmp, n) for n in ('big.png', 'small.png', 'tile.png'))
        render(logo(), 1024, big, tmp)
        render(logo(small=True), 512, small, tmp)
        render(logo(tile=True), 512, tile, tmp)
        made = {}
        for size in (16, 24, 32, 48, 64, 128, 256, 512):
            made[size] = os.path.join(tmp, f'{size}.png')
            scale(small if size < 64 else big, size, made[size])
        made[1024] = big
        for name, size in (('32x32.png', 32), ('128x128.png', 128), ('128x128@2x.png', 256), ('icon.png', 1024)):
            shutil.copy(made[size], os.path.join(ICONS, name))
        iconset = os.path.join(tmp, 'icon.iconset')
        os.mkdir(iconset)
        for size in (16, 32, 128, 256, 512):
            shutil.copy(made[size], f'{iconset}/icon_{size}x{size}.png')
            shutil.copy(made[size * 2], f'{iconset}/icon_{size}x{size}@2x.png')
        subprocess.run(['iconutil', '-c', 'icns', iconset, '-o', os.path.join(ICONS, 'icon.icns')], check=True)
        ico([(s, made[s]) for s in (16, 24, 32, 48, 64, 128, 256)], os.path.join(ICONS, 'icon.ico'))
        scale(tile, 192, os.path.join(UI, 'hub-logo.png'))
        app = os.path.join(os.path.dirname(ROOT), 'RemoteDeskHarmonyOS/entry/src/main/resources/base/media')
        if os.path.isdir(app):  # the remote AI tour shows the Hub as it looks on the computer
            shutil.copy(os.path.join(UI, 'hub-logo.png'), os.path.join(app, 'hub_logo.png'))
            with open(os.path.join(app, 'hub_mark.svg'), 'w') as f:
                f.write(mark().replace('#000', '#fff') + '\n')
    for name, svg in (('hub-logo.svg', logo()), ('hub-mark.svg', mark())):
        with open(os.path.join(ROOT, 'tools/icons', name), 'w') as f:
            f.write(svg + '\n')
    print('icons written')


if __name__ == '__main__':
    main()
