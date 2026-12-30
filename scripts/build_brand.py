#!/usr/bin/env python3
"""Rebuild every logo file from scripts/brand_marks.py.

Usage: python3.12 scripts/build_brand.py
Needs playwright and pillow (both in requirements.txt) plus Google Chrome. On this Mac they
are installed for python3.12, not for the default python3.
Re-running this rewrites every PNG even when nothing changed: Chrome's rasterisation is not
byte-for-byte repeatable, so expect a dirty `git status` and check the diff is only noise.
Writes brand/*.svg, icons/*.png and favicon.ico.
"""
import io, os, sys
from pathlib import Path
from PIL import Image
from playwright.sync_api import sync_playwright
sys.path.insert(0, str(Path(__file__).parent))
from brand_marks import *

ROOT = Path(__file__).resolve().parent.parent
BRAND, ICONS = ROOT / 'brand', ROOT / 'icons'
CHROME = next((p for p in ('/usr/bin/google-chrome',
    '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome') if os.path.exists(p)), None)

def lockup(dark):
    c, ink, fl = (DARK, '#F5F4F1', CORAL) if dark else (LIGHT, INK, '#D62B2B')
    return (f'<div style="display:inline-flex;align-items:center;gap:26px;padding:20px 30px 20px 20px;font:800 96px Inter,Arial,sans-serif;'
            f'letter-spacing:-.04em;color:{ink}">{svg(place(bird(c),"free"),None,150)}<span>RideTracker<span style="color:{fl}">FL</span></span></div>')

def og():
    return (f'<div id="x" style="width:1200px;height:630px;background:{BG};color:#F5F4F1;position:relative;overflow:hidden;font-family:Inter,Arial,sans-serif">'
            f'<div style="position:absolute;right:20px;top:20px">{svg(place(bird(DARK),"icon"),None,610)}</div>'
            f'<div style="position:absolute;left:70px;top:150px;font-weight:800;font-size:82px;letter-spacing:-.04em;line-height:1.04">Every group<br>ride in Weston,<br>in one place</div>'
            f'<div style="position:absolute;left:70px;top:445px;font-size:32px;font-weight:500;color:#C9C5BD">Time, pace, distance and weather</div>'
            f'<div style="position:absolute;left:70px;bottom:56px;font-size:36px;font-weight:800;letter-spacing:-.03em">RideTracker<span style="color:{CORAL}">FL</span></div></div>')

def main():
    BRAND.mkdir(exist_ok=True)
    for name, inner, bg in (
        ('flamingo-on-dark', place(bird(DARK), 'free'), None), ('flamingo-on-light', place(bird(LIGHT), 'free'), None),
        ('flamingo-one-colour-black', place(mono('#141414'), 'free'), None), ('flamingo-one-colour-white', place(mono('#FFFFFF'), 'free'), None),
        ('flamingo-icon', place(bird(DARK), 'icon'), BG), ('flamingo-small', place(small(DARK), 'small'), BG)):
        (BRAND / f'{name}.svg').write_text(svg(inner, bg, 1024) + '\n')
    with sync_playwright() as p:
        b = p.chromium.launch(executable_path=CHROME, args=['--no-sandbox'])
        g = b.new_page(viewport={'width': 1300, 'height': 1100})
        def shot(html, sel, clear=False):
            g.set_content(f'<meta charset="utf-8"><link href="https://fonts.googleapis.com/css2?family=Inter:wght@500;800&display=swap" rel="stylesheet"><body style="margin:0">{html}')
            g.evaluate('document.fonts.ready')
            return Image.open(io.BytesIO(g.locator(sel).first.screenshot(omit_background=clear)))
        def tile(inner, size):
            return shot(svg(inner, BG, 1024), 'svg').convert('RGB').resize((size, size), Image.LANCZOS)
        full, tiny = place(bird(DARK), 'icon'), place(small(DARK), 'small')
        for s in (72, 96, 128, 144, 152, 180, 192, 384, 512, 1024):
            tile(full, s).save(ICONS / f'icon-{s}x{s}.png')
        tile(tiny, 32).save(ICONS / 'icon-32x32.png')
        for s in (192, 512):
            tile(place(bird(DARK), 'safe'), s).save(ICONS / f'icon-maskable-{s}x{s}.png')
        tile(tiny, 48).save(ROOT / 'favicon.ico', sizes=[(16, 16), (32, 32), (48, 48)])
        shot(og(), '#x').convert('RGB').save(ICONS / 'og-image-2027.png')
        out = Path(os.environ.get('KIT_DIR', '')) if os.environ.get('KIT_DIR') else None
        if out:
            out.mkdir(parents=True, exist_ok=True)
            tile(place(bird(DARK), 'avatar'), 1080).save(out / 'instagram-avatar-1080.png')
            for n, d in (('dark', True), ('light', False)):
                shot(lockup(d), 'div', True).save(out / f'wordmark-for-{n}-backgrounds.png')
        b.close()

if __name__ == '__main__':
    main()
