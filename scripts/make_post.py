#!/usr/bin/env python3
"""Make the daily Instagram post, story and caption from public/rides.json.

  python3.12 scripts/make_post.py                 tomorrow's rides
  python3.12 scripts/make_post.py --date 2027-01-02
  python3.12 scripts/make_post.py --launch        Jan 1 set: cover, Sat, Sun, closing slide

Group logos are the original files in public/organizers, placed and never redrawn.
Rides follow the same rules as the site (Skip Dates, hidden, past, duplicates). Left out:
runs, and rides that start in Miami or Orlando.
Needs playwright and pillow (both in requirements.txt) plus Google Chrome. On this Mac they
are installed for python3.12, not for the default python3 — the same interpreter the sync and
SOP scripts use. Plain `python3` fails with ModuleNotFoundError: No module named 'playwright'.
Output: data/posts/<date>/ (git-ignored).
"""
import argparse, base64, html, json, mimetypes, os, re, sys, urllib.request
from datetime import date, datetime, timedelta
from pathlib import Path
from playwright.sync_api import sync_playwright
sys.path.insert(0, str(Path(__file__).parent))
from brand_marks import BG, CORAL, DARK, LIGHT, bird, place, svg

ROOT = Path(__file__).resolve().parent.parent
CHROME = next((p for p in ('/usr/bin/google-chrome',
    '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome') if os.path.exists(p)), None)
DAYS = 'Monday Tuesday Wednesday Thursday Friday Saturday Sunday'.split()
FAR = re.compile(r'\b(miami|orlando)\s*,|out of area', re.I)
RUN = re.compile(r'\b(run|runners|5k|10k)\b', re.I)
esc = html.escape

def load():
    d = json.loads((ROOT / 'public/rides.json').read_text())
    orgs = {o['fields']['Name']: o['fields'] for o in d['organizers']['records'] if o['fields'].get('Name')}
    return d['rides']['records'], orgs

def rides_on(day, records):
    """Return (rides, left_out) for one date."""
    key, picked, left = day.isoformat(), {}, []
    for r in records:
        f, s = r['fields'], r.get('site') or {}
        if f.get('Display on Site') is False or str(f.get('Status', '')).lower() in ('hidden', 'past'):
            continue
        if key in [x.strip() for x in str(f.get('Skip Dates') or '').split(',')]:
            left.append((f['Ride Name'], 'skipped that day')); continue
        if str(f.get('Ride Type') or 'weekly').lower() == 'weekly':
            if f.get('Day of Week') != DAYS[day.weekday()]: continue
        elif f.get('Ride Date') != key: continue
        name = s.get('display_name') or f.get('Ride Name') or f.get('Organizer')
        if RUN.search(name): left.append((name, 'a run')); continue
        public_notes = re.split(r'^\s*-{3,}\s*$', str(f.get('Notes') or ''), flags=re.M)[0]
        where = ' '.join(str(x) for x in (f.get('Location'), f.get('Address Note'), s.get('venue_detail'), public_notes) if x)
        if FAR.search(where): left.append((name, 'starts out of area')); continue
        k = (str(f.get('Organizer')).lower(), s.get('time_min') if s.get('time_min') is not None else name.lower())
        rank = (f.get('Is Primary Listing') is True, f.get('Ride Date') or '')
        if k in picked and picked[k]['rank'] >= rank: continue
        picked[k] = dict(rank=rank, name=name, org=f.get('Organizer') or '', time=s.get('time_display') or 'Time TBA',
            min=s.get('time_min') if s.get('time_min') is not None else 9999, venue=s.get('venue') or f.get('Location') or '',
            area=s.get('area') or '', dist=s.get('dist_display') or '', pace=(s.get('pace_label') or '').replace('–', '-'),
            canceled=str(f.get('Status', '')).lower().startswith('cancel'))
    return sorted(picked.values(), key=lambda x: (x['min'], x['name'])), left

def weather(day, hour, override=None):
    if override: return override.get(day.isoformat())
    url = ('https://api.open-meteo.com/v1/forecast?latitude=26.1004&longitude=-80.3997&hourly=temperature_2m,precipitation_probability,wind_speed_10m'
           f'&temperature_unit=fahrenheit&wind_speed_unit=mph&timezone=America/New_York&start_date={day}&end_date={day}')
    try:
        h = json.load(urllib.request.urlopen(url, timeout=15))['hourly']
        return [round(h[k][hour]) for k in ('temperature_2m', 'precipitation_probability', 'wind_speed_10m')]
    except Exception as e:
        print(f'  ! no forecast ({e}); the weather line is left off'); return None

def logo(org, orgs, size):
    a = (orgs.get(org, {}).get('Avatar') or [{}])[0].get('url', '')
    p = ROOT / a.lstrip('/')
    if a and p.is_file():
        mime = mimetypes.guess_type(p.name)[0] or 'image/webp'
        return (f'<img style="width:{size}px;height:{size}px;border-radius:{size*.2:.0f}px;object-fit:contain;background:#fff;box-shadow:0 0 0 2px #dcd8d0" '
                f'src="data:{mime};base64,{base64.b64encode(p.read_bytes()).decode()}">')
    ini = ''.join(w[0] for w in org.split()[:2]).upper()
    print(f'  ! no logo file for {org}; showing initials')
    return f'<div style="width:{size}px;height:{size}px;border-radius:{size*.2:.0f}px;background:{BG};color:#fff;display:grid;place-items:center;font-size:{size*.36:.0f}px;font-weight:800">{ini}</div>'

CSS = '''*{box-sizing:border-box;margin:0}body{font-family:Inter,Arial,sans-serif;color:#141414}
.s{width:1080px;position:relative;overflow:hidden;background:#F5F4F1;display:flex;flex-direction:column}
.post{height:1350px;padding:64px 64px 52px}.story{height:1920px;padding:270px 64px 340px}.dark{background:#0E0E0E;color:#F5F4F1}
h1{font-weight:800;letter-spacing:-.04em;line-height:1}.sub{font-weight:500;color:#5B5852;line-height:1.3}
.list{flex:1;display:flex;flex-direction:column;justify-content:center}
.r{display:grid;align-items:center;border-top:3px solid #dcd8d0}.r:last-child{border-bottom:3px solid #dcd8d0}
.t{font-weight:800;letter-spacing:-.035em;color:#B01F1F;white-space:nowrap}.t small{font-size:.5em;letter-spacing:0;margin-left:5px}
.n{font-weight:700;letter-spacing:-.02em;line-height:1.12}.m{color:#3D3D3D;line-height:1.3}
.x .n,.x .t{text-decoration:line-through;color:#706D67}
.f{display:flex;align-items:center;gap:12px;font-weight:800;font-size:36px;letter-spacing:-.035em}.f i{font-style:normal;margin-left:auto;font-weight:500;font-size:28px;letter-spacing:0;color:#5B5852}.dark .f i{color:#C9C5BD}'''

def footer(dark, right=''):
    c, fl = (DARK, CORAL) if dark else (LIGHT, '#D62B2B')
    return f'<div class="f">{svg(place(bird(c), "free"), None, 72)}<span>RideTracker<span style="color:{fl}">FL</span></span><i>{right}</i></div>'

def day_slide(day, rides, orgs, wx, kind='post', right='ridetrackerfl.com'):
    n = len(rides); roomy = kind == 'story'
    cap = 930 if roomy else 880
    row = min(236, cap // max(n, 1)); lg = min(150, row - 26); small = row < 150; big = row > 200
    rows = ''
    for r in rides:
        tm, _, ap = r['time'].partition(' ')
        place_ = r['venue'] + (f", {r['area']}" if r['area'] and r['area'] != 'Weston' and r['area'] not in r['venue'] else '')
        bits = 'Canceled' if r['canceled'] else ', '.join(x for x in (r['dist'], r['pace']) if x)
        rows += (f'<div class="r{" x" if r["canceled"] else ""}" style="height:{row}px;grid-template-columns:{lg}px {186 if small else 206}px 1fr;gap:{22 if small else 28}px">{logo(r["org"], orgs, lg)}'
                 f'<div class="t" style="font-size:{(50 if small else 56) if ap else 32}px">{tm if ap else r["time"]}<small>{ap}</small></div><div><div class="n" style="font-size:{(34 if small else 42 if big else 38) - (6 if len(r["name"]) > 27 else 0)}px">{esc(r["name"])}</div>'
                 f'<div class="m" style="font-size:{(27 if len(place_ + bits) < 40 else 24) if small else 32 if big else 30}px;margin-top:6px">{esc(place_)}{"<br>" if bits and not small else ". " if bits else ""}{esc(bits)}</div></div></div>')
    w = f'{wx[0]}° at {wx[3]}, {wx[1]}% rain, wind {wx[2]} mph' if wx else ''
    return (f'<section class="s {kind}"><h1 style="font-size:{112 if roomy else 100}px">{DAYS[day.weekday()]} rides</h1>'
            f'<div class="sub" style="font-size:36px;margin-top:14px">{day:%B} {day.day}{". " + w if w else ""}</div><div class="list">{rows}</div>'
            f'<div class="sub" style="font-size:27px;margin:18px 0 22px">Weekly rides can change. Check with the group before you roll out.</div>{footer(False, right)}</section>')

def hero(title, sub, kind='post', right='', size=132):
    top = 'padding-top:40px' if kind == 'post' else ''
    b = 760 if kind == 'post' else 1000
    return (f'<section class="s dark {kind}"><div style="position:absolute;right:-30px;bottom:0;line-height:0">{svg(place(bird(DARK), "icon"), None, b)}</div>'
            f'<div style="position:relative;{top}"><h1 style="font-size:{size}px">{title}</h1><div class="sub" style="font-size:44px;color:#F5F4F1;margin-top:30px">{sub}</div></div></section>')

def handles(rides, orgs):
    return {r['org']: ('@' + orgs[r['org']]['Instagram Handle'] if orgs.get(r['org'], {}).get('Instagram Handle') else r['org']) for r in rides}

def lines(rides, orgs):
    h = handles(rides, orgs)
    return '\n'.join(f"{r['time']}, {h[r['org']]}, {r['venue']}" + (f", {r['dist']}" if r['dist'] else '') + (' (CANCELED)' if r['canceled'] else '') for r in rides)

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--date'); ap.add_argument('--launch', action='store_true')
    ap.add_argument('--wx', help='JSON file {"YYYY-MM-DD":[temp,rain,wind]} to use instead of the live forecast')
    ap.add_argument('--out')
    a = ap.parse_args()
    day = date(2027, 1, 1) if a.launch else date.fromisoformat(a.date) if a.date else date.today() + timedelta(days=1)
    over = json.loads(Path(a.wx).read_text()) if a.wx else None
    records, orgs = load()
    out = Path(a.out) if a.out else ROOT / 'data/posts' / day.isoformat()
    out.mkdir(parents=True, exist_ok=True)
    def get(d):
        rs, left = rides_on(d, records)
        print(f'{d:%a %b %d}: {len(rs)} rides'); [print(f'  left out: {n} ({w})') for n, w in left]
        hour = min(9, max(5, rs[0]['min'] // 60)) if rs and rs[0]['min'] < 720 else 18
        if rs and rs[0]['min'] < 420 <= rs[-1]['min'] < 720: hour = 7
        w = weather(d, hour, over) if rs else None
        return rs, w and [*w[:3], f"{hour % 12 or 12} {'AM' if hour < 12 else 'PM'}"]
    tags = '#westonfl #groupride #southfloridacycling'
    if a.launch:
        sat, sun = day + timedelta(1), day + timedelta(2)
        # Jan 1 itself is read from the data, never assumed empty: the scan adds
        # records daily, so a New Year's Day ride can appear after this script was
        # written. An empty day gets the "sleep in" line; a ride gets listed.
        (rd, wd), (rs, ws), (ru, wu) = get(day), get(sat), get(sun)
        if rd:
            nye = (f"{len(rd)} ride{'s' if len(rd) != 1 else ''} listed for New Year's Day:\n\n{lines(rd, orgs)}\n\nThen:")
            story_sub = "Riding on New Year's Day,<br>then Saturday and Sunday."
            print(f'  {len(rd)} ride(s) on Jan 1 — a New Year\'s Day slide is included.')
        else:
            nye = "No group rides are listed for New Year's Day, so sleep in. The first rides of 2027:"
            story_sub = 'The first rides of 2027<br>are Saturday and Sunday.'
        # Day slides in running order. Jan 1 only earns a slide when something is
        # actually on, so an empty New Year's Day still gives the four-slide set.
        days = ([(day, rd, wd, "New Year's Day")] if rd else []) + [
            (sat, rs, ws, 'First rides of 2027'), (sun, ru, wu, 'First rides of 2027')]
        posts = ([hero('New year.<br>New kit.', 'RideTrackerFL has a new look.<br>Same job: every Weston<br>group ride, one page.', size=140)]
                 + [day_slide(d, r, orgs, w, right=lbl) for d, r, w, lbl in days]
                 + [hero('See you<br>out there', 'Every ride, updated daily.<br><b style="color:#fff">ridetrackerfl.com</b>')])
        stories = ([hero('New year.<br>New kit.', story_sub, 'story', size=150)]
                   + [day_slide(d, r, orgs, w, 'story') for d, r, w, _ in days])
        slides = {f'post_{i}': h for i, h in enumerate(posts, 1)}
        slides.update({f'story_{i}': h for i, h in enumerate(stories, 1)})
        cap = (f"New year, new kit: RideTrackerFL has a new look for Weston's group rides.\n\n{nye}\n\n"
               f"Saturday, Jan 2\n{lines(rs, orgs)}\n\nSunday, Jan 3\n{lines(ru, orgs)}\n\nIt's a holiday weekend, so check with the group before you set the alarm.\n\nLive ride list: link in bio.\n\n{tags}\n")
    else:
        rs, w = get(day)
        if not rs: print('No rides listed, so nothing was made.'); return
        slides = {'post': day_slide(day, rs, orgs, w), 'story': day_slide(day, rs, orgs, w, 'story')}
        n = sum(not r['canceled'] for r in rs)
        cap = (f"{n} group ride{'s' if n != 1 else ''} around Weston this {DAYS[day.weekday()]}, {day:%B} {day.day}.\n\n{lines(rs, orgs)}\n\n"
               + (f"Forecast at {w[3]}: {w[0]}°, {w[1]}% rain, wind {w[2]} mph.\n\n" if w else '') + f"Check with the group before you roll out.\n\nLive ride list: link in bio.\n\n{tags}\n")
    with sync_playwright() as p:
        b = p.chromium.launch(executable_path=CHROME, args=['--no-sandbox'])
        g = b.new_page(viewport={'width': 1080, 'height': 1920})
        for name, h in slides.items():
            g.set_content(f'<meta charset="utf-8"><link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;700;800&display=swap" rel="stylesheet"><style>{CSS}</style>{h}')
            g.evaluate('document.fonts.ready'); el = g.locator('.s')
            over_ = el.evaluate('''e=>{const o=[];if(e.scrollHeight>e.clientHeight+1)o.push('slide too tall');
              e.querySelectorAll('.r').forEach(r=>{for(const c of r.children)if(c.scrollHeight>r.clientHeight+1||c.scrollWidth>c.clientWidth+1)o.push(c.textContent.slice(0,40))});return o}''')
            if over_ and 'dark' not in h[:40]: print(f'  ! {name}: text does not fit: {over_}')
            el.screenshot(path=str(out / f'{name}.png'))
        b.close()
    (out / 'caption.txt').write_text(cap)
    print(f'Saved to {out}\n\n{cap}')

if __name__ == '__main__':
    main()
