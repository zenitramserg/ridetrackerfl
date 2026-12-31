# RideTrackerFL brand guide

Chosen 2026-12-30. In use from January 1, 2027.

## The mark

A flamingo in a road helmet and cycling glasses. The helmet and glasses are the brand. If
RideTrackerFL grows to other states, the animal can change and the kit stays.

| Use | File |
|---|---|
| On black or dark | `brand/flamingo-on-dark.svg` |
| On white or cream | `brand/flamingo-on-light.svg` |
| App icon, 1024 px for the stores | `icons/icon-1024x1024.png` |
| 48 px and under | `brand/flamingo-small.svg` (bigger head, no strap or glint) |
| One color: stamps, embroidery, laser | `brand/flamingo-one-colour-black.svg`, `-white.svg` |

Don't redraw it, tilt it, recolor it, or ask an AI image tool to make it. Always place the file.

## Name and colors

Write **RideTrackerFL**, no spaces. "FL" is coral on dark, red on light.

| Color | Hex | Use |
|---|---|---|
| Night | `#0E0E0E` | Icon, covers, site header |
| Coral | `#FF5B50` | The bird, "FL" on dark. Never for small text on cream |
| Red | `#D62B2B` | Buttons, "FL" on light |
| Deep red | `#B01F1F` | Ride times on cream |
| Cream | `#F5F4F1` | Ride list background |
| Ink | `#141414` | Text |

Type is Inter: 800 for headlines and times, 700 for ride names, 400 to 500 for details.

## Posts

`python3.12 scripts/make_post.py` makes tomorrow's post (1080x1350), story (1080x1920) and caption
from `public/rides.json`. `--date YYYY-MM-DD` picks another day.

- Group logos are the original files in `public/organizers`. Never redraw them.
- It leaves out runs, skipped dates, and rides that start in Miami or Orlando, and prints what it left out.
- Read the ride list before posting. A ride marked "confirmed" may not have been posted this week.

## Changing the mark

Edit `scripts/brand_marks.py`, then run `python3.12 scripts/build_brand.py`. It rebuilds every file.
(`python3.12`, not `python3`: playwright and pillow are installed for 3.12 only.)
Bump `CACHE_NAME` in `service-worker.js` too, or returning visitors keep the old icons.
