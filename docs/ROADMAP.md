# RideTrackerFL Roadmap

_Last updated: 2026-12-30_

## Where things stand

- **Site** (ridetrackerfl.com, Netlify) is live and healthy: 28 rides, 20 organizers.
  `super-tanuki-783b85.netlify.app` serves the same site and is the one to test
  from the home network, whose filter blocks the apex domain.
- **Laptop sync** runs `scripts/run_sync.sh` from cron hourly, 5 AM–10 PM, while the
  Mac is awake. Since 2026-12-24 it runs from a dedicated clone at
  `~/ridetrackerfl-sync`, not from the working folder, so it can never commit or revert
  anything anyone is editing (2b5cf4d). It pushes `public/rides.json` only when ride
  data actually changes (e4389aa), and makes about one Airtable request per run
  (86c7008). The Airtable free
  plan allows about 1,000 requests a month, and the 15-minute sync hit that limit on
  2026-11-15.
- **Daily cloud scan**: ECS Fargate in us-east-2, scheduled 10:00 ET. Since the
  `github-token` secret went live (Oct 17), the scan also publishes `rides.json` to the
  site itself. Until 2026-12-25 that only happened on a scan that found ride posts — a
  quiet day published nothing, so with the Mac asleep an Airtable edit did not reach the
  site that day. Fixed the same day; it now publishes on both paths. Runs the `:latest`
  image in ECR `ridetrackerfl`. Sends a detailed email report (NEW / CHECK / REJECTED /
  RE-CONFIRMED, with Airtable links) through SNS, and the no-posts email now carries the
  site-sync result too.
- **Story limits**: omg_cycling and teamgaliz are at 60 slides; alexbicycles,
  teamrecoveryweston and mbo_tencycling at 40; all others at 24 (`config/accounts.json`).

## Recently done (Nov 2026)

- Detailed per-run email report (ec34dc2), deployed to AWS 2026-11-06.
- Netlify credit burn fixed: 271 of 335 deploys this cycle changed nothing except
  `generated_at`. Usage was at 75% of 3,000 credits; the cycle resets Nov 18.
- Slide limits raised for three accounts (6dff720).
- Data fixes: 5K run and the OMG ride in Colombia hidden, the Nov 5
  Team Recovery × GRIT ride fixed, and the Weston Flyers Thanksgiving ride's
  Instagram link corrected.

## Recently done (Dec 2026)

- **Rebrand on branch `brand/flamingo`**, 2026-12-30. New flamingo mark on the site header,
  privacy page, favicon, all icons, link preview and manifest. The 1024 px store icon and
  separate maskable icons are done. Service worker cache is v9 so returning visitors get the
  new icons. **To go live January 1, 2027, on Sergio's OK**: merge to `main` and push (one deploy).
  Rules are in `docs/BRAND.md`. `scripts/make_post.py` builds the daily Instagram post, story and
  caption with the groups' real logo files. Not touched: `pipeline/`, `config/`, so no image rebuild.
  **Reviewed 2026-12-30** against a local serve of the merged result: v8→v9 upgrade, offline load
  and rollback all tested in a browser; `rides_on()` compared with `buildItems()` across 15 dates
  with no unexplained divergence; merge into `origin/main` conflict-free with `rides.json` keeping
  main's version. Five fixes came out of it — precache with `cache: 'reload'` (c6de79a), versioned
  icon URLs (b3a1ebf), a data-driven New Year's Day line (53de6be), the full mark on the privacy
  page (cfd5e67) and the python3.12 docs (51980ae). Still open before Jan 2: where the scheduled
  task that runs `make_post.py` executes — it needs python3.12 with playwright and pillow plus
  Google Chrome, and falls back to a possibly-absent bundled Chromium if Chrome is not at the
  macOS path.
- **MBO Sunday Ride shows area "Weston"** on the site but starts at the MBO store in Miami
  (1100 SW 2nd Ave). Still to fix. The post script leaves it out.
- **A quiet scan now publishes too**, 2026-12-25. The 10:00 scan found 0 ride posts
  (Christmas Day) and returned at `if not ride_candidates:` — before Phase 6 — so it
  published nothing and sent a "no new rides" email that said nothing about the site.
  With the Mac asleep that means a hand edit in Airtable does not reach the site until
  the next laptop sync. Phase 6 is now one helper, `_sync_site_to_github()`, called on
  both ways out of a scan, and the no-posts email carries the sync result and says
  SITE SYNC FAILED in its subject when it did not work. Dry runs still publish nothing,
  by two different routes: a quiet dry run reaches the helper and skips, a dry run with
  posts returns after Phase 3. A scrape the health check rejects still cannot publish —
  it `sys.exit()`s in Phase 1, and `SystemExit` passes straight through Phase 6's
  `except Exception`. Skip Dates remained unproven in the cloud through all of this;
  tomorrow's scan is the first that can prove it.
- **The cloud scan was dropping Skip Dates, and the image was rebuilt**, 2026-12-24.
  The ECR `:latest` image was built 2026-12-21 11:26, about 3h40m *before* 4fa7e08 added
  "Skip Dates" to `RIDE_FIELDS`, so the scan's Phase 6 regenerated `rides.json` without
  the field: 07c5382 stripped the skip from recHtSoEzNTxyHQBY and recEh12UqKHT2y0Lb, and
  the 11:00 laptop sync (6afc24a) put them back. Airtable was never touched — only the
  published file, for 48 minutes. Confirmed by inspecting the deployed image, not just by
  timestamps. Rebuilt and pushed from 5792e5e; new digest `sha256:77de539e…`, old one
  `sha256:4bc8be7d…`. The old image is kept locally as
  `ridetrackerfl:rollback-20261221-1126`, because ECR keeps only 2 images and the old
  digest will be expired. **Rolling back to it brings this bug back** — it is the image
  that drops `Skip Dates`, so a cancelled ride reappears on the site at the next scan.
  Nothing has to be re-entered if that happens: `Skip Dates` lives in Airtable and is
  only missing from what the old image *generates*, so the next `run_sync.sh` puts the
  field back. That is exactly what happened on 2026-12-24 — the 11:00 laptop sync
  repaired it within the hour, unprompted.
- **Scan report no longer claims a site sync that did not happen** (5792e5e). Phase 6
  discarded `git_push()`'s return value and reported "ok" regardless. See the hourly-sync
  entry below for where the three return values came from.
- **The hourly sync can no longer commit anything it does not own** (2b5cf4d), 2026-12-24.
  It used to commit whatever sat in the index, so it could publish another session's
  staged files or revert code pushed from elsewhere. Both were reproduced in a throwaway
  repo; neither had ever happened in 900 sync commits. Three changes: the sync commit
  carries an explicit pathspec (`public/rides.json`, `public/organizers/`); the job runs
  from `~/ridetrackerfl-sync`, a clone nobody edits, which resets to `origin/main` at the
  start of each run while its tree is still clean (`scripts/run_sync.sh`, crontab swapped
  the same morning); and being behind at push time now skips that push instead of soft-
  resetting onto it, so `git_push()` returns `"pushed"` / `"nochange"` / `"blocked"`.
  The working folder is no longer touched by the sync at all.
- **Linking fix (29999db) confirmed in production**: Dec 1 (MBO Christmas Ride), Dec 5
  (The Ranch Ride) and Dec 9 (MBO Christmas Social Ride) were each created as their own
  record, with no wrong links.
- **[SUPERSEDED] Friday Recovery Ride (recNVXs6XqsKevcQK) removed from the site**, 2026-12-10.
  It had been live since Dec 8. Two things kept reviving it: the scan resets Status to
  `confirmed` on every sighting, and the laptop sync's auto-restore matched an expired OMG
  Friday special. Fixed with a NO AUTO-RESTORE note plus Status hidden / Display off.
- **MBO Girls Ride – Stronger Together (recmaYHKKI6Cw9yEo)** restored to May 23 / `past`.
  An old state-DB entry linked to it kept absorbing MBO Saturday 6:30 sightings (dates
  went May 23 → Nov 7 → Dec 19). That entry (ride_id 9ea49ec8) now links to the real
  MBO Christmas Ride record, recT5veSUL9DbqemQ. Previous S3 version for rollback:
  `5arqIlcBXVyvxQfEPQ_8EKOFMP3WaqvV`.
- **MBO Ride Friday (rec1n94BxKg0cQOBl) removed**, 2026-12-10. It was a one-off Black
  Friday story ("MBO RIDE TOMORROW 6:15 AM") filed as a weekly ride. Hidden, Display off,
  NO AUTO-RESTORE.
- **Saturday Palomos 2.0 (recwsRk8IafsKiFac) set to 7:00 AM for Sat Dec 12 only**, because
  of the cold. Reverted 2026-12-14: back to 6:30 AM, date Dec 19, original notes line
  restored, TEMPORARY internal note removed.
- **Duplicate "Halloween Ride presented by Shokz" (recsWSRh3S7w3fiud) hidden**, 2026-12-12.
  The Dec 12 scan saved OMG's Palomos 7:00 AM story as a new record, with a stale
  Halloween title and the wrong organizer (Alex's). Root cause not yet investigated; likely
  a match to an old state-DB entry whose longer title won in `_merge_rides`, then a new
  record was created because the entry had no live Airtable link.
- **The Ranch Ride Experience – Year End Edition (rec8YYjpvZnZfiDvL) removed** at Sergio's
  request, 2026-12-12. Hidden, Display off, NO AUTO-RESTORE. Check in the next scan that it
  did not come back (scan sightings reset Status to `confirmed`).
- **MBO Christmas Social Ride, Sun Dec 20 (recAZb7vUaCLGeWWL) flagged as Orlando**,
  2026-12-12. Kept on the site. Location is now "McCoy Community Park, Orlando, FL" and the
  public note starts with "⚠️ OUT OF AREA". The scan does not overwrite Location or Notes.
  The Dec 13 scan created a duplicate of it (recuQO0QmjgXn34wD), hidden 2026-12-14.

- **GitHub token rotated**, 2026-12-21. The PAT that expired 2026-12-19
  (`RidetrackerFL-Push-Long`) turned out to be unused — laptop and cloud were both on a
  healthy token the whole time. Rotated anyway; the new one is in `config/secrets.env`
  and SSM `/ridetrackerfl/github-token`, verified by fingerprint in both. Note: a bare
  `git push` fails unless `config/secrets.env` is sourced first, because the repo's
  credential helper reads `$GITHUB_TOKEN` from the environment. See the Security section.
- **Team Galiz Christmas Holiday Ride added by hand (reciKdxfDrTKzm3j8)**, 2026-12-21.
  The @teamgaliz story flyer gave day, place and distance but no time, so the scan
  rejected it outright. 7:00 AM confirmed by Sergio. This is what prompted the TBA
  change below.
- **Rides with no start time are now saved as TBA (af9ce60)**, 2026-12-21, deployed to
  ECR the same day. `start_time` was a hard requirement and the biggest single
  rejection cause; such rides are now saved, flagged `needs_review` in Airtable, and
  listed under NO START TIME in the report.
- **@teamgaliz added to the scan (69225d4)**, 2026-12-17. Team Galiz was an Active organizer
  in Airtable (recjydED9HXzc7H6Q) and showed in the site's organizer list, but the handle was
  never in `config/accounts.json`, so its stories were never scanned. Started at 60 slides
  rather than the 24 default, since its posting volume is unmeasured. Image built and pushed
  to ECR `:latest` the same morning (digest `sha256:ff57aa24`), in time for the 10:00 ET run.
  The previous `:latest` was from Nov 20, but no `pipeline/` code changed in between, so this
  push shipped only the config change.

## Working notes (things easy to get wrong)

- **Notes are public.** The site shows everything in Notes before the first `---` line, and
  parses Address / Pace / Distance from that part. Internal notes go after a `---`.
- **To keep a ride off the site**: Status hidden + Display on Site off + "NO AUTO-RESTORE"
  in Notes. Without the marker, the laptop sync's auto-restore can bring back a hidden weekly
  ride when an expired special shares its (Organizer, Day of Week). The scan can also revive
  hidden records (see backlog). "SUPERSEDED" is not a marker.
- **There is no out-of-area badge** on the site; the public note is the flag.
- **After any Airtable edit**, run the laptop sync so the site updates right away:
  `/bin/bash ~/ridetrackerfl-sync/scripts/run_sync.sh --org-cache-hours 12`
  Always through that script, never `python3.12 -m pipeline.sync_to_site` by hand from
  this folder: the script loads the token, resets the sync clone to `origin/main` while
  its tree is still clean, and publishes from a clone nobody edits. A manual run that
  skips it gets no reset and silently does nothing whenever the clone is behind.
- **Weather on weekly ride cards** can be from an older date; only rides whose Ride Date is
  the coming day have a current forecast.
- **AWS sign-in** expires every 1–2 days; run `aws login` before checking scan logs or spend.
- **State DB edits**: the state bucket is `ridetrackerfl-state-<account-id>` —
  `aws sts get-caller-identity --query Account --output text` gives the suffix.
  The object is `state/rides_database.json`, versioned; note the previous version
  ID before editing, for rollback.

## Critical path: Android and iOS apps

**The native capability is now built** (e983bde, 2026-12-18): save a ride, a "My Rides"
view, and OS-scheduled ride reminders via Capacitor LocalNotifications, with a 15/30/60/120
minute lead time. This is what answers App Store guideline 4.2.2, which names "web
clippings, content aggregators, or a collection of links" — RideTrackerFL is an aggregator,
so a wrapper with no native feature is the textbook rejection. Reminders are local-only:
no server, no APNs, no device tokens, and they fire offline. On the web the plugin is
absent and the panel says reminders are delivered by the app.

Still to build: developer accounts, the Capacitor/TWA shells and store assets.

1. **Open the Google Play developer account** ($25, plus identity verification). *Owner: Sergio.* Longest wait.
2. ~~**Privacy policy page** on the site~~ — done 2026-12-21 (68e508d), live at
   `/privacy`. Required by both stores because GA4 is live. Sergio still needs to
   read it before either store listing cites it.
3. **Store assets**:
   - ~~1024×1024 icon~~ and ~~maskable icon crop check~~: done 2026-12-30 on `brand/flamingo`.
   - `manifest.json` screenshots.
   - `.well-known/assetlinks.json`.

   *Owner: Claude.*
4. **Android TWA build** (Bubblewrap), uploaded to closed testing.
5. **12 testers opted in for 14 consecutive days.** This is Google's rule for new personal accounts. The clock starts at the closed-test upload. Recruit ride organizers and regulars early, because it overlaps Thanksgiving.
6. **Apply for Play production access**, then launch. Target: first or second week of December.

**iOS** runs alongside Android, off the critical path:
- Apple Developer account: $99/yr, 1–2 days to verify.
- Capacitor shell.
- ~~**Ride-reminder notifications.**~~ Built 2026-12-18 in the web layer (e983bde); it needs
  the Capacitor shell plus `@capacitor/local-notifications` to actually fire. Remote push
  (new or cancelled rides, pushed from the daily scan) was deliberately deferred to after
  launch — it needs APNs, a token store and a send path, and local reminders clear 4.2 on
  their own.
- Budget for one rejection. Target: mid-to-late December.

**Open decision:** Android first (recommended), or both in parallel?

### Dec 21 — per-date skips for recurring rides

OMG Cycling's weekly Friday Recovery Ride was showing on Christmas Day. There
was no way to drop one occurrence of a recurring ride: `Status: hidden` removes
every Friday, and the frontend always re-anchors a weekly ride into the current
7-day window, so moving `Ride Date` forward does nothing.

Added a `Skip Dates` field on the Rides table (`fld1F6MElpgqcqTYz`,
comma-separated `YYYY-MM-DD`), exported via `RIDE_FIELDS`, honoured in
`buildItems()`. A weekly ride rolls forward 7 days at a time to its next clear
date (capped at 54 hops); a one-off drops out. Past dates can never match a
computed date, so entries expire by themselves — nothing to restore, which is
why this does not need the `NO AUTO-RESTORE` convention.

Dec 25 2026 is set on the Friday Recovery Ride; it now lists as Jan 1 2027.
**Jan 1 is also a Friday** — add `2027-01-01` to the same field if that ride
isn't running on New Year's Day either.

## Rolling back the 2027 rebrand

Agreed 2026-12-31, before the launch. If the flamingo has to come off the site:

```bash
cd ~/ridetrackerfl
git fetch && git pull --ff-only
git revert -m 1 <the rebrand merge commit>   # -m 1 keeps main's side
source config/secrets.env                    # a bare push fails without it
git push                                     # second deploy, another 15 credits
```

- **Use `git revert`, not Netlify's Publish/rollback button.** Rolling back in Netlify
  leaves `main` unchanged, so the next hourly ride sync pushes straight over the top of
  it and the rebrand returns within the hour. The repo is the source of truth here.
- **Visitors recover on their first visit after the revert.** Browsers bypass the HTTP
  cache when checking for a new service worker, and Netlify sends an ETag with no
  `Last-Modified`, so the reverted `service-worker.js` is always fetched fresh. Tested
  both directions in one browser profile on 2026-12-30: v8→v9 and v9→v8 each switched
  on visit 1, with the superseded caches deleted.
- An open tab keeps the old version until it reloads, and an **installed PWA keeps the
  home-screen icon the OS captured at install time** — that neither reverts on rollback
  nor updates at launch without a reinstall.
- **Any relaunch after a rollback must use cache `v10`.** Going back to `v9` would leave
  anyone still holding a `v9` cache on the old assets, because the activate handler only
  deletes caches whose name differs from the current one.

## Security

Risk items are kept off the repo, because the repo is public and the site serves it.
They live on Sergio's Mac at `~/ridetrackerfl-private/SECURITY.md` — four accepted
trade-offs from the 2026-12-21 token rotation, to revisit together rather than one at
a time. A chat without the laptop folder cannot read it; ask Sergio to paste it.

## Costs (as of 2026-11-16)

Tracked in Airtable, in the **Costs** table of the RideTrackerFL base. Update it whenever a plan changes.

| Service | Per month | Notes |
|---|---|---|
| Airtable Team | $24 | Upgraded from Free on Nov 15 after the API request limit was hit. Next charge about Dec 15 (estimated) |
| Netlify Pro | $20 | 3,000 credits/month; 15 credits per deploy. Cycle resets on the 18th |
| Claude Pro | $20 | Dev sessions |
| ChatGPT Plus | $20 | Image creation. Price is the list rate, not yet checked against a receipt |
| Claude API (scanning) | ~$10 | Usage-based, prepaid credits |
| Google Workspace | $9 | hello@ridetrackerfl.com |
| Domain | ~$1.67 | ridetrackerfl.com; renews Mar 24 2027 |
| AWS | $0 | About $0.50/month, covered by free-plan credits ($99.35 left). Plan ends Mar 13 2027 |
| **Total** | **≈ $105** | **≈ $1,260/year** |

Savings to revisit:
- **Airtable.** Downgrading to Free after a month of watching request usage saves $288/year. It needs Ride History archived to stay under 1,000 records per base.
- **AWS.** Decide on the paid plan before Mar 13 2027.

## Backlog

- **Dedup misses the same ride posted under two organizers** (high priority, seen live
  2026-12-31). The scan created "New Year's Day Ride" under Alex's Bicycle Pro Shop
  (`reco5JAd90TyUFng2`) a day after "Weston Flyers New Year's Day Ride"
  (`recGVk7WOzAXGQvTO`) already existed: same 8:00 AM Jan 1 start at the same shop, same
  45-50 mi at 23-25 mph, differing only in the Organizer field. The identity key is
  organizer + date + time, so nothing matched and the site showed one ride twice on the
  day of the rebrand launch. Hidden by hand. Fix: match on date + time + place as well,
  so a repost under a different handle folds into the existing record. Note this is a
  *different* cause from the leading-zero time bug below; both produce duplicates.
- **"Week of Month" is ignored by both the site and the posts** (from the 2026-12-30
  `brand/flamingo` review). The Airtable field exists and is documented as "1st + Sunday
  = the first Sunday of every month", but it is not in `RIDE_FIELDS`, so it never reaches
  `rides.json`, and neither `buildItems()` in `index.html` nor `rides_on()` in
  `scripts/make_post.py` looks at it. A monthly ride marked this way shows up *every week*
  in both places. Nothing is wrong today: one record has it set (`recPgzuohyW20lXb6`,
  Alligators Group "B", "1st") and it is `past`. Fix is three parts — export the field,
  honour it in both calculators — so do it with the shared-calculation item below.
- **One shared ride-date calculation.** `buildItems()` and `rides_on()` independently
  decide which rides fall on a day: weekly re-anchoring, Skip Dates roll-forward, past
  and hidden filtering, duplicate resolution. They were compared across 15 dates on
  2026-12-30 and agreed on every one, with the only differences being the post script's
  deliberate exclusions (runs, out-of-area). But three divergences exist in the code and
  are simply not triggered by current data: the site honours `Ride Date` when it falls
  inside the 7-day window while the post script always uses `Day of Week`; the site breaks
  duplicate ties on lowest record id while the post script keeps the first one it sees;
  and "Week of Month" above. With `make_post.py` due to run unattended daily, these should
  become one implementation rather than two that happen to agree.
- **Group logos are cached until a cache-name bump.** `public/organizers/thumbs/*.webp`
  are served cache-first by the service worker's runtime cache, so a logo replaced in
  Airtable keeps showing the old image for anyone who has already loaded it, until
  `CACHE_NAME` changes. Confirmed on 2026-12-30: the thumbs sit in `ridetrackerfl-runtime-v*`
  after a normal visit. Either version the thumb filenames or move them to network-first.
- **Redraw the small mark** (`small()` in `scripts/brand_marks.py`, shipped as
  `brand/flamingo-small.svg`). It drops the glint and renders the glasses as a cut-out in
  the background colour, so on a dark tile the glasses vanish and the mark loses its read
  at 32px — the reason the privacy page moved to the full mark (cfd5e67). `BRAND.md` still
  says 48px and under should use the small variant, which nothing now does; fix the mark,
  then the guide.
- **Data cleanup**:
  1. ~~Clear `airtable_record_id` only on a 404~~ — done 2026-11-20 (29999db).
  2. ~~Re-link the S3 state DB~~ — done 2026-11-20: Iker entries re-pointed, 13 wrong
     links on past one-offs cleared, 2 dead IDs re-linked. About 70 dead IDs on old
     entries were left alone; they repair themselves when a post is seen again. Root
     cause fixed too: new posts no longer link by (organizer, weekday, time) to one-off
     or RETIRED records, and rides with a past date are never created.
  3. ~~Airtable touch-ups~~ — done 2026-11-24. NO AUTO-RESTORE was already on the 3 paused
     5am Pull Club records and S.L.A.B. Pimpin (added 2026-11-22). Ride Types filled in
     (Weston Flyers Tuesday and Specialized Coconut Grove Sunday → weekly; Coach Peter
     Aldridge Charity Ride → special_event). Shell record recES0YkEq1lBggMM set to hidden.
  4. The hidden "Ride for Team USA" record (recSvTJiQEk45M4gD) had its date overwritten
     to Nov 21 by the bad linking. Restore it if the record is kept for history.
- **Scan updates revive hidden records** (high priority): `push_updated_rides` writes
  `status` (airtable_writer.py:587), so any sighting un-hides a record that was hidden
  by hand. Fix: never change Status on a record that is hidden or past. This also covers
  the MBO Christmas entry after Dec 19, when the next MBO Saturday 6:30 flyer could
  match it and revive the past Christmas record.
- ~~**Cloud scan can report a sync that never happened**~~ — done 2026-12-24 (5792e5e),
  live in the cloud the same day. Phase 6 discarded `git_push()`'s return value and set
  `site_sync_status = "ok"` whatever happened. It now maps `"pushed"` / `"nochange"` to
  ok and anything else, `"blocked"` included, to a reported failure.
- ~~**Friday Recovery Ride time (OMG)**~~ — done 2026-12-10. OMG is back at 6:00 AM
  (confirmed by Sergio). Live record recEh12UqKHT2y0Lb set to 6:00 AM / Dec 11, and the
  state-DB entry 8d4ed29d re-linked to it from the SUPERSEDED record. Previous S3 version
  for rollback: `EmmmEU3ztLxisel.7eYRbgwuYFOWLkkm`.
- **Dedup misses leading-zero times** (high priority): `_normalize_key` turns "07:30 AM" into
  "0730 am" and "7:30 AM" into "730 am", so the identity and recurring keys in
  `deduplicator.py` don't match the same ride when one post writes the zero. Likely cause of
  the Dec 13 duplicate "Social Ride - Orlando Florida" (recuQO0QmjgXn34wD, hidden 2026-12-14;
  the real record is recAZb7vUaCLGeWWL). Fix: normalize times with `_normalize_time` from
  airtable_writer before building keys.
- **Scan titles from stale entries**: the Dec 12 "Halloween Ride" duplicate (see above).
  Find which state-DB entry the Palomos story matched and why a new record was created.
- **No-op Netlify deploys after each scan**: the scan and the laptop sync write
  `rides.json` with different field order and number formats (5.0 vs 5), so the first
  laptop sync after a scan pushes a commit with no real change (seen 2026-12-12 11:00).
  Each costs 15 Netlify credits. Fix: compare parsed data, or serialize the same way.
- **Stale state-DB entries**: an FP Bike Shop ride ("Weston Cyclists Get Active", ride_id
  53fa06e0) is filed under MBO Ten Cycling with a dead Airtable link, so it shows up in
  report "moved or retimed?" warnings.
- **Specialized Coconut Grove Sunday Ride** shows in every sync's "hidden weekly ride"
  warning. Add NO AUTO-RESTORE if it is hidden on purpose.
- **Classifier**: one-off events (e.g. Play Like Iker) are sometimes typed `weekly_ride`,
  which lets the dedup step merge them into recurring rides. Worth tightening.
- **Thirsty Thursday (MBO Ten Cycling)** starts at MBO Brickell, in Miami. Hide it or keep it?
- **Logos on the "Coming up" event cards**: optional; the cards currently show no logos.
- **Runs**: tracked but hidden today; the plan is to add them to the site later.
- **Auto-hiding runs and out-of-area rides**: undecided.
