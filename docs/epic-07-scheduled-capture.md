# Epic 7 — Scheduled live capture

## Goal

Capture live data every day without a server, publish what was captured and how
clean it was, and notice when publishing stops. This is **scheduled daily
capture** on GitHub's hosted runners, not continuous operation: part of each day
is recorded, and the published history states how large that part was.

## How it works

```mermaid
flowchart LR
    S[schedule 23:47 UTC<br/>or manual run] --> R[resolve]
    R --> C1[capture-1] --> C2[capture-2] --> C3[capture-3] --> C4[capture-4]
    C1 & C2 & C3 & C4 -->|segment artifacts| M[publish: merge segments]
    M --> D[QA, sample, history]
    D -->|one commit| B[(published branch)]
    B --> P[Pages site]
    P --> F[freshness check 07:41 UTC]
```

### Segments

One run of `.github/workflows/capture.yml` records one UTC day in one to four
jobs, `capture-1` to `capture-4`, each started when the previous one ends. Each
runs `scripts/capture_segment.py`, which runs `tickvault ingest` for Coinbase,
Kraken and Bitfinex, `BTC-USD` and `ETH-USD`, and writes a `meta.json` with the
start and end time and the message and byte counts per venue.

- The scheduled run starts at 23:47 UTC and records the next day. Segment 1
  waits for 00:00; later segments start recording as soon as their job starts.
- A segment records for at most 345 minutes counted from its script's start, so
  that it ends before GitHub's six-hour job limit, and never past 23:59:30 UTC.
  It also stops early if its data root grows past 4 GiB.
- A failed segment does not stop the next one. A silent venue is a warning; a
  segment in which every venue is silent fails.
- Each job uploads its data as an artifact, `segment-<k>`, kept for 3 days.

### Hand-off gaps

Nothing records between the end of one segment and the start of the next. That
time is not filled in or hidden: it counts against the day's captured share.

### Merge and publish

The `publish` job runs when at least one segment uploaded an artifact.
`scripts/merge_segments.py` joins the segments into one data root, refusing
segments of different dates or two files that share a path and differ.
`scripts/publish_daily.py` then compacts the day, runs QA and builds the sample,
report and history ([Epic 8](epic-08-public-sample.md)).

### The `published` branch and the site

The published tree (`latest.json`, `history.json`, `reports/`, `samples/`) is one
commit, `data: <date>`, on the orphan `published` branch. The job reads the
previous commit first, so the history carries over, and
`scripts/push_site_data.sh` replaces it only if the branch has not moved since.
It then starts `pages.yml`, which builds the site with
`scripts/build_qa_site.py`: the latest day, a 30-day history with each venue's
share of the day, the daily reports and the sample downloads.

`history.json` gives two shares per venue: `uptime` is the fraction of the
captured minutes in which the venue sent at least one message, and `day_share`
is the same minutes over all 1,440 minutes of the day.

### Freshness check

`freshness.yml` runs daily at 07:41 UTC. It fails when the site's `latest.json`
is more than 36 hours old, reports unexplained anomalies or has a non-zero
`exit_code`. A failed scheduled run is GitHub's own notification to the owner,
subject to their notification settings.

## Measured numbers

The first two scheduled days, one full-length segment each, on
`ubuntu-24.04-arm`:

| What | 2026-12-23 | 2026-12-24 |
|---|---|---|
| Run | [51239610209](https://github.com/broiisapro/tickvault/actions/runs/51239610209) | [51502722620](https://github.com/broiisapro/tickvault/actions/runs/51502722620) |
| Started (scheduled for 23:47 UTC the day before) | 03:39 UTC | 03:42 UTC |
| Captured | 346 minutes, 24.0% of the day | 346 minutes, 24.0% of the day |
| Messages counted by QA | 7,654,271 | 7,462,193 |
| Coinbase / Kraken / Bitfinex | 803,465 / 4,784,369 / 2,066,437 | 785,008 / 4,609,804 / 2,067,381 |
| Reconnects, each followed by a resync | 7 | 5 |
| Unexplained anomalies | 0 | 0 |
| `publish` job | 3 min 5 s | 2 min 51 s |

The short manual runs of 2026-12-22 that came before them:

| What | Value | Run |
|---|---|---|
| Venue messages in one 5-minute segment | Coinbase 13,062; Kraken 92,729; Bitfinex 38,389 | [51116675044](https://github.com/broiisapro/tickvault/actions/runs/51116675044) |
| Data root size after that segment | 12,809,300 bytes (12.2 MiB) | same |
| Extrapolated to six hours (×72) | about 922 MB, 10.4 million messages | same |
| Hand-off gap between two 5-minute segments | 20.3 s | [51118397542](https://github.com/broiisapro/tickvault/actions/runs/51118397542) |
| Venue messages in two 10-minute segments | 273,736 and 318,497 | [51120455993](https://github.com/broiisapro/tickvault/actions/runs/51120455993) |
| Peak disk added while publishing those two segments | 60 MiB (40,269 MiB used, 40,209 MiB before the merge) | same |
| Duration of that `publish` job | 2 min 27 s | same |
| Venue messages in a published run of two 10-minute segments | 263,417 and 256,794 | [51125759823](https://github.com/broiisapro/tickvault/actions/runs/51125759823) |
| Site-data size after that first published day | 10,205,297 bytes | same |

The last of those runs pushed one commit to `published`, the Pages build
followed, and `tickvault verify` against the live sample manifest reported 9/9
files ok.

To size a full day, the five-minute probe was repeated 69 times (5 h 45 min,
845 MB) and published on a Mac, not on a runner: `publish_daily.py` took 90 s
with a 4.5 GB memory peak (2.1 GB for one hour of data, 3.3 GB for three). The
runners have 16 GB.

Most of that growth came from the QA queries, which now read one venue at a
time. On a synthetic 23-hour day (205 million rows, three venues, tiled from the
recorded fixtures) QA peaked at 4.6 GB in 83 s on a 2-core Linux machine with
8 GB, where the earlier query ran out of memory. Compaction works hour by hour
and stayed at 2.7 GB.

The gap covers closing the files, uploading the artifact and starting the next
job. A full segment uploads far more, and a busy runner queue adds waiting time,
so expect longer gaps on real days.

## Key decisions and reasoning

- **Scheduled jobs, no server.** Free hosted runners need no account elsewhere,
  no machine to maintain and no stored secret. What that gives up: continuous
  capture, a punctual start, and raw data older than the three-day artifacts.
- **One to four segments, one by default.** GitHub ends a job after six hours.
  Four segments cover about 23 hours, but GitHub's Actions terms forbid use that
  burdens its servers out of proportion, and near-continuous capture is closer
  to that line than one run a day. The owner chooses the number.
- **Back to back, not fixed six-hour windows.** With fixed windows each hand-off
  would have cost the rest of the window.
- **Off until switched on.** The schedule does nothing unless the repository
  variable `TICKVAULT_LIVE` is `on`.
- **The workflow's own token.** Only the `publish` job may write. A push made
  with that token starts no other workflow, so the job starts `pages.yml` itself.

## Operating it

Start a run by hand. `minutes` makes a short probe; without `publish=true`
nothing is pushed and the result is the `site-data` artifact:

```bash
gh workflow run capture.yml -f segments=2 -f minutes=10
gh workflow run capture.yml -f segments=1 -f publish=true   # record and publish
gh run list --workflow capture.yml -L 5
```

Publishing replaces that date's entry, so a short probe with `publish=true`
overwrites a full day that was already published for the same date.

Repository variables (owner only):

```bash
gh variable set TICKVAULT_SEGMENTS --body 2   # segments per scheduled day, 1 to 4
gh variable set TICKVAULT_LIVE --body on      # scheduled capture and freshness check
gh variable set TICKVAULT_LIVE --body off     # pause both
```

The publish step also needs `TICKVAULT_PUBLISH_NAME` and
`TICKVAULT_PUBLISH_EMAIL` (the commit identity), and the Pages build needs
`TICKVAULT_PAGES` set to `on`.

Reading a failed run:

```bash
gh run view <run-id>                 # which job failed, and the warnings
gh run view <run-id> --log-failed
gh run rerun <run-id> --failed       # within 3 days, while the segments exist
```

- `capture-k` failed: see whether every venue was silent or `ingest` crashed.
  The other segments still run and publish.
- `publish` failed: the log shows which step. A failure before `Push site-data`
  leaves the site as it was. If only `Rebuild the site` failed, the branch is
  already updated: run `gh workflow run pages.yml`.
- Freshness failed: open `latest.json` on the site, then the last capture run.

## Interfaces for future work

- `capture_segment.py --segment K --data ROOT --meta FILE` with `--date`,
  `--minutes`, `--max-minutes`, `--venues`, `--symbols` and `--max-gb`.
- `segments.json`: `{"date", "segments": [<segment meta>]}`, the input to
  `publish_daily.py --segments`.
- The machine-readable status: `latest.json` on the site, and `history.json` on
  the `published` branch (the site renders it as `history.html`).

## Deviations from the plan

- The plan was an always-on host with an uptime page. There is no server: capture
  is scheduled, and the page shows the captured share of each day.
- Segments were first planned as fixed six-hour windows; they now run back to
  back.

## Known limitations

- **Not continuous.** With the default of one segment, under six hours of a day
  are recorded.
- **Hand-off gaps** between segments are lost data.
- **Scheduled runs can start late or be dropped** by GitHub. The first two started
  almost four hours late. That moves the captured window; it shortens it only
  after about 18:15 UTC. A dropped run leaves no day at all.
- **Raw data is kept for 3 days**, as workflow artifacts. After that only the QA
  reports and samples of up to one hour remain, and only for 30 days.
- **GitHub disables schedules in public repositories after 60 days** without
  repository activity. They must then be enabled again by hand.
- **Two to four full segments are untested** on a runner. One full segment a day
  is measured above; longer days have only been simulated.

## Acceptance

Checked on 2026-12-24 against the live site.

The two scheduled runs above are consecutive days, both green, with 0
unexplained anomalies. The latest status:

```text
$ curl -fsS https://tickvault.mokshsiruvani.com/latest.json
{
  "book_missing": 0,
  "date": "2026-12-24",
  "exit_code": 0,
  "generated_at": "2026-12-24T09:28:39Z",
  "rows": 6,
  "sample": "samples/2026-12-24/manifests/date=2026-12-24/manifest.json",
  "source": "live",
  "unexplained": 0,
  "venues": [
    "bitfinex",
    "coinbase",
    "kraken"
  ]
}
```

Both published samples match their manifests:

```text
$ uv run tickvault verify --manifest https://tickvault.mokshsiruvani.com/samples/2026-12-24/manifests/date=2026-12-24/manifest.json
verify https://tickvault.mokshsiruvani.com/samples/2026-12-24/manifests/date=2026-12-24/manifest.json: 9/9 files ok
$ uv run tickvault verify --manifest https://tickvault.mokshsiruvani.com/samples/2026-12-23/manifests/date=2026-12-23/manifest.json
verify https://tickvault.mokshsiruvani.com/samples/2026-12-23/manifests/date=2026-12-23/manifest.json: 10/10 files ok
```

The scheduled freshness check passed on 2026-12-23
([51365134419](https://github.com/broiisapro/tickvault/actions/runs/51365134419)),
and the same check run by hand on 2026-12-24 reports:

```text
$ uv run python scripts/check_freshness.py --url https://tickvault.mokshsiruvani.com/latest.json --max-age-hours 36
freshness: OK: date=2026-12-24 generated_at=2026-12-24T09:28:39Z age=4.7 h unexplained=0 exit_code=0
```
