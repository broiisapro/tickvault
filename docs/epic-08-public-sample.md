# Epic 8 — Public sample dataset

## Goal

Let anyone check TickVault's output without running a capture: publish a small,
self-describing slice of each captured day next to its QA report, with enough
metadata to prove that the files downloaded are the files that were written
(FR-3.2).

## How it works

### What a daily sample contains

`scripts/build_public_sample.py` cuts **one symbol and one UTC hour** out of a
data root's normalized layer, from every venue that has rows for it. The daily
publisher asks for `BTC-USD` and lets the builder pick the hour with the most
rows (the earliest one on a tie). If that hour is larger than 16 MiB, it keeps
only the first 30, 15, 10 or 5 minutes, the longest that fits, cut between
messages on receive time. The result is a small data root of its own:

```
samples/<date>/
  norm/<table>/venue=<v>/date=<date>/hour=<HH>/sample-<date>-<HH>.parquet
  manifests/date=<date>/manifest.json
  SHA256SUMS
  sample.json
```

- The Parquet files use the normalized schemas of `tickvault/models.py`, sorted
  in replay order `(recv_ts_ns, connection_id, ingest_seq)`. A table with no
  rows in that hour has no file.
- `manifest.json` lists every Parquet file with its table, venue, hour, row
  count, byte size and SHA-256, plus the totals.
- `SHA256SUMS` covers every file in the sample except itself, in the format
  `sha256sum -c` reads.
- `sample.json` records the date, hour, `minutes` (60 without a cut), symbol,
  venues and rows per table. Its
  `source` field summarises the day's QA report when one exists under
  `<data>/reports/`.

The build is deterministic, never writes to the input root, and assembles the
tree in a temporary directory, so a refused build leaves nothing behind. Raw
captures are not part of a sample.

### Size limits

| Limit | Value | What happens above it |
|---|---|---|
| One day's sample (`--sample-max-mb` of `publish_daily.py`) | 16 MiB | the hour is cut to 30, 15, 10 or 5 minutes; if 5 minutes do not fit, the day is published with `"sample": null` and a warning |
| A sample built by hand (`--max-mb` of the builder) | 50 MiB | the build is refused (`--minutes M` shortens it) |
| The whole published tree (`--max-mb` of `publish_daily.py`) | 500 MiB | the oldest samples are deleted first; reports inside the window are kept |
| Age (`--keep-days`) | 30 days | reports, samples and history rows older than that are deleted |

### Where it is published

`scripts/publish_daily.py` compacts the day, runs QA, builds the sample into
`<site-data>/samples/<date>/`, copies the QA report to `reports/` and updates
`history.json` and `latest.json`. The capture workflow pushes that tree as one
commit to the `published` branch, and the Pages build copies `samples/**`
through unchanged, adding `samples/index.html`: every file of every day with its
SHA-256 and the `verify` command for that day. A day with no `BTC-USD` rows
publishes its report with `"sample": null` in `latest.json`.

### How `tickvault verify` checks a sample

```bash
uv run tickvault verify \
  --manifest https://tickvault.mokshsiruvani.com/samples/<date>/manifests/date=<date>/manifest.json
```

The argument is a local path or an `http(s)` URL. The data root is that location
minus `manifests/date=<date>/manifest.json`. Every listed file is downloaded to
a temporary directory and checked for existence, byte size, SHA-256 and Parquet
row count, and the totals are recomputed. Exit code 0 means everything matched;
each mismatch is one printed line and the exit code is 1.

### Example

A sample built from the recorded Coinbase and Kraken fixtures, run from the
repository root:

```console
$ uv run tickvault replay --input tests/fixtures/coinbase_btc_5m.jsonl.zst --out tv-data
$ uv run tickvault replay --input tests/fixtures/kraken_btc_5m.jsonl.zst --out tv-data
$ uv run python scripts/build_public_sample.py --data tv-data --date 2026-10-15 --out tv-sample
tv-sample: 2026-10-15 hour 11 BTC-USD from 2 venue(s) (coinbase, kraken), 6 file(s), 1702674 bytes (1.62 MiB) within --max-mb 50

$ uv run tickvault verify --manifest tv-sample/manifests/date=2026-10-15/manifest.json
verify tv-sample/manifests/date=2026-10-15/manifest.json: 6/6 files ok
```

The same command after appending one byte to the Kraken trades file:

```console
$ uv run tickvault verify --manifest tv-sample/manifests/date=2026-10-15/manifest.json
verify tv-sample/manifests/date=2026-10-15/manifest.json: 5/6 files ok
bytes mismatch: norm/trades/venue=kraken/date=2026-10-15/hour=11/sample-2026-10-15-11.parquet
sha256 mismatch: norm/trades/venue=kraken/date=2026-10-15/hour=11/sample-2026-10-15-11.parquet
unreadable file: norm/trades/venue=kraken/date=2026-10-15/hour=11/sample-2026-10-15-11.parquet
totals.files mismatch
totals.row_count mismatch
totals.bytes mismatch
$ echo $?
1
```

## Reconciliation

The published `BTC-USD` sample of 2027-01-01 was compared with Tardis.dev's free
file for the same day, an independent recording of the same venue. The sample is
the full hour 06:00–07:00 UTC, from the scheduled capture that started at
04:02 UTC. Run on 2027-01-02, with the files listed in the sample's `SHA256SUMS`
downloaded to `tv-sample`:

```console
$ uv run tickvault verify --manifest https://tickvault.mokshsiruvani.com/samples/2027-01-01/manifests/date=2027-01-01/manifest.json
verify https://tickvault.mokshsiruvani.com/samples/2027-01-01/manifests/date=2027-01-01/manifest.json: 9/9 files ok

$ uv run tickvault reconcile --tardis-date 2027-01-01 --venue coinbase --symbol BTC-USD --data tv-sample
window: 2027-01-01T06:00:00.123852000Z .. 2027-01-01T06:59:59.569715000Z
tardis trades: 19863
tickvault trades: 19863
matched: 19863
missing in tickvault: 0
extra in tickvault: 0
price mismatches: 0
size mismatches: 0
side mismatches: 0
```

Every trade matched, so there are no mismatches to explain. `reconcile` compares
only the window where both sides have data, which could hide a trade lost at the
very start or end. A separate count over the whole hour gives the same
19,863 trades on both sides, and the exchange timestamps agree to the
microsecond, the precision of the Tardis file.

The result covers one hour of trades for one symbol on one venue. It says nothing
about order books, about Kraken or Bitfinex, or about the rest of the day.

The Tardis file had 815,632 trades for the day and SHA-256
`f4b96f68acde1a49c3999bc0fa1545bbe7a166e733448af9bbe2010650c887a1`. The sample
leaves the site after 30 days like every other one; to repeat the check later,
use the sample of a newer first-of-month day with that day's free Tardis file.

## Key decisions and reasoning

- **At most one hour of one symbol, not the whole day.** The five-minute probe
  recording on a hosted runner (all three venues) gave a 2.56 MiB `BTC-USD`
  sample, which extrapolates to about 31 MiB per hour. A full day of every table
  and symbol would not fit a static site.
- **16 MiB per day.** Thirty samples of that size fit the 500 MiB tree, and a
  busy market shortens the sample instead of stopping the day's publish.
- **An orphan `published` branch with a single commit.** The published tree is
  force-pushed as one commit, so old samples do not accumulate in the
  repository's history, and `main` stays protected: nothing publishes to it.
- **The workflow's own token.** No personal token or other secret is stored for
  publishing. A push made with that token starts no other workflow, so the
  capture workflow dispatches the Pages build itself.
- **A manifest and `SHA256SUMS`.** The manifest is what `verify` reads and adds
  row counts and totals; `SHA256SUMS` lets someone check a download with
  standard tools and also covers the manifest and `sample.json`.
- **QA failures are published, not hidden.** A day with unexplained anomalies
  still publishes its report and sample, with the counts in `latest.json`.
- **What "done" means for Phase 3.** Two consecutive scheduled days published
  with 0 unexplained anomalies, the history page and samples live, and
  `tickvault verify` passing against the Pages URL from a fresh clone.

## Interfaces for future work

- `latest.json` → `sample` is the manifest path relative to the site root, or
  `null`.
- The data root layout above is what `tickvault verify`, `tickvault sql` and
  `tickvault qa` already read; a downloaded sample needs no conversion.
- `build_sample(data=…, date=…, out=…, symbol=…, hour=…, max_mb=…, minutes=…)` in
  `scripts/build_public_sample.py` is the builder the publisher calls;
  `verify_remote(manifest)` in `tickvault/verify.py` is the checker.

## Deviations from the plan

- The plan named a host with its own publish token. There is no server:
  publishing runs in the capture workflow with its built-in token.
- Samples are built from scheduled capture segments, so a day's sample comes
  from the recorded share of the day, not from the whole day.

## Known limitations

- **One symbol, at most one hour.** `ETH-USD` and the other hours are recorded
  but not published, and the raw layer is never published.
- **Busy days give short samples.** At the probe's rate a full hour is about
  31 MiB, so a day like that publishes 30 minutes or less.
- **A remote check cannot see extra files.** `verify` downloads only what the
  manifest lists. A local check also reports unlisted Parquet files.
- **The checksums prove consistency, not origin.** Manifest and files come from
  the same place and are not signed.
- **`sample.json` and `SHA256SUMS` are not in the manifest**, so `verify` does
  not check them.
