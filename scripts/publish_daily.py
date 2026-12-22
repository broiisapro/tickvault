#!/usr/bin/env python3
"""Publish one captured UTC day as the static site-data tree (CONTRACTS C2).

Usage::

    uv run python scripts/publish_daily.py --data ROOT --date YYYY-MM-DD \\
        --site-data DIR [--segments FILE] [--keep-days 30] [--max-mb 500] \\
        [--symbol BTC-USD] [--sample-max-mb 16]

Steps: compact the date, run QA and write ``ROOT/reports/qa-<date>.{json,md}``,
build the public sample into ``DIR/samples/<date>/`` (skipped with a printed
note when the day has no rows for the symbol, and cut to the first 30, 15, 10
or 5 minutes of its hour when larger than ``--sample-max-mb``), copy the reports into
``DIR/reports/``, update ``DIR/history.json`` and ``DIR/latest.json``, then
drop entries older than ``--keep-days`` and drop the oldest samples if ``DIR``
is over ``--max-mb``. An input tree with no rows for the symbol still
publishes its reports and ``latest.json`` with ``"sample": null``.

Exit codes: ``0`` when the day was published (even when the QA report shows
unexplained anomalies or a missing book; those are reported), ``1`` on a
processing error, ``2`` on bad arguments.
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence
from pathlib import Path

from tickvault.publish import (
    PublishError,
    PublishUsageError,
    publish_day,
    window_cutoff,
)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Publish one captured UTC day into the site-data tree.",
    )
    parser.add_argument(
        "--data",
        type=Path,
        required=True,
        metavar="ROOT",
        help="data root with raw/ and norm/ layers",
    )
    parser.add_argument(
        "--date",
        required=True,
        metavar="YYYY-MM-DD",
        help="UTC date to publish",
    )
    parser.add_argument(
        "--site-data",
        type=Path,
        required=True,
        metavar="DIR",
        help="site-data tree to update (latest, history, reports, samples)",
    )
    parser.add_argument(
        "--segments",
        type=Path,
        default=None,
        metavar="FILE",
        help="segments.json written by merge_segments.py for this date",
    )
    parser.add_argument(
        "--keep-days",
        type=int,
        default=30,
        metavar="N",
        help="keep entries of the last N days relative to --date (default: 30)",
    )
    parser.add_argument(
        "--max-mb",
        type=float,
        default=500.0,
        metavar="MB",
        help="size cap of --site-data in MiB; oldest samples drop first "
        "(default: 500)",
    )
    parser.add_argument(
        "--symbol",
        default="BTC-USD",
        help="symbol of the public sample (default: BTC-USD)",
    )
    parser.add_argument(
        "--sample-max-mb",
        type=float,
        default=16.0,
        metavar="MB",
        help="size limit of one day's sample in MiB; a larger hour is cut shorter "
        "(default: 16)",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    try:
        result = publish_day(
            args.data,
            args.date,
            args.site_data,
            segments=args.segments,
            keep_days=args.keep_days,
            max_mb=args.max_mb,
            symbol=args.symbol,
            sample_max_mb=args.sample_max_mb,
        )
    except PublishUsageError as exc:
        print(f"publish_daily: {exc}", file=sys.stderr)
        return 2
    except PublishError as exc:
        print(f"publish_daily: {exc}", file=sys.stderr)
        return 1

    cutoff = window_cutoff(result.date, args.keep_days)
    print(
        f"{result.date}: published (rows={result.rows}, "
        f"unexplained={result.unexplained}, book_missing={result.book_missing}, "
        f"exit_code={result.exit_code})"
    )
    print(f"venues: {', '.join(result.venues) if result.venues else '-'}")
    print(f"sample: {result.sample if result.sample is not None else 'none'}")
    window_line = (
        f"window: dropped {len(result.pruned_days)} day(s) "
        f"({len(result.pruned_reports)} report file(s), "
        f"{len(result.pruned_samples)} sample(s)) older than {cutoff}"
    )
    if result.pruned_days:
        window_line += f": {', '.join(result.pruned_days)}"
    print(window_line)
    cap_line = (
        f"size cap: dropped {len(result.dropped_samples)} sample(s) over "
        f"--max-mb {args.max_mb:g}; site-data is {result.site_bytes} bytes"
    )
    if result.dropped_samples:
        cap_line += f": {', '.join(result.dropped_samples)}"
    print(cap_line)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
