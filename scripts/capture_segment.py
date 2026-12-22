#!/usr/bin/env python3
"""Record one segment of a UTC day with ``tickvault ingest`` and describe it.

A capture day has up to four segments; segment *k* covers the UTC window
``[6(k-1):00, 6k:00)`` of the target date::

    uv run python scripts/capture_segment.py \\
        --segment 1 --data capture/data --meta capture/meta.json

The target date is ``--date``, else the current UTC date, except that a start at
or after 23:30 UTC targets the next day (the daily schedule fires shortly before
midnight). Recording starts when the window opens, or at once when it is already
open, and stops at the earlier of 30 seconds before the window's end and
``--max-minutes`` after this script started, so it never crosses midnight.

``--minutes M`` is a probe: the window is ignored and M minutes are recorded from
now, stopping 30 seconds before midnight. A probe always belongs to the current
UTC date, because that is the day its data belongs to; asked for another date it
records nothing.

If less than a minute would remain, nothing is recorded and the meta file says
``"skipped": true``. Otherwise ``--meta`` receives::

    {"segment", "date", "start_ns", "end_ns", "skipped", "ingest_exit_code",
     "venues": {"<venue>": {"raw_messages", "raw_bytes"}}, "data_bytes"}

``raw_messages`` counts venue messages only, not the control lines the pipeline
writes about its own connections; ``raw_bytes`` is the compressed size on disk.

Exit code: 0 when at least one venue delivered messages or the segment was
skipped, 1 when no venue did, 2 for bad arguments. A silent venue and a failed
ingest that still left data are reported as ``::warning::`` lines.

``capture_segment.py resolve --segments=N --minutes=M --publish=true|false`` is
the first step of the capture workflow: it prints the run's ``date``,
``segments`` (clamped to 1-4, 1 when unreadable), ``minutes`` and ``publish`` as
step outputs. The date is decided once there, so a segment that starts late
cannot pick another day.
"""

from __future__ import annotations

import argparse
import contextlib
import io
import json
import math
import re
import subprocess
import sys
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import zstandard as zstd

from tickvault.venues import venue_names

SEGMENTS = 4
SEGMENT_LENGTH = timedelta(hours=24 // SEGMENTS)
END_MARGIN = timedelta(seconds=30)
MINIMUM_RECORDING = timedelta(seconds=60)
NEXT_DAY_FROM = timedelta(hours=23, minutes=30)

INGEST_GRACE_SECONDS = 120.0
"""How long ingest may take beyond its duration to start up and close its files."""

_TERMINATE_SECONDS = 60.0
_MESSAGE_MARK = b',"kind":"msg",'
"""Only the envelope can hold these bytes: quotes inside a payload are escaped."""

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_SYMBOL = re.compile(r"[A-Z0-9]+-[A-Z0-9]+")
_DATE = re.compile(r"\d{4}-\d{2}-\d{2}")


@dataclass(frozen=True, slots=True)
class Plan:
    """When one segment records; ``start`` and ``stop`` mean nothing if ``skipped``."""

    date: date
    start: datetime
    stop: datetime
    skipped: bool


def plan(
    now: datetime,
    segment: int,
    date: date | None,
    minutes: float | None,
    max_minutes: float,
) -> Plan:
    """Decide what a segment started at ``now`` (UTC) records."""
    today = datetime(now.year, now.month, now.day, tzinfo=UTC)
    if minutes is not None:
        day = today if date is None else _midnight(date)
        start = now
        stop = min(now + timedelta(minutes=minutes), day + timedelta(days=1) - END_MARGIN)
        if day != today:
            return Plan(day.date(), now, now, skipped=True)
    else:
        if date is not None:
            day = _midnight(date)
        elif now - today >= NEXT_DAY_FROM:
            day = today + timedelta(days=1)
        else:
            day = today
        opens = day + (segment - 1) * SEGMENT_LENGTH
        start = max(now, opens)
        stop = opens + SEGMENT_LENGTH - END_MARGIN
    stop = min(stop, now + timedelta(minutes=max_minutes))
    return Plan(day.date(), start, stop, skipped=stop - start < MINIMUM_RECORDING)


def clamp_segments(text: str) -> int:
    """Return the number of segments to run: 1 to 4, and 1 for anything unreadable."""
    try:
        return min(max(int(text), 1), SEGMENTS)
    except ValueError:
        return 1


def run_ingest(command: Sequence[str], timeout: float) -> int:
    """Run ingest and return its exit code, stopping it if it outlives ``timeout`` seconds.

    A recording that hung would otherwise hold the job until the runner is taken
    away, and everything captured so far would be lost with it.
    """
    process = subprocess.Popen(command)
    try:
        return process.wait(timeout)
    except subprocess.TimeoutExpired:
        print("::warning::ingest did not stop in time; terminating it", flush=True)
        process.terminate()
        with contextlib.suppress(subprocess.TimeoutExpired):
            return process.wait(_TERMINATE_SECONDS)
        return -1
    finally:
        if process.poll() is None:
            process.kill()
            process.wait()


def main(
    argv: Sequence[str] | None = None,
    *,
    now: Callable[[], datetime] = lambda: datetime.now(UTC),
    sleep: Callable[[float], None] = time.sleep,
    run: Callable[[Sequence[str], float], int] = run_ingest,
) -> int:
    """Record one segment; the clock and the ingest runner are injectable for tests."""
    argv = sys.argv[1:] if argv is None else argv
    if argv and argv[0] == "resolve":
        return _resolve(argv[1:], now())
    began = now()
    args = _parse_args(argv)
    target = plan(began, args.segment, args.date, args.minutes, args.max_minutes)
    label = f"segment {args.segment} of {target.date}"

    if target.skipped:
        print(f"{label}: skipped, less than a minute left to record at {_clock(began)}")
        _write_meta(args, target, began, began, exit_code=None)
        return 0

    wait = (target.start - now()).total_seconds()
    print(f"{label}: recording {_clock(target.start)} to {_clock(target.stop)}", flush=True)
    if wait > 0:
        sleep(wait)
    started = now()
    # Measured again: the wait may have overrun.
    duration = max((target.stop - started).total_seconds(), 1.0)
    command = [
        str(Path(sys.executable).with_name("tickvault")),
        "ingest",
        "--venues",
        ",".join(args.venues),
        "--symbols",
        ",".join(args.symbols),
        "--out",
        str(args.data),
        "--duration",
        f"{duration:.0f}",
        "--max-gb",
        f"{args.max_gb:g}",
        "--progress-interval",
        "60",
    ]
    exit_code = run(command, duration + INGEST_GRACE_SECONDS)
    # Closing the files takes a moment in which nothing is recorded any more.
    ended = min(now(), target.stop)

    venues = _write_meta(args, target, started, ended, exit_code=exit_code)
    if exit_code != 0:
        print(f"::warning::{label}: ingest exited with code {exit_code}")
    for venue, counts in venues.items():
        print(f"{venue}: {counts['raw_messages']} messages, {counts['raw_bytes']} bytes")
        if counts["raw_messages"] == 0:
            print(f"::warning::{label}: no messages from {venue}")
    if not any(counts["raw_messages"] for counts in venues.values()):
        print(f"::error::{label}: no venue delivered any message")
        return 1
    return 0


def _resolve(argv: Sequence[str], now: datetime) -> int:
    parser = argparse.ArgumentParser(description="Print the outputs of a capture run.")
    parser.add_argument("--segments", required=True)
    parser.add_argument("--minutes", type=lambda text: _positive(text) if text else None)
    parser.add_argument("--publish", required=True, choices=("true", "false"))
    args = parser.parse_args(argv)
    minutes: float | None = args.minutes
    # The budget does not influence the date.
    print(f"date={plan(now, 1, None, minutes, 1).date}")
    print(f"segments={clamp_segments(args.segments)}")
    print(f"minutes={'' if minutes is None else format(minutes, 'g')}")
    print(f"publish={args.publish}")
    return 0


def _write_meta(
    args: argparse.Namespace,
    target: Plan,
    started: datetime,
    ended: datetime,
    *,
    exit_code: int | None,
) -> dict[str, dict[str, int]]:
    """Write the meta file and return its per-venue counts."""
    venues = {venue: _venue_counts(args.data, venue) for venue in args.venues}
    document = {
        "segment": args.segment,
        "date": target.date.isoformat(),
        "start_ns": _ns(started),
        "end_ns": _ns(ended),
        "skipped": target.skipped,
        "ingest_exit_code": exit_code,
        "venues": venues,
        "data_bytes": sum(p.stat().st_size for p in args.data.rglob("*") if p.is_file()),
    }
    args.meta.parent.mkdir(parents=True, exist_ok=True)
    args.meta.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
    return venues


def _venue_counts(data: Path, venue: str) -> dict[str, int]:
    files = sorted((data / "raw" / f"venue={venue}").rglob("*.jsonl.zst"))
    return {
        "raw_messages": sum(_count_messages(path) for path in files),
        "raw_bytes": sum(path.stat().st_size for path in files),
    }


def _count_messages(path: Path) -> int:
    """Count venue messages in one raw file; a cut-off file counts up to the cut."""
    count = 0
    with path.open("rb") as handle, zstd.ZstdDecompressor().stream_reader(handle) as reader:
        lines = io.BufferedReader(reader, 1 << 20)
        with contextlib.suppress(zstd.ZstdError):
            for line in lines:
                count += line.endswith(b"\n") and _MESSAGE_MARK in line
    return count


def _parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Record one segment of a UTC capture day.")
    parser.add_argument(
        "--segment", type=int, required=True, choices=range(1, SEGMENTS + 1), help="1 to 4"
    )
    parser.add_argument("--data", type=Path, required=True, help="new data root to record into")
    parser.add_argument("--meta", type=Path, required=True, help="JSON file describing the segment")
    parser.add_argument("--date", type=_date, help="UTC day, YYYY-MM-DD (default: see above)")
    parser.add_argument("--minutes", type=_positive, help="probe: record this long from now")
    parser.add_argument(
        "--max-minutes", type=_positive, default=345.0, help="budget from the script's start"
    )
    parser.add_argument("--venues", type=_venues, default=_venues("coinbase,kraken,bitfinex"))
    parser.add_argument("--symbols", type=_symbols, default=_symbols("BTC-USD,ETH-USD"))
    parser.add_argument(
        "--max-gb", type=_positive, default=4.0, help="stop when the data root grows past this"
    )
    args = parser.parse_args(argv)
    if args.data.exists() and (not args.data.is_dir() or any(args.data.iterdir())):
        parser.error(f"--data must be a new or empty directory: {args.data}")
    return args


def _date(text: str) -> date:
    if _DATE.fullmatch(text) is None:
        raise argparse.ArgumentTypeError(f"not a YYYY-MM-DD date: {text!r}")
    try:
        return date.fromisoformat(text)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"not a YYYY-MM-DD date: {text!r}") from exc


def _positive(text: str) -> float:
    value = float(text)
    if not (math.isfinite(value) and value > 0):
        raise argparse.ArgumentTypeError(f"must be a positive number: {text!r}")
    return value


def _venues(text: str) -> list[str]:
    venues = _split(text)
    unknown = [venue for venue in venues if venue not in venue_names()]
    if not venues or unknown:
        raise argparse.ArgumentTypeError(f"expected venues from {', '.join(venue_names())}")
    return venues


def _symbols(text: str) -> list[str]:
    symbols = _split(text)
    if not symbols or any(_SYMBOL.fullmatch(symbol) is None for symbol in symbols):
        raise argparse.ArgumentTypeError(f"expected BASE-QUOTE symbols: {text!r}")
    return symbols


def _split(text: str) -> list[str]:
    return [item for item in (part.strip() for part in text.split(",")) if item]


def _midnight(day: date) -> datetime:
    return datetime(day.year, day.month, day.day, tzinfo=UTC)


def _ns(moment: datetime) -> int:
    return (moment - _EPOCH) // timedelta(microseconds=1) * 1000


def _clock(moment: datetime) -> str:
    return f"{moment:%Y-%m-%d %H:%M:%S}Z"


if __name__ == "__main__":
    raise SystemExit(main())
