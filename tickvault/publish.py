"""Publish one captured UTC day of TickVault data as a static site-data tree.

The site-data layout is described in ``docs/epic-07-scheduled-capture.md``.
:func:`publish_day` runs seven steps for one UTC date:

1. compact the date's normalized partitions (``storage.compact.compact``);
2. run QA for the date and write ``<data>/reports/qa-<date>.{json,md}``;
3. build the public sample of the date into ``<site-data>/samples/<date>/``
   with :func:`scripts.build_public_sample.build_sample`, skipping it with a
   printed note when the day has no rows for the symbol. A sample larger than
   ``sample_max_mb`` is cut to the first 30, 15, 10 or 5 minutes of its hour,
   taking the longest that fits; when none fits, the day is published without a
   sample and a ``::warning::`` line;
4. copy the two report files into ``<site-data>/reports/``;
5. update ``<site-data>/history.json`` (one row per published day, ascending);
6. write ``<site-data>/latest.json``;
7. drop entries older than ``keep_days`` relative to the published date
   (history rows, reports and samples) and, when the tree is still over
   ``max_mb``, drop the oldest samples first. Reports inside the window are
   never dropped by the size cap.

``latest.json`` keeps the Phase 1 QA-site meaning for its first six keys
(``date``, ``source``, ``rows``, ``unexplained``, ``book_missing``,
``exit_code``) and adds ``generated_at`` (RFC 3339 UTC, ``Z``), ``venues``
(sorted) and ``sample`` (the sample manifest path, or ``null``).

``history.json`` rows carry the day totals plus per-venue statistics:

- ``segments`` is the number of captured segments listed by the ``--segments``
  file (``merge_segments.py``'s ``segments.json``); it is ``0`` when no
  segments file is given.
- ``captured_minutes`` and ``uptime`` use the distinct UTC minutes of the date
  that intersect a segment's ``[start_ns, end_ns)`` (all 1,440 minutes when
  no segments file is given). ``uptime`` is the fraction of those minutes in
  which the venue delivered at least one raw message.
- ``day_share`` is the venue's delivered minutes over the 1,440 minutes of the
  day, whether or not they fall inside a segment.
- ``messages`` and ``unexplained`` are the venue's QA totals across its
  symbols and ``coverage`` is the mean of its QA ``coverage`` values.

Raw minutes are streamed from ``<data>/raw/venue=<v>/date=<date>/`` with
:func:`tickvault.rawio.iter_raw`, so memory stays bounded by the number of
files and at most 1,440 minutes per venue. Only raw envelopes of kind ``msg``
count as delivered messages; locally generated ``control`` frames do not.

Re-running for the same date is idempotent: every output file except
``latest.json``'s ``generated_at`` is byte-identical. The timestamp comes from
:func:`datetime.now` unless injected (``generated_at`` keyword).
"""

from __future__ import annotations

import json
import math
import re
import shutil
import tempfile
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from datetime import date as Date
from pathlib import Path
from typing import TypedDict, cast

from scripts.build_public_sample import (
    SampleError,
    SampleTooLargeError,
    SampleUsageError,
    build_sample,
    has_rows_for_symbol,
)
from tickvault.qa.metrics import QARow
from tickvault.qa.report import (
    QAReport,
    run_qa,
    totals,
    write_reports,
)
from tickvault.qa.report import (
    exit_code as qa_exit_code,
)
from tickvault.rawio import iter_raw
from tickvault.storage.compact import CompactionError, compact

_NS_PER_MINUTE = 60_000_000_000
_MINUTES_PER_DAY = 1440
_MIB = 1024 * 1024
_DEFAULT_SAMPLE_MAX_MB = 16.0
"""Thirty samples of this size fit under the default site-data cap."""
_SAMPLE_CUTS: tuple[int | None, ...] = (None, 30, 15, 10, 5)
"""Sample lengths in minutes, longest first; ``None`` is the whole hour."""
_DEFAULT_KEEP_DAYS = 30
_DEFAULT_MAX_MB = 500.0
_DEFAULT_SYMBOL = "BTC-USD"
_REPORTS_DIR = "reports"
_SAMPLES_DIR = "samples"

_DATE_PATTERN = re.compile(r"\d{4}-\d{2}-\d{2}")
_GENERATED_AT_PATTERN = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z")
_REPORT_NAME_PATTERN = re.compile(r"^qa-(\d{4}-\d{2}-\d{2})\.(?:json|md)$")


class PublishUsageError(ValueError):
    """A malformed invocation; nothing was published."""


class PublishError(RuntimeError):
    """The day could not be published."""


class VenueHistory(TypedDict):
    """One venue's row in a ``history.json`` day entry."""

    messages: int
    coverage: float
    uptime: float
    day_share: float
    unexplained: int


class HistoryDay(TypedDict):
    """One day of the published ``history.json``."""

    date: str
    unexplained: int
    book_missing: int
    exit_code: int
    segments: int
    captured_minutes: int
    venues: dict[str, VenueHistory]


class HistoryDocument(TypedDict):
    """The ``history.json`` document."""

    window_days: int
    days: list[HistoryDay]


class LatestDocument(TypedDict):
    """The ``latest.json`` document."""

    date: str
    generated_at: str
    source: str
    rows: int
    unexplained: int
    book_missing: int
    exit_code: int
    venues: list[str]
    sample: str | None


@dataclass(frozen=True, slots=True)
class PublishResult:
    """What :func:`publish_day` published for one date."""

    date: str
    generated_at: str
    rows: int
    unexplained: int
    book_missing: int
    exit_code: int
    venues: tuple[str, ...]
    sample: str | None
    segments: int
    captured_minutes: int
    pruned_days: tuple[str, ...] = ()
    pruned_reports: tuple[str, ...] = ()
    pruned_samples: tuple[str, ...] = ()
    dropped_samples: tuple[str, ...] = ()
    site_bytes: int = 0
    max_bytes: int = 0


@dataclass(frozen=True, slots=True)
class _SegmentsPlan:
    """Captured-segment facts derived from ``--segments`` (or its absence)."""

    segments: int
    captured_minutes: frozenset[int]


def validate_date(date: str) -> str:
    """Return ``date`` if it is a valid ``YYYY-MM-DD`` calendar date."""
    if not isinstance(date, str) or not _DATE_PATTERN.fullmatch(date):
        raise PublishUsageError(f"date must be formatted YYYY-MM-DD, got {date!r}")
    try:
        parsed = Date.fromisoformat(date)
    except ValueError as exc:
        raise PublishUsageError(
            f"date must be a valid calendar date, got {date!r}"
        ) from exc
    if parsed.isoformat() != date:
        raise PublishUsageError(f"date must be formatted YYYY-MM-DD, got {date!r}")
    return date


def window_cutoff(published_date: str, keep_days: int = _DEFAULT_KEEP_DAYS) -> str:
    """Return the earliest ``YYYY-MM-DD`` kept in a ``keep_days``-day window."""
    iso_date = validate_date(published_date)
    _validate_keep_days(keep_days)
    return (Date.fromisoformat(iso_date) - timedelta(days=keep_days - 1)).isoformat()


def _validate_keep_days(keep_days: int) -> None:
    if isinstance(keep_days, bool) or not isinstance(keep_days, int) or keep_days < 1:
        raise PublishUsageError(
            f"--keep-days must be a positive integer, got {keep_days!r}"
        )


def _validate_max_mb(max_mb: float, option: str = "--max-mb") -> float:
    if (
        isinstance(max_mb, bool)
        or not isinstance(max_mb, (int, float))
        or not math.isfinite(max_mb)
        or max_mb <= 0
    ):
        raise PublishUsageError(f"{option} must be positive and finite")
    return float(max_mb)


def _validate_symbol(symbol: str) -> str:
    if not isinstance(symbol, str) or not symbol.strip():
        raise PublishUsageError("--symbol must not be empty")
    return symbol.strip()


def _format_generated_at(value: str | datetime | None) -> str:
    """Return an RFC 3339 UTC timestamp with ``Z`` (injectable for tests)."""
    if value is None:
        moment = datetime.now(UTC).replace(microsecond=0)
        return moment.strftime("%Y-%m-%dT%H:%M:%SZ")
    if isinstance(value, datetime):
        moment = value if value.tzinfo is not None else value.replace(tzinfo=UTC)
        return moment.astimezone(UTC).replace(microsecond=0).strftime("%Y-%m-%dT%H:%M:%SZ")
    if not isinstance(value, str) or not _GENERATED_AT_PATTERN.fullmatch(value):
        raise PublishUsageError(
            f"generated_at must be an RFC 3339 UTC timestamp like "
            f"2026-12-22T00:00:00Z, got {value!r}"
        )
    try:
        datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ")
    except ValueError as exc:
        raise PublishUsageError(f"generated_at is not a valid moment: {value!r}") from exc
    return value


def _day_start_ns(iso_date: str) -> int:
    day = Date.fromisoformat(iso_date)
    start = datetime(day.year, day.month, day.day, tzinfo=UTC)
    return int(start.timestamp()) * 1_000_000_000


def _day_end_ns(iso_date: str) -> int:
    return _day_start_ns(iso_date) + _MINUTES_PER_DAY * _NS_PER_MINUTE


def minutes_by_venue(data_root: str | Path, date: str) -> dict[str, set[int]]:
    """Return, per venue, the UTC minutes of ``date`` that delivered a message.

    Minutes are epoch minute indices (``recv_ts_ns // 60_000_000_000``) of
    raw envelopes with ``kind == "msg"`` under
    ``<data_root>/raw/venue=<v>/date=<date>/``. Locally generated ``control``
    envelopes do not count as delivered messages. Files are read in one
    streaming pass per venue with :func:`tickvault.rawio.iter_raw`, so memory
    is bounded by the number of raw files plus at most 1,440 minutes per
    venue. Venues with no raw directory for the date are absent; a missing
    ``raw/`` tree returns an empty dictionary.
    """
    iso_date = validate_date(date)
    root = Path(data_root)
    raw_root = root / "raw"
    if not raw_root.is_dir():
        return {}
    day_start_ns = _day_start_ns(iso_date)
    day_end_ns = _day_end_ns(iso_date)
    result: dict[str, set[int]] = {}
    for venue_dir in sorted(raw_root.glob("venue=*")):
        if not venue_dir.is_dir():
            continue
        date_dir = venue_dir / f"date={iso_date}"
        if not date_dir.is_dir():
            continue
        venue = venue_dir.name.removeprefix("venue=")
        minutes: set[int] = set()
        for message in iter_raw(date_dir):
            if message.kind != "msg":
                continue
            if not day_start_ns <= message.recv_ts_ns < day_end_ns:
                continue
            minutes.add(message.recv_ts_ns // _NS_PER_MINUTE)
        result[venue] = minutes
    return result


def _is_int(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _plan_segments(path: Path | None, iso_date: str) -> _SegmentsPlan:
    """Read ``segments.json`` (C1) into a segments count and minute set."""
    first_day_minute = _day_start_ns(iso_date) // _NS_PER_MINUTE
    if path is None:
        return _SegmentsPlan(
            segments=0,
            captured_minutes=frozenset(
                range(first_day_minute, first_day_minute + _MINUTES_PER_DAY)
            ),
        )
    if not path.is_file():
        raise PublishUsageError(f"segments file not found: {path}")
    try:
        text = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise PublishError(f"cannot read segments file {path}: {exc}") from exc
    try:
        document = json.loads(text)
    except json.JSONDecodeError as exc:
        raise PublishError(f"segments file {path} is not valid JSON: {exc}") from exc
    if not isinstance(document, dict):
        raise PublishError(f"segments file {path} must hold a JSON object")
    file_date = document.get("date")
    if file_date != iso_date:
        raise PublishError(
            f"segments file {path} is for {file_date!r}, not {iso_date!r}"
        )
    entries = document.get("segments")
    if not isinstance(entries, list):
        raise PublishError(f"segments file {path} has no segments list")
    captured: set[int] = set()
    count = 0
    last_day_minute = first_day_minute + _MINUTES_PER_DAY - 1
    for index, entry in enumerate(entries):
        if not isinstance(entry, dict):
            raise PublishError(
                f"segments file {path}: segment {index} is not an object"
            )
        if entry.get("skipped") is True:
            continue
        start_ns = entry.get("start_ns")
        end_ns = entry.get("end_ns")
        if not _is_int(start_ns) or not _is_int(end_ns):
            raise PublishError(
                f"segments file {path}: segment {index} needs integer "
                "start_ns and end_ns"
            )
        assert isinstance(start_ns, int) and isinstance(end_ns, int)
        if end_ns < start_ns:
            raise PublishError(
                f"segments file {path}: segment {index} ends before it starts"
            )
        count += 1
        if end_ns == start_ns:
            continue
        first_minute = max(start_ns // _NS_PER_MINUTE, first_day_minute)
        last_minute = min((end_ns - 1) // _NS_PER_MINUTE, last_day_minute)
        captured.update(range(first_minute, last_minute + 1))
    return _SegmentsPlan(segments=count, captured_minutes=frozenset(captured))


def _write_json(path: Path, payload: Mapping[str, object]) -> None:
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(
            json.dumps(payload, indent=2, sort_keys=True, allow_nan=False) + "\n",
            encoding="utf-8",
        )
    except (OSError, ValueError) as exc:
        raise PublishError(f"cannot write {path}: {exc}") from exc


def _load_history(site_data: Path) -> HistoryDocument:
    path = site_data / "history.json"
    if not path.exists():
        return HistoryDocument(window_days=_DEFAULT_KEEP_DAYS, days=[])
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise PublishError(
            f"cannot read history.json in {site_data}: {exc}"
        ) from exc
    if not isinstance(document, dict) or not isinstance(document.get("days"), list):
        raise PublishError(
            f"history.json in {site_data} must be an object with a days list"
        )
    days: list[HistoryDay] = []
    for index, entry in enumerate(cast("list[object]", document["days"])):
        if not isinstance(entry, dict) or not isinstance(entry.get("date"), str):
            raise PublishError(
                f"history.json in {site_data}: day {index} has no date"
            )
        try:
            validated = validate_date(entry["date"])
        except PublishUsageError as exc:
            raise PublishError(
                f"history.json in {site_data}: day {index}: {exc}"
            ) from exc
        days.append(cast(HistoryDay, {**entry, "date": validated}))
    return HistoryDocument(
        window_days=_DEFAULT_KEEP_DAYS,
        days=days,
    )


def _merge_history(
    existing: HistoryDocument, day: HistoryDay, *, keep_days: int
) -> tuple[HistoryDocument, tuple[str, ...]]:
    cutoff = window_cutoff(day["date"], keep_days)
    by_date: dict[str, HistoryDay] = {
        entry["date"]: entry for entry in existing["days"]
    }
    by_date[day["date"]] = day
    kept = {name: entry for name, entry in by_date.items() if name >= cutoff}
    pruned = tuple(sorted(name for name in by_date if name < cutoff))
    return (
        HistoryDocument(window_days=keep_days, days=[kept[name] for name in sorted(kept)]),
        pruned,
    )


def update_history(
    site_data: str | Path,
    day: HistoryDay,
    *,
    keep_days: int = _DEFAULT_KEEP_DAYS,
) -> tuple[HistoryDocument, tuple[str, ...]]:
    """Insert or replace ``day`` in ``<site_data>/history.json`` and prune it.

    Days are kept ascending by date; the ``keep_days`` window is counted
    relative to ``day["date"]``. Returns the written document and the sorted
    dates that fell out of the window.
    """
    _validate_keep_days(keep_days)
    existing = _load_history(Path(site_data))
    document, pruned = _merge_history(existing, day, keep_days=keep_days)
    _write_json(Path(site_data) / "history.json", document)
    return document, pruned


def write_latest(site_data: str | Path, latest: Mapping[str, object]) -> Path:
    """Write ``<site_data>/latest.json`` deterministically and return its path."""
    path = Path(site_data) / "latest.json"
    _write_json(path, latest)
    return path


def _venue_history(
    report: QAReport,
    date: str,
    raw_minutes: Mapping[str, set[int]],
    captured: frozenset[int],
    *,
    segments: int,
) -> HistoryDay:
    rows_by_venue: dict[str, list[QARow]] = {}
    for row in report.rows:
        rows_by_venue.setdefault(row.venue, []).append(row)
    venues = sorted(set(rows_by_venue) | set(raw_minutes))
    captured_count = len(captured)
    venue_entries: dict[str, VenueHistory] = {}
    for venue in venues:
        rows = rows_by_venue.get(venue, [])
        active = raw_minutes.get(venue, set())
        uptime = (
            len(active & captured) / captured_count if captured_count else 0.0
        )
        venue_entries[venue] = VenueHistory(
            messages=sum(row.messages for row in rows),
            coverage=(sum(row.coverage for row in rows) / len(rows)) if rows else 0.0,
            uptime=uptime,
            day_share=len(active) / _MINUTES_PER_DAY,
            unexplained=sum(row.unexplained for row in rows),
        )
    summed = totals(report)
    return HistoryDay(
        date=date,
        unexplained=summed.unexplained,
        book_missing=summed.book_missing,
        exit_code=qa_exit_code(report),
        segments=segments,
        captured_minutes=captured_count,
        venues=venue_entries,
    )


def _latest_document(
    date: str,
    generated_at: str,
    report: QAReport,
    venues: list[str],
    sample: str | None,
) -> LatestDocument:
    summed = totals(report)
    return LatestDocument(
        date=date,
        generated_at=generated_at,
        source="live",
        rows=len(report.rows),
        unexplained=summed.unexplained,
        book_missing=summed.book_missing,
        exit_code=qa_exit_code(report),
        venues=venues,
        sample=sample,
    )


def _remove_path(path: Path) -> None:
    if path.is_symlink() or path.is_file():
        path.unlink()
    elif path.is_dir():
        shutil.rmtree(path)


def _build_sample_into(
    data_root: Path, date: str, site_data: Path, symbol: str, max_mb: float
) -> str | None:
    """Build ``<site_data>/samples/<date>/`` or skip it with a printed note."""
    samples_root = site_data / _SAMPLES_DIR
    target = samples_root / date
    try:
        has_rows = has_rows_for_symbol(data_root, date, symbol)
    except SampleUsageError as exc:
        raise PublishUsageError(str(exc)) from exc
    except Exception as exc:
        raise PublishError(f"cannot inspect {data_root / 'norm'} for {date}: {exc}") from exc
    if not has_rows:
        print(f"publish_daily: no {symbol} rows on {date}; sample skipped")
        _remove_path(target)
        return None
    samples_root.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix=f".{date}.", dir=samples_root))
    try:
        for minutes in _SAMPLE_CUTS:
            try:
                build_sample(
                    data=data_root,
                    date=date,
                    out=staging,
                    symbol=symbol,
                    hour=None,
                    max_mb=max_mb,
                    minutes=minutes,
                )
            except SampleTooLargeError:
                continue
            _remove_path(target)
            staging.replace(target)
            if minutes is not None:
                print(
                    f"publish_daily: sample cut to {minutes} minutes to stay "
                    f"within {max_mb:g} MiB"
                )
            return f"{_SAMPLES_DIR}/{date}/manifests/date={date}/manifest.json"
    except SampleUsageError as exc:
        raise PublishUsageError(str(exc)) from exc
    except SampleError as exc:
        raise PublishError(f"cannot build the public sample for {date}: {exc}") from exc
    finally:
        shutil.rmtree(staging, ignore_errors=True)
    print(
        f"::warning::publish_daily: no sample for {date}: {_SAMPLE_CUTS[-1]} minutes "
        f"of {symbol} exceed {max_mb:g} MiB"
    )
    _remove_path(target)
    return None


def _tree_bytes(root: Path) -> int:
    return sum(path.stat().st_size for path in root.rglob("*") if path.is_file())


def _sample_dirs(site_data: Path) -> list[tuple[str, Path]]:
    samples_root = site_data / _SAMPLES_DIR
    if not samples_root.is_dir():
        return []
    found: list[tuple[str, Path]] = []
    for path in samples_root.iterdir():
        if not path.is_dir():
            continue
        try:
            name = validate_date(path.name)
        except PublishUsageError:
            continue
        found.append((name, path))
    return sorted(found)

def _prune_expired_files(
    site_data: Path, cutoff: str
) -> tuple[tuple[str, ...], tuple[str, ...], tuple[str, ...]]:
    """Drop reports and samples older than ``cutoff`` from ``site_data``.

    Returns ``(pruned_report_files, pruned_sample_dates, pruned_days)``.
    """
    pruned_reports: list[str] = []
    pruned_days: set[str] = set()
    reports_dir = site_data / _REPORTS_DIR
    if reports_dir.is_dir():
        for path in sorted(reports_dir.iterdir()):
            if not path.is_file():
                continue
            match = _REPORT_NAME_PATTERN.match(path.name)
            if match is None or match.group(1) >= cutoff:
                continue
            path.unlink()
            pruned_reports.append(path.relative_to(site_data).as_posix())
            pruned_days.add(match.group(1))
    pruned_samples: list[str] = []
    for sample_date, sample_path in _sample_dirs(site_data):
        if sample_date >= cutoff:
            continue
        shutil.rmtree(sample_path)
        pruned_samples.append(sample_date)
        pruned_days.add(sample_date)
    return tuple(pruned_reports), tuple(pruned_samples), tuple(sorted(pruned_days))


def _enforce_size_cap(
    site_data: Path, max_bytes: int, current_date: str
) -> tuple[tuple[str, ...], bool, bool]:
    """Drop the oldest samples until ``site_data`` fits.

    Returns ``(dropped_sample_dates, current_sample_dropped, fits)``. When no
    samples are left and the tree is still over ``max_bytes``, ``fits`` is
    false and the caller fails without dropping any report.
    """
    dropped: list[str] = []
    current_dropped = False
    size = _tree_bytes(site_data)
    while size > max_bytes:
        candidates = _sample_dirs(site_data)
        if not candidates:
            return tuple(dropped), current_dropped, False
        sample_date, sample_path = candidates[0]
        shutil.rmtree(sample_path)
        dropped.append(sample_date)
        if sample_date == current_date:
            current_dropped = True
        size = _tree_bytes(site_data)
    return tuple(dropped), current_dropped, True


def publish_day(
    data_root: str | Path,
    date: str,
    site_data: str | Path,
    *,
    segments: str | Path | None = None,
    keep_days: int = _DEFAULT_KEEP_DAYS,
    max_mb: float = _DEFAULT_MAX_MB,
    symbol: str = _DEFAULT_SYMBOL,
    sample_max_mb: float = _DEFAULT_SAMPLE_MAX_MB,
    generated_at: str | datetime | None = None,
) -> PublishResult:
    """Publish ``date`` from ``data_root`` into the site-data tree ``site_data``.

    Runs the steps listed in the module docstring. Raises :class:`PublishUsageError` for a
    bad argument and :class:`PublishError` for a processing failure. A day
    whose QA report has unexplained anomalies or a missing book still
    publishes; those counts are reported in the result and the JSON files.
    """
    iso_date = validate_date(date)
    _validate_keep_days(keep_days)
    checked_max_mb = _validate_max_mb(max_mb)
    chosen_symbol = _validate_symbol(symbol)
    checked_sample_mb = _validate_max_mb(sample_max_mb, "--sample-max-mb")
    stamp = _format_generated_at(generated_at)
    data_path = Path(data_root)
    if not data_path.is_dir():
        raise PublishUsageError(f"data root not found: {data_path}")
    site_path = Path(site_data)
    if site_path.exists() and not site_path.is_dir():
        raise PublishUsageError(f"site-data is not a directory: {site_path}")
    if site_path.resolve().is_relative_to(data_path.resolve()):
        raise PublishUsageError(
            f"site-data must not be inside the data root: {site_path}"
        )
    segments_path = Path(segments) if segments is not None else None
    plan = _plan_segments(segments_path, iso_date)
    existing_history = _load_history(site_path)

    # 1. compact the date.
    try:
        compact(data_path, iso_date)
    except CompactionError as exc:
        raise PublishError(f"compaction of {iso_date} failed: {exc}") from exc
    except OSError as exc:
        raise PublishError(f"cannot compact {data_path}: {exc}") from exc

    # 2. QA the date and write the reports into the data root.
    try:
        report = run_qa(data_path, iso_date)
        json_path, md_path = write_reports(
            report, data_path / _REPORTS_DIR, iso_date
        )
    except OSError as exc:
        raise PublishError(f"cannot write QA reports under {data_path}: {exc}") from exc
    except Exception as exc:
        raise PublishError(f"QA of {iso_date} failed: {exc}") from exc

    try:
        raw_minutes = minutes_by_venue(data_path, iso_date)
    except OSError as exc:
        raise PublishError(f"cannot read the raw layer under {data_path}: {exc}") from exc

    day_entry = _venue_history(
        report,
        iso_date,
        raw_minutes,
        plan.captured_minutes,
        segments=plan.segments,
    )

    # 3. build the public sample into site-data/samples/<date>/ (or skip).
    sample_rel = _build_sample_into(
        data_path, iso_date, site_path, chosen_symbol, checked_sample_mb
    )

    # 4. copy the two report files into site-data/reports/.
    reports_target = site_path / _REPORTS_DIR
    try:
        reports_target.mkdir(parents=True, exist_ok=True)
        for source in (json_path, md_path):
            shutil.copyfile(source, reports_target / source.name)
    except OSError as exc:
        raise PublishError(f"cannot copy QA reports into {reports_target}: {exc}") from exc

    # 5. update history.json.
    history_document, pruned_history = _merge_history(
        existing_history, day_entry, keep_days=keep_days
    )
    _write_json(site_path / "history.json", history_document)

    # 6. write latest.json.
    venues = list(day_entry["venues"])
    latest = _latest_document(iso_date, stamp, report, venues, sample_rel)
    write_latest(site_path, latest)

    # 7. window pruning, then the size cap (oldest samples first).
    cutoff = window_cutoff(iso_date, keep_days)
    pruned_reports, pruned_samples, pruned_file_days = _prune_expired_files(
        site_path, cutoff
    )
    pruned_days = tuple(sorted(set(pruned_history) | set(pruned_file_days)))
    max_bytes = int(checked_max_mb * _MIB)
    dropped_samples, current_dropped, fits = _enforce_size_cap(
        site_path, max_bytes, iso_date
    )
    if current_dropped:
        sample_rel = None
        latest["sample"] = None
        write_latest(site_path, latest)
    site_bytes = _tree_bytes(site_path)
    if not fits:
        raise PublishError(
            f"site-data is {site_bytes} bytes, over the {max_bytes}-byte --max-mb "
            "cap, and no samples are left to drop"
        )
    return PublishResult(
        date=iso_date,
        generated_at=stamp,
        rows=latest["rows"],
        unexplained=latest["unexplained"],
        book_missing=latest["book_missing"],
        exit_code=latest["exit_code"],
        venues=tuple(venues),
        sample=sample_rel,
        segments=plan.segments,
        captured_minutes=day_entry["captured_minutes"],
        pruned_days=pruned_days,
        pruned_reports=pruned_reports,
        pruned_samples=pruned_samples,
        dropped_samples=dropped_samples,
        site_bytes=site_bytes,
        max_bytes=max_bytes,
    )
