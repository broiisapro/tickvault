"""Tests for the daily publisher (issue #159; CONTRACTS C2).

The input tree is the recorded Coinbase and Kraken five-minute fixtures
written into a realistic raw tree and replayed through the real pipeline into
one temporary data root, so reports, samples and history come from the same
normalized and raw layers the scheduled capture produces.
"""

from __future__ import annotations

import hashlib
import json
import shutil
import subprocess
import sys
from collections.abc import Iterator, Sequence
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

from scripts import build_qa_site
from scripts.publish_daily import main as publish_main
from tickvault.models import Event, RawMessage, Trade
from tickvault.pipeline import run_replay
from tickvault.publish import (
    PublishError,
    PublishUsageError,
    minutes_by_venue,
    publish_day,
)
from tickvault.qa.report import QARow, exit_code, run_qa, totals
from tickvault.rawio import iter_raw
from tickvault.storage.manifest import verify_manifest
from tickvault.storage.parquet_writer import ParquetWriter
from tickvault.storage.raw_writer import RawWriter

ROOT = Path(__file__).resolve().parents[1]
DATE = "2026-10-15"
SYMBOL = "BTC-USD"
GENERATED_AT = "2026-12-22T01:00:00Z"
NS_PER_MINUTE = 60_000_000_000
NS_PER_SECOND = 1_000_000_000


def _write_raw_tree(root: Path, fixture: Path) -> None:
    """Persist one raw fixture through the real RawWriter (hourly rotation)."""
    writer = RawWriter(root)
    try:
        for message in iter_raw(fixture):
            writer.write(message)
    finally:
        writer.close()


@pytest.fixture(scope="session")
def replayed_root(
    tmp_path_factory: pytest.TempPathFactory,
    coinbase_5m_path: Path,
    kraken_5m_path: Path,
) -> Path:
    """One data root with the raw and normalized layers of both fixtures."""
    root = tmp_path_factory.mktemp("publish-data") / "data"
    for fixture in (coinbase_5m_path, kraken_5m_path):
        _write_raw_tree(root, fixture)
        run_replay(fixture, root)
    return root


def _load(path: Path) -> dict[str, Any]:
    document: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    return document


def _tree_digest(root: Path) -> dict[str, str]:
    return {
        path.relative_to(root).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in sorted(root.rglob("*"))
        if path.is_file()
    }


def _tree_bytes(root: Path) -> int:
    return sum(path.stat().st_size for path in root.rglob("*") if path.is_file())


def _minute(hour: int, minute: int) -> int:
    """The epoch minute index of 2026-10-15 ``hour``:``minute`` UTC."""
    moment = datetime(2026, 10, 15, hour, minute, tzinfo=UTC)
    return int(moment.timestamp()) // 60


def _segments_document(date: str, spans: Sequence[tuple[int, int]]) -> dict[str, object]:
    return {
        "date": date,
        "segments": [
            {
                "segment": index,
                "date": date,
                "start_ns": start_ns,
                "end_ns": end_ns,
                "skipped": False,
                "ingest_exit_code": 0,
                "venues": {"coinbase": {"raw_messages": 10, "raw_bytes": 1000}},
                "data_bytes": 1000,
            }
            for index, (start_ns, end_ns) in enumerate(spans, 1)
        ],
    }


def _write_segments(
    path: Path, date: str, spans: Sequence[tuple[int, int]]
) -> Path:
    path.write_text(json.dumps(_segments_document(date, spans)), encoding="utf-8")
    return path


def _write_trades(
    root: Path, *, venue: str, symbol: str, date: str, count: int, hour: int = 5
) -> None:
    start = int(datetime.fromisoformat(date).replace(tzinfo=UTC).timestamp()) * NS_PER_SECOND
    start += hour * 3600 * NS_PER_SECOND
    trades = [
        Trade(
            venue=venue,
            symbol=symbol,
            exchange_ts_ns=start + index,
            recv_ts_ns=start + index,
            connection_id=f"{venue}-conn",
            ingest_seq=index,
            trade_id=f"{symbol}-{index}",
            price=Decimal("100"),
            size=Decimal("1"),
            side="buy",
        )
        for index in range(count)
    ]
    writer = ParquetWriter(root)
    writer.write("trades", trades)
    writer.close()


def _append_unexplained_gap(root: Path) -> None:
    """Add one gap event with no later resync for coinbase BTC-USD."""
    timestamp = int(datetime(2026, 10, 15, 12, 1, 25, tzinfo=UTC).timestamp()) * NS_PER_SECOND
    writer = ParquetWriter(root)
    writer.write(
        "events",
        [
            Event(
                venue="coinbase",
                recv_ts_ns=timestamp,
                connection_id="anomaly-conn",
                ingest_seq=1,
                event_type="gap",
                symbol=SYMBOL,
                exchange_ts_ns=timestamp,
                detail='{"expected":2,"received":3}',
            )
        ],
    )
    writer.close()


def _qa_rows_by_venue(report: Any) -> dict[str, list[QARow]]:
    grouped: dict[str, list[QARow]] = {}
    for row in report.rows:
        grouped.setdefault(row.venue, []).append(row)
    return grouped


def test_publish_day_writes_every_layout_file_with_the_c2_keys(
    replayed_root: Path, tmp_path: Path
) -> None:
    site_data = tmp_path / "site-data"
    result = publish_day(
        replayed_root, DATE, site_data, generated_at=GENERATED_AT
    )

    report = run_qa(replayed_root, DATE)
    summed = totals(report)
    sample_rel = f"samples/{DATE}/manifests/date={DATE}/manifest.json"

    # Layout: latest, history, both reports, and the full sample tree.
    assert (site_data / "latest.json").is_file()
    assert (site_data / "history.json").is_file()
    for suffix in ("json", "md"):
        shipped = site_data / "reports" / f"qa-{DATE}.{suffix}"
        assert shipped.is_file()
        assert shipped.read_bytes() == (
            replayed_root / "reports" / f"qa-{DATE}.{suffix}"
        ).read_bytes()
    sample_root = site_data / "samples" / DATE
    assert (sample_root / "sample.json").is_file()
    assert (sample_root / "SHA256SUMS").is_file()
    assert (sample_root / sample_rel.removeprefix(f"samples/{DATE}/")).is_file()
    assert list((sample_root / "norm").glob("*/*/date=*/*/*.parquet"))
    assert verify_manifest(site_data / sample_rel) == []

    # latest.json: the C2 keys and the QA-site meaning of its first six keys.
    latest = _load(site_data / "latest.json")
    assert set(latest) == {
        "date",
        "generated_at",
        "source",
        "rows",
        "unexplained",
        "book_missing",
        "exit_code",
        "venues",
        "sample",
    }
    assert latest["date"] == DATE
    assert latest["generated_at"] == GENERATED_AT
    assert latest["source"] == "live"
    assert latest["rows"] == len(report.rows) == 2
    assert latest["unexplained"] == summed.unexplained == 0
    assert latest["book_missing"] == summed.book_missing == 0
    assert latest["exit_code"] == exit_code(report) == 0
    assert latest["venues"] == ["coinbase", "kraken"]
    assert latest["sample"] == sample_rel

    site_out = tmp_path / "qa-site"
    build_qa_site.build_site(replayed_root, site_out)
    phase1_latest = _load(site_out / "latest.json")
    for key in ("date", "rows", "unexplained", "book_missing", "exit_code"):
        assert latest[key] == phase1_latest[key], key
    assert set(phase1_latest) == {
        "date",
        "source",
        "rows",
        "unexplained",
        "book_missing",
        "exit_code",
    }
    sample_payload = _load(sample_root / "sample.json")
    assert sample_payload["date"] == DATE
    assert sample_payload["symbol"] == SYMBOL
    assert sample_payload["source"]["report"] == f"reports/qa-{DATE}.json"
    assert sample_payload["source"]["unexplained"] == 0

    # history.json: one day with the exact venue keys from C2.
    history = _load(site_data / "history.json")
    assert set(history) == {"window_days", "days"}
    assert history["window_days"] == 30
    (day,) = history["days"]
    assert set(day) == {
        "date",
        "unexplained",
        "book_missing",
        "exit_code",
        "segments",
        "captured_minutes",
        "venues",
    }
    assert day["date"] == DATE
    assert day["unexplained"] == 0
    assert day["book_missing"] == 0
    assert day["exit_code"] == 0
    assert day["segments"] == 0
    assert day["captured_minutes"] == 1440
    assert list(day["venues"]) == ["coinbase", "kraken"]
    by_venue = _qa_rows_by_venue(report)
    for venue in ("coinbase", "kraken"):
        stats = day["venues"][venue]
        assert set(stats) == {
            "messages",
            "coverage",
            "uptime",
            "day_share",
            "unexplained",
        }
        rows = by_venue[venue]
        assert stats["messages"] == sum(row.messages for row in rows)
        assert stats["messages"] > 0
        assert stats["coverage"] == rows[0].coverage
        assert stats["unexplained"] == sum(row.unexplained for row in rows) == 0
        # Six captured minutes of the day: 11:56 through 12:01 UTC.
        assert stats["uptime"] == pytest.approx(6 / 1440)
        assert stats["day_share"] == pytest.approx(6 / 1440)

    # PublishResult mirrors what was written.
    assert result.date == DATE
    assert result.generated_at == GENERATED_AT
    assert result.rows == 2
    assert result.unexplained == 0
    assert result.book_missing == 0
    assert result.exit_code == 0
    assert result.venues == ("coinbase", "kraken")
    assert result.sample == sample_rel
    assert result.segments == 0
    assert result.captured_minutes == 1440
    assert result.pruned_days == ()
    assert result.pruned_reports == ()
    assert result.dropped_samples == ()
    assert result.site_bytes == _tree_bytes(site_data)


def test_minutes_by_venue_streams_the_day_raw_files_in_bounded_memory(
    replayed_root: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import tickvault.publish as publish_module

    real_iter_raw = publish_module.iter_raw
    calls: list[Path] = []

    def spy(path: str | Path) -> Iterator[RawMessage]:
        calls.append(Path(path))
        return real_iter_raw(path)

    monkeypatch.setattr(publish_module, "iter_raw", spy)
    minutes = minutes_by_venue(replayed_root, DATE)

    assert sorted(calls) == sorted(
        replayed_root / "raw" / f"venue={venue}" / f"date={DATE}"
        for venue in ("coinbase", "kraken")
    )
    expected = {_minute(11, m) for m in range(56, 60)} | {_minute(12, m) for m in range(2)}
    assert set(minutes) == {"coinbase", "kraken"}
    for venue in ("coinbase", "kraken"):
        assert minutes[venue] == expected


def test_minutes_by_venue_counts_only_delivered_messages(tmp_path: Path) -> None:
    root = tmp_path / "data"
    writer = RawWriter(root)
    try:
        for sequence, (hour, minute, kind) in enumerate(
            ((11, 56, "msg"), (11, 57, "control"), (11, 58, "msg"))
        ):
            writer.write(
                RawMessage(
                    venue="coinbase",
                    connection_id="conn-1",
                    ingest_seq=sequence,
                    recv_ts_ns=int(
                        datetime(2026, 10, 15, hour, minute, 5, tzinfo=UTC).timestamp()
                    )
                    * NS_PER_SECOND,
                    kind=kind,  # type: ignore[arg-type]
                    payload="{}",
                )
            )
    finally:
        writer.close()

    assert minutes_by_venue(root, DATE) == {
        "coinbase": {_minute(11, 56), _minute(11, 58)}
    }
    assert minutes_by_venue(tmp_path / "empty", DATE) == {}


def test_history_appends_and_stays_sorted(
    replayed_root: Path, tmp_path: Path
) -> None:
    site_data = tmp_path / "site-data"
    publish_day(replayed_root, DATE, site_data, generated_at=GENERATED_AT)
    first_digest = _load(site_data / "history.json")["days"][0]
    publish_day(replayed_root, "2026-10-16", site_data, generated_at=GENERATED_AT)
    publish_day(replayed_root, "2026-10-14", site_data, generated_at=GENERATED_AT)
    history = _load(site_data / "history.json")
    assert [day["date"] for day in history["days"]] == [
        "2026-10-14",
        "2026-10-15",
        "2026-10-16",
    ]
    assert history["days"][1] == first_digest
    assert history["days"][0]["venues"] == {}
    assert history["days"][2]["venues"] == {}

    # Re-publishing an existing date replaces its row instead of duplicating it.
    publish_day(replayed_root, DATE, site_data, generated_at=GENERATED_AT)
    again = _load(site_data / "history.json")
    assert [day["date"] for day in again["days"]] == [
        "2026-10-14",
        "2026-10-15",
        "2026-10-16",
    ]
    assert again["days"][1] == first_digest


def test_rerun_same_date_is_idempotent_except_generated_at(
    replayed_root: Path, tmp_path: Path
) -> None:
    site_data = tmp_path / "site-data"
    first = publish_day(replayed_root, DATE, site_data, generated_at=GENERATED_AT)
    digest_after_first = _tree_digest(site_data)
    second = publish_day(replayed_root, DATE, site_data, generated_at=GENERATED_AT)
    assert _tree_digest(site_data) == digest_after_first
    assert second == first

    later = "2026-12-22T03:30:00Z"
    publish_day(replayed_root, DATE, site_data, generated_at=later)
    digest_after_later = _tree_digest(site_data)
    changed = {
        name
        for name in set(digest_after_first) | set(digest_after_later)
        if digest_after_first.get(name) != digest_after_later.get(name)
    }
    assert changed == {"latest.json"}
    assert _load(site_data / "latest.json")["generated_at"] == later


def test_day_without_data_for_the_symbol_publishes_reports_and_null_sample(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    data_root = tmp_path / "data"
    _write_trades(data_root, venue="kraken", symbol="ETH-USD", date="2026-10-16", count=3)
    site_data = tmp_path / "site-data"

    result = publish_day(
        data_root, "2026-10-16", site_data, generated_at=GENERATED_AT
    )

    captured = capsys.readouterr().out
    assert "sample skipped" in captured
    assert "no BTC-USD rows on 2026-10-16" in captured
    latest = _load(site_data / "latest.json")
    assert latest["sample"] is None
    assert latest["venues"] == ["kraken"]
    assert latest["rows"] == 1
    assert latest["book_missing"] == 1
    assert latest["exit_code"] == 1
    assert result.sample is None
    assert result.exit_code == 1
    assert not (site_data / "samples" / "2026-10-16").exists()
    assert (site_data / "reports" / "qa-2026-10-16.json").is_file()
    assert (site_data / "reports" / "qa-2026-10-16.md").is_file()
    history = _load(site_data / "history.json")
    assert [day["date"] for day in history["days"]] == ["2026-10-16"]
    assert history["days"][0]["venues"]["kraken"]["messages"] == 3
    assert history["days"][0]["captured_minutes"] == 1440
    assert history["days"][0]["venues"]["kraken"]["day_share"] == 0.0


def test_day_with_no_data_at_all_publishes_zero_row_reports(
    tmp_path: Path,
) -> None:
    data_root = tmp_path / "data"
    data_root.mkdir()
    site_data = tmp_path / "site-data"

    result = publish_day(
        data_root, "2026-10-17", site_data, generated_at=GENERATED_AT
    )

    latest = _load(site_data / "latest.json")
    assert latest == {
        "date": "2026-10-17",
        "generated_at": GENERATED_AT,
        "source": "live",
        "rows": 0,
        "unexplained": 0,
        "book_missing": 0,
        "exit_code": 0,
        "venues": [],
        "sample": None,
    }
    report = _load(site_data / "reports" / "qa-2026-10-17.json")
    assert report["rows"] == []
    history = _load(site_data / "history.json")
    assert history["days"] == [
        {
            "date": "2026-10-17",
            "unexplained": 0,
            "book_missing": 0,
            "exit_code": 0,
            "segments": 0,
            "captured_minutes": 1440,
            "venues": {},
        }
    ]
    assert result.venues == ()
    assert result.sample is None


def test_unexplained_anomaly_is_reported_and_still_publishes(
    replayed_root: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    data_root = tmp_path / "data"
    shutil.copytree(replayed_root, data_root)
    _append_unexplained_gap(data_root)
    site_data = tmp_path / "site-data"

    result = publish_day(
        data_root, DATE, site_data, generated_at=GENERATED_AT
    )

    assert result.unexplained == 1
    assert result.exit_code == 1
    latest = _load(site_data / "latest.json")
    assert latest["unexplained"] == 1
    assert latest["exit_code"] == 1
    day = _load(site_data / "history.json")["days"][0]
    assert day["unexplained"] == 1
    assert day["exit_code"] == 1
    assert day["venues"]["coinbase"]["unexplained"] == 1
    assert day["venues"]["kraken"]["unexplained"] == 0
    report = _load(site_data / "reports" / f"qa-{DATE}.json")
    assert sum(int(row["unexplained"]) for row in report["rows"]) == 1

    capsys.readouterr()
    cli_site = tmp_path / "cli-site"
    code = publish_main(
        [
            "--data",
            str(data_root),
            "--date",
            DATE,
            "--site-data",
            str(cli_site),
        ]
    )
    out = capsys.readouterr().out
    assert code == 0
    assert "unexplained=1" in out
    assert _load(cli_site / "latest.json")["unexplained"] == 1


def test_segments_file_controls_captured_minutes_uptime_and_day_share(
    replayed_root: Path, tmp_path: Path
) -> None:
    segments = _write_segments(
        tmp_path / "segments.json",
        DATE,
        [
            (
                int(datetime(2026, 10, 15, 11, 56, 30, tzinfo=UTC).timestamp()) * NS_PER_SECOND,
                int(datetime(2026, 10, 15, 11, 58, 30, tzinfo=UTC).timestamp()) * NS_PER_SECOND,
            ),
            (
                int(datetime(2026, 10, 15, 12, 1, 30, tzinfo=UTC).timestamp()) * NS_PER_SECOND,
                int(datetime(2026, 10, 15, 12, 3, 30, tzinfo=UTC).timestamp()) * NS_PER_SECOND,
            ),
        ],
    )
    site_data = tmp_path / "site-data"

    result = publish_day(
        replayed_root,
        DATE,
        site_data,
        segments=segments,
        generated_at=GENERATED_AT,
    )

    # Minutes 11:56, 11:57, 11:58, 12:01, 12:02, 12:03 intersect the segments;
    # each venue delivered messages in 11:56..12:01, so 4 of 6 captured
    # minutes are up while all 6 active minutes count toward day_share.
    assert result.segments == 2
    assert result.captured_minutes == 6
    day = _load(site_data / "history.json")["days"][0]
    assert day["segments"] == 2
    assert day["captured_minutes"] == 6
    for venue in ("coinbase", "kraken"):
        stats = day["venues"][venue]
        assert stats["uptime"] == pytest.approx(4 / 6)
        assert stats["day_share"] == pytest.approx(6 / 1440)
    latest = _load(site_data / "latest.json")
    assert latest["date"] == DATE
    assert latest["sample"].startswith(f"samples/{DATE}/")


def test_full_day_segments_file_matches_no_segments_file(
    replayed_root: Path, tmp_path: Path
) -> None:
    segments = _write_segments(
        tmp_path / "segments.json",
        DATE,
        [
            (
                int(datetime(2026, 10, 15, 0, 0, tzinfo=UTC).timestamp()) * NS_PER_SECOND,
                int(datetime(2026, 10, 16, 0, 0, tzinfo=UTC).timestamp()) * NS_PER_SECOND,
            )
        ],
    )
    site_data = tmp_path / "site-data"
    result = publish_day(
        replayed_root,
        DATE,
        site_data,
        segments=segments,
        generated_at=GENERATED_AT,
    )
    assert result.segments == 1
    assert result.captured_minutes == 1440
    stats = _load(site_data / "history.json")["days"][0]["venues"]["coinbase"]
    assert stats["uptime"] == pytest.approx(6 / 1440)
    assert stats["day_share"] == pytest.approx(6 / 1440)


def test_cli_exit_codes_output_and_bad_arguments(
    replayed_root: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    site_data = tmp_path / "site-data"
    script = ROOT / "scripts" / "publish_daily.py"
    completed = subprocess.run(
        [
            sys.executable,
            str(script),
            "--data",
            str(replayed_root),
            "--date",
            DATE,
            "--site-data",
            str(site_data),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr
    assert "2026-10-15: published" in completed.stdout
    assert "rows=2" in completed.stdout
    assert "unexplained=0" in completed.stdout
    assert "window: dropped 0" in completed.stdout
    assert "size cap: dropped 0" in completed.stdout
    assert _load(site_data / "latest.json")["sample"] is not None

    base = ["--data", str(replayed_root), "--site-data", str(tmp_path / "bad")]
    cases = [
        ([*base, "--date", "2026-02-30"], 2, "valid calendar date"),
        ([*base, "--date", DATE, "--keep-days", "0"], 2, "--keep-days"),
        ([*base, "--date", DATE, "--max-mb", "0"], 2, "--max-mb"),
        ([*base, "--date", DATE, "--symbol", "  "], 2, "--symbol"),
        (
            [
                "--data",
                str(tmp_path / "missing"),
                "--date",
                DATE,
                "--site-data",
                str(tmp_path / "bad"),
            ],
            2,
            "data root not found",
        ),
        ([*base, "--date", DATE, "--segments", str(tmp_path / "missing.json")], 2, "segments"),
    ]
    for argv, expected, message in cases:
        capsys.readouterr()
        assert publish_main(argv) == expected, argv
        assert message in capsys.readouterr().err
        assert not (tmp_path / "bad").exists() or not any((tmp_path / "bad").iterdir())

    bad_json = tmp_path / "bad-segments.json"
    bad_json.write_text("{not json", encoding="utf-8")
    capsys.readouterr()
    assert publish_main([*base, "--date", DATE, "--segments", str(bad_json)]) == 1
    assert "segments" in capsys.readouterr().err

    wrong_date = _write_segments(
        tmp_path / "wrong-date.json",
        "2026-10-16",
        [
            (
                int(datetime(2026, 10, 15, 11, 0, tzinfo=UTC).timestamp()) * NS_PER_SECOND,
                int(datetime(2026, 10, 15, 12, 0, tzinfo=UTC).timestamp()) * NS_PER_SECOND,
            )
        ],
    )
    capsys.readouterr()
    assert publish_main([*base, "--date", DATE, "--segments", str(wrong_date)]) == 1
    assert "segments" in capsys.readouterr().err

    with pytest.raises(PublishUsageError):
        publish_day(replayed_root, DATE, tmp_path / "x", keep_days=0)
    with pytest.raises(PublishUsageError):
        publish_day(replayed_root, DATE, tmp_path / "x", max_mb=float("nan"))
    with pytest.raises(PublishError):
        publish_day(
            replayed_root,
            DATE,
            tmp_path / "x",
            segments=bad_json,
        )


def test_corrupt_history_is_a_processing_error(
    replayed_root: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    site_data = tmp_path / "site-data"
    (site_data / "reports").mkdir(parents=True)
    (site_data / "history.json").write_text("{broken", encoding="utf-8")
    capsys.readouterr()
    code = publish_main(
        ["--data", str(replayed_root), "--date", DATE, "--site-data", str(site_data)]
    )
    assert code == 1
    err = capsys.readouterr().err
    assert "history" in err
    assert (site_data / "history.json").read_text(encoding="utf-8") == "{broken"


def test_republished_day_replaces_the_sample_when_symbol_has_data(
    tmp_path: Path,
) -> None:
    """A day that gains rows later gets a fresh sample on the next run."""
    data_root = tmp_path / "data"
    data_root.mkdir()
    site_data = tmp_path / "site-data"
    publish_day(data_root, "2026-10-16", site_data, generated_at=GENERATED_AT)
    assert _load(site_data / "latest.json")["sample"] is None

    _write_trades(data_root, venue="kraken", symbol=SYMBOL, date="2026-10-16", count=4)
    result = publish_day(
        data_root, "2026-10-16", site_data, generated_at=GENERATED_AT
    )
    assert result.sample == "samples/2026-10-16/manifests/date=2026-10-16/manifest.json"
    assert verify_manifest(site_data / result.sample) == []
    latest = _load(site_data / "latest.json")
    assert latest["sample"] == result.sample
    assert latest["venues"] == ["kraken"]
    assert latest["exit_code"] == 1  # messages without a venue snapshot

    # Publishing an older date leaves the newer day's sample untouched.
    publish_day(data_root, "2026-10-15", site_data, generated_at=GENERATED_AT)
    history = _load(site_data / "history.json")
    assert [day["date"] for day in history["days"]] == ["2026-10-15", "2026-10-16"]
    assert (site_data / "samples" / "2026-10-16" / "sample.json").is_file()
    assert not (site_data / "samples" / "2026-10-15").exists()
