"""Tests for the 30-day window, the size cap and a 35-day end-to-end run (#160).

The multi-day fixture replays the recorded Coinbase and Kraken five-minute
fixtures with shifted timestamps into a temporary data root: each copied raw
envelope gets its ``recv_ts_ns`` moved by whole days and every RFC 3339
timestamp inside the venue payload is shifted by the same amount. The
committed fixtures are only read.
"""

from __future__ import annotations

import json
import re
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner

from scripts.publish_daily import main as publish_main
from tickvault.cli import app
from tickvault.models import RawMessage, Trade
from tickvault.pipeline import run_replay
from tickvault.publish import PublishError, publish_day
from tickvault.rawio import iter_raw
from tickvault.storage.parquet_writer import ParquetWriter
from tickvault.storage.raw_writer import RawWriter
from tickvault.timeutil import ns_to_iso, parse_rfc3339_ns

DAYS = 35
KEEP_DAYS = 30
FIRST_DAY = date(2026, 11, 1)
BASE_FIXTURE_DAY = date(2026, 10, 15)
NS_PER_SECOND = 1_000_000_000
NS_PER_DAY = 86_400 * NS_PER_SECOND
MIB = 1024 * 1024
TIMESTAMP_RE = re.compile(
    r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,9})?(?:Z|[+-]\d{2}:\d{2})"
)
"""RFC 3339 timestamps found inside a venue payload's JSON text."""


def _shift_timestamp(match: re.Match[str], delta_ns: int) -> str:
    return ns_to_iso(parse_rfc3339_ns(match.group(0)) + delta_ns)


def _shift_message(message: RawMessage, delta_ns: int) -> RawMessage:
    """Move one raw envelope (and its payload timestamps) by ``delta_ns``.

    Only the timestamp text is substituted in the payload string. Parsing and
    re-serialising the JSON would drop trailing zeros from the venue's decimal
    literals and break Kraken's checksum (decision A2), so every other byte
    stays exactly as recorded.
    """
    payload = message.payload
    if message.kind == "msg":
        payload = TIMESTAMP_RE.sub(
            lambda match: _shift_timestamp(match, delta_ns), payload
        )
    return RawMessage(
        venue=message.venue,
        connection_id=message.connection_id,
        ingest_seq=message.ingest_seq,
        recv_ts_ns=message.recv_ts_ns + delta_ns,
        kind=message.kind,
        payload=payload,
    )


@pytest.fixture(scope="module")
def shifted_days(
    tmp_path_factory: pytest.TempPathFactory,
    coinbase_5m_path: Path,
    kraken_5m_path: Path,
) -> tuple[Path, list[str]]:
    """A data root holding the fixtures shifted onto 35 consecutive days."""
    root = tmp_path_factory.mktemp("publish-window") / "data"
    root.mkdir()
    fixtures = [
        list(iter_raw(path)) for path in (coinbase_5m_path, kraken_5m_path)
    ]
    dates = [(FIRST_DAY + timedelta(days=offset)).isoformat() for offset in range(DAYS)]
    for offset, day in enumerate(dates):
        current = FIRST_DAY + timedelta(days=offset)
        delta_ns = (current - BASE_FIXTURE_DAY).days * NS_PER_DAY
        writer = RawWriter(root)
        try:
            for messages in fixtures:
                for message in messages:
                    writer.write(_shift_message(message, delta_ns))
        finally:
            writer.close()
        for venue in ("coinbase", "kraken"):
            run_replay(root / "raw" / f"venue={venue}" / f"date={day}", root)
    return root, dates


def _load(path: Path) -> dict[str, Any]:
    document: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    return document


def _tree_bytes(root: Path) -> int:
    return sum(path.stat().st_size for path in root.rglob("*") if path.is_file())


def _sample_dirs(site_data: Path) -> list[str]:
    samples = site_data / "samples"
    if not samples.is_dir():
        return []
    return sorted(path.name for path in samples.iterdir() if path.is_dir())


def _report_names(site_data: Path) -> list[str]:
    reports = site_data / "reports"
    if not reports.is_dir():
        return []
    return sorted(path.name for path in reports.iterdir() if path.is_file())


def _verify_manifest(manifest: Path) -> None:
    result = CliRunner().invoke(app, ["verify", "--manifest", str(manifest)])
    assert result.exit_code == 0, result.output


def test_thirty_five_days_keep_window_cap_history_order_and_verify(
    shifted_days: tuple[Path, list[str]],
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    data_root, dates = shifted_days
    site_data = tmp_path / "site-data"
    max_mb = 4.0
    max_bytes = int(max_mb * MIB)

    for index, day in enumerate(dates):
        code = publish_main(
            [
                "--data",
                str(data_root),
                "--date",
                day,
                "--site-data",
                str(site_data),
                "--keep-days",
                str(KEEP_DAYS),
                "--max-mb",
                str(max_mb),
            ]
        )
        output = capsys.readouterr().out
        assert code == 0, output
        assert f"{day}: published" in output
        assert "window: dropped " in output
        assert "size cap: dropped " in output
        assert _tree_bytes(site_data) <= max_bytes

        history = _load(site_data / "history.json")
        assert history["window_days"] == KEEP_DAYS
        expected_days = dates[max(0, index - (KEEP_DAYS - 1)) : index + 1]
        assert [entry["date"] for entry in history["days"]] == expected_days

        if index < 2:
            assert "size cap: dropped 0 sample(s)" in output
        else:
            assert "size cap: dropped 1 sample(s)" in output
            assert dates[index - 2] in output
        if index < KEEP_DAYS:
            assert "window: dropped 0 day(s)" in output
        else:
            assert "window: dropped 1 day(s)" in output
            assert dates[index - KEEP_DAYS] in output
            assert "2 report file(s), 0 sample(s)" in output

    kept_window = dates[-(KEEP_DAYS):]
    history = _load(site_data / "history.json")
    assert [entry["date"] for entry in history["days"]] == kept_window
    for entry in history["days"]:
        assert entry["segments"] == 0
        assert entry["captured_minutes"] == 1440
        assert entry["unexplained"] == 0
        assert entry["book_missing"] == 0
        assert entry["exit_code"] == 0
        assert sorted(entry["venues"]) == ["coinbase", "kraken"]
        for venue, stats in entry["venues"].items():
            assert stats["messages"] > 0
            assert stats["uptime"] == pytest.approx(6 / 1440)
            assert stats["day_share"] == pytest.approx(6 / 1440)
            expected_coverage = 1.0 if venue == "coinbase" else 0.9934
            assert stats["coverage"] == pytest.approx(expected_coverage)

    # Reports: exactly the 30 days inside the window, never dropped by the cap.
    expected_reports = sorted(
        [f"qa-{day}.json" for day in kept_window] + [f"qa-{day}.md" for day in kept_window]
    )
    assert _report_names(site_data) == expected_reports

    # The cap keeps only the newest samples; older ones were dropped oldest first.
    kept_samples = _sample_dirs(site_data)
    assert kept_samples == dates[-2:]
    assert (site_data / "samples" / dates[-3]).exists() is False
    latest = _load(site_data / "latest.json")
    assert latest["date"] == dates[-1]
    assert latest["sample"] == (
        f"samples/{dates[-1]}/manifests/date={dates[-1]}/manifest.json"
    )
    for day in kept_samples:
        _verify_manifest(
            site_data / "samples" / day / "manifests" / f"date={day}" / "manifest.json"
        )


def test_window_removes_old_history_reports_and_samples(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    data_root = tmp_path / "data"
    start = date(2026, 11, 1)
    days = [(start + timedelta(days=index)).isoformat() for index in range(7)]
    first_second = int(datetime(2026, 11, 1, 5, 0, tzinfo=UTC).timestamp())
    trades = [
        Trade(
            venue="kraken",
            symbol="BTC-USD",
            exchange_ts_ns=(first_second + index * 86_400) * NS_PER_SECOND + index,
            recv_ts_ns=(first_second + index * 86_400) * NS_PER_SECOND + index,
            connection_id="kraken-conn",
            ingest_seq=index,
            trade_id=f"trade-{index}",
            price=Decimal("100"),
            size=Decimal("1"),
            side="buy",
        )
        for index in range(len(days))
    ]
    writer = ParquetWriter(data_root)
    writer.write("trades", trades)
    writer.close()

    site_data = tmp_path / "site-data"
    outputs: dict[str, str] = {}
    for day in days:
        code = publish_main(
            [
                "--data",
                str(data_root),
                "--date",
                day,
                "--site-data",
                str(site_data),
                "--keep-days",
                "5",
            ]
        )
        assert code == 0
        outputs[day] = capsys.readouterr().out

    kept = days[2:]
    history = _load(site_data / "history.json")
    assert history["window_days"] == 5
    assert [entry["date"] for entry in history["days"]] == kept
    assert _sample_dirs(site_data) == kept
    assert _report_names(site_data) == sorted(
        [f"qa-{day}.json" for day in kept] + [f"qa-{day}.md" for day in kept]
    )

    first_prune = outputs[days[5]]
    assert "window: dropped 1 day(s)" in first_prune
    assert "2 report file(s), 1 sample(s)" in first_prune
    assert days[0] in first_prune
    assert "size cap: dropped 0 sample(s)" in first_prune
    second_prune = outputs[days[6]]
    assert "window: dropped 1 day(s)" in second_prune
    assert days[1] in second_prune
    assert not (site_data / "samples" / days[0]).exists()
    assert not (site_data / "samples" / days[1]).exists()
    assert not (site_data / "reports" / f"qa-{days[0]}.json").exists()
    assert not (site_data / "reports" / f"qa-{days[1]}.md").exists()
    assert _load(site_data / "latest.json")["date"] == days[6]
    for day in (kept[0], kept[-1]):
        _verify_manifest(
            site_data / "samples" / day / "manifests" / f"date={day}" / "manifest.json"
        )


def test_cap_drops_the_current_sample_and_never_drops_reports(
    shifted_days: tuple[Path, list[str]],
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    data_root, dates = shifted_days
    day = dates[-1]

    site_data = tmp_path / "site-data-tiny-cap"
    code = publish_main(
        [
            "--data",
            str(data_root),
            "--date",
            day,
            "--site-data",
            str(site_data),
            "--max-mb",
            "0.01",
        ]
    )
    output = capsys.readouterr().out
    assert code == 0, output
    assert "size cap: dropped 1 sample(s)" in output
    assert day in output
    assert not (site_data / "samples" / day).exists()
    assert _sample_dirs(site_data) == []
    latest = _load(site_data / "latest.json")
    assert latest["sample"] is None
    assert latest["date"] == day
    assert (site_data / "reports" / f"qa-{day}.json").is_file()
    assert (site_data / "reports" / f"qa-{day}.md").is_file()
    assert [entry["date"] for entry in _load(site_data / "history.json")["days"]] == [day]
    assert _tree_bytes(site_data) <= int(0.01 * MIB)

    # Reports inside the window are never dropped: when they alone exceed the
    # cap and every sample is gone, publishing fails instead.
    impossible = tmp_path / "site-data-impossible"
    with pytest.raises(PublishError):
        publish_day(
            data_root,
            day,
            impossible,
            max_mb=0.0001,
            generated_at=f"{day}T07:00:00Z",
        )
    assert (impossible / "reports" / f"qa-{day}.json").is_file()
    assert (impossible / "reports" / f"qa-{day}.md").is_file()
    assert _sample_dirs(impossible) == []
    assert _load(impossible / "latest.json")["sample"] is None
    assert [entry["date"] for entry in _load(impossible / "history.json")["days"]] == [day]

    cli_site = tmp_path / "site-data-impossible-cli"
    code = publish_main(
        [
            "--data",
            str(data_root),
            "--date",
            day,
            "--site-data",
            str(cli_site),
            "--max-mb",
            "0.0001",
        ]
    )
    assert code == 1
    assert "max-mb" in capsys.readouterr().err
    assert (cli_site / "reports" / f"qa-{day}.json").is_file()
