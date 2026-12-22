"""The daily sample is shortened, never fatal, when the hour is too large."""

from __future__ import annotations

import json
import random
from decimal import Decimal
from pathlib import Path

import pytest

from scripts.build_public_sample import build_sample
from scripts.publish_daily import main as publish_main
from tickvault.models import Trade
from tickvault.storage.manifest import verify_manifest
from tickvault.storage.parquet_writer import ParquetWriter
from tickvault.timeutil import parse_rfc3339_ns

DATE = "2026-10-15"
SYMBOL = "BTC-USD"
NS_PER_MINUTE = 60_000_000_000
TRADES_PER_MINUTE = 400
MIB = 1024 * 1024


@pytest.fixture(scope="module")
def hour_root(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """One full hour of hard-to-compress trades, so every cut has its own size."""
    root = tmp_path_factory.mktemp("hour") / "data"
    start = parse_rfc3339_ns(f"{DATE}T05:00:00Z")
    rng = random.Random(1)
    trades = [
        Trade(
            venue="kraken",
            symbol=SYMBOL,
            exchange_ts_ns=start + minute * NS_PER_MINUTE + index,
            recv_ts_ns=start + minute * NS_PER_MINUTE + index,
            connection_id="kraken-conn",
            ingest_seq=minute * TRADES_PER_MINUTE + index,
            trade_id=f"{rng.getrandbits(64):016x}",
            price=Decimal(rng.randrange(1, 10**12)) / 10**6,
            size=Decimal(rng.randrange(1, 10**12)) / 10**9,
            side="buy",
        )
        for minute in range(60)
        for index in range(TRADES_PER_MINUTE)
    ]
    writer = ParquetWriter(root)
    writer.write("trades", trades)
    writer.close()
    return root


@pytest.fixture(scope="module")
def sizes(hour_root: Path, tmp_path_factory: pytest.TempPathFactory) -> dict[int, int]:
    """Bytes of the sample tree at each cut length."""
    base = tmp_path_factory.mktemp("sizes")
    return {
        minutes: build_sample(
            data=hour_root,
            date=DATE,
            out=base / str(minutes),
            minutes=minutes,
        ).bytes
        for minutes in (60, 30, 15, 10, 5)
    }


def _publish(root: Path, site: Path, *extra: str) -> int:
    return publish_main(
        ["--data", str(root), "--date", DATE, "--site-data", str(site), *extra]
    )


@pytest.mark.parametrize(
    ("minutes", "next_larger"),
    [(60, None), (30, 60), (15, 30), (10, 15), (5, 10)],
)
def test_the_longest_cut_that_fits_is_published(
    hour_root: Path,
    sizes: dict[int, int],
    tmp_path: Path,
    minutes: int,
    next_larger: int | None,
) -> None:
    limit = (
        sizes[minutes] * 2
        if next_larger is None
        else (sizes[minutes] + sizes[next_larger]) // 2
    )
    site = tmp_path / "site"

    assert _publish(hour_root, site, "--sample-max-mb", str(limit / MIB)) == 0

    out = site / "samples" / DATE
    payload = json.loads((out / "sample.json").read_text(encoding="utf-8"))
    assert payload["minutes"] == minutes
    assert payload["rows"]["trades"] == minutes * TRADES_PER_MINUTE
    assert sum(p.stat().st_size for p in out.rglob("*") if p.is_file()) <= limit
    assert verify_manifest(out / "manifests" / f"date={DATE}" / "manifest.json") == []


def test_day_publishes_without_a_sample_when_five_minutes_do_not_fit(
    hour_root: Path,
    sizes: dict[int, int],
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    site = tmp_path / "site"
    assert _publish(hour_root, site) == 0
    assert (site / "samples" / DATE).is_dir()
    capsys.readouterr()

    limit = sizes[5] // 2
    assert _publish(hour_root, site, "--sample-max-mb", str(limit / MIB)) == 0

    assert "::warning::" in capsys.readouterr().out
    latest = json.loads((site / "latest.json").read_text(encoding="utf-8"))
    assert latest["sample"] is None
    assert list((site / "samples").iterdir()) == []
    assert (site / "reports" / f"qa-{DATE}.json").is_file()


@pytest.mark.parametrize("value", ["0", "-1", "nan", "inf"])
def test_bad_sample_limit_is_a_usage_error(
    hour_root: Path, tmp_path: Path, value: str
) -> None:
    site = tmp_path / "site"
    assert _publish(hour_root, site, "--sample-max-mb", value) == 2
    assert not site.exists()


def test_default_sample_limit_is_16_mib(
    hour_root: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen: list[float] = []

    def record(*args: object, **kwargs: float) -> object:
        seen.append(kwargs["max_mb"])
        return build_sample(*args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr("tickvault.publish.build_sample", record)
    assert _publish(hour_root, tmp_path / "site") == 0
    assert seen == [16.0]
