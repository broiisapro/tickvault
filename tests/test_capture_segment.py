"""Tests for the scheduled segment recorder (issue #155). No network: ingest is faked."""

from __future__ import annotations

import json
import subprocess
import sys
from collections.abc import Callable, Sequence
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest

from scripts.capture_segment import (
    INGEST_GRACE_SECONDS,
    clamp_segments,
    main,
    plan,
    run_ingest,
)
from tickvault.models import RawMessage
from tickvault.storage.raw_writer import RawWriter

ROOT = Path(__file__).resolve().parents[1]
DAY = date(2026, 12, 22)
VENUES = ("coinbase", "kraken", "bitfinex")


def at(hour: int, minute: int = 0, second: int = 0, *, day: int = 22) -> datetime:
    return datetime(2026, 12, day, hour, minute, second, tzinfo=UTC)


def ns(moment: datetime) -> int:
    return int(moment.timestamp()) * 1_000_000_000


# --- the window rule -----------------------------------------------------------------


def test_start_before_the_window_waits_for_it() -> None:
    result = plan(at(5, 50), 2, None, None, 345)
    assert (result.date, result.start, result.skipped) == (DAY, at(6), False)
    # The budget counts from the script's start, not from the window's.
    assert result.stop == at(5, 50) + timedelta(minutes=345)


def test_start_inside_the_window_begins_at_once_and_stops_before_its_end() -> None:
    result = plan(at(7, 15), 2, None, None, 345)
    assert (result.start, result.stop) == (at(7, 15), at(11, 59, 30))
    assert result.skipped is False


def test_start_after_the_window_is_skipped() -> None:
    result = plan(at(12, 0), 2, None, None, 345)
    assert result.skipped is True


@pytest.mark.parametrize("segment", [1, 2, 3, 4])
def test_each_segment_covers_its_quarter_of_the_day(segment: int) -> None:
    opening = datetime(2026, 12, 22, 6 * (segment - 1), tzinfo=UTC)
    result = plan(opening, segment, None, None, 1000)
    assert result.start == opening
    assert result.stop == opening + timedelta(hours=6, seconds=-30)


def test_scheduled_start_before_midnight_targets_the_next_day() -> None:
    result = plan(at(23, 47), 1, None, None, 345)
    assert (result.date, result.start) == (date(2026, 12, 23), at(0, day=23))
    assert result.stop == at(5, 32, day=23)


@pytest.mark.parametrize(
    ("now", "expected"),
    [(at(23, 29, 59), DAY), (at(23, 30), date(2026, 12, 23)), (at(0, 20), DAY)],
)
def test_default_date_switches_at_2330(now: datetime, expected: date) -> None:
    assert plan(now, 1, None, None, 345).date == expected


def test_explicit_date_wins_over_the_clock() -> None:
    result = plan(at(23, 47), 4, DAY, None, 345)
    assert (result.date, result.start, result.stop) == (DAY, at(23, 47), at(23, 59, 30))


def test_budget_shorter_than_the_window() -> None:
    result = plan(at(6), 2, None, None, 10)
    assert (result.start, result.stop) == (at(6), at(6, 10))


def test_budget_spent_before_the_window_opens_is_skipped() -> None:
    # Never sleep for hours only to have no time left to record.
    assert plan(at(5), 2, None, None, 60).skipped is True


@pytest.mark.parametrize(("second", "skipped"), [(30, False), (31, True)])
def test_less_than_a_minute_left_is_skipped(second: int, skipped: bool) -> None:
    assert plan(at(11, 58, second), 2, None, None, 345).skipped is skipped


def test_last_segment_never_crosses_midnight() -> None:
    assert plan(at(18), 4, None, None, 1000).stop == at(23, 59, 30)


def test_probe_ignores_the_window() -> None:
    result = plan(at(14, 3), 1, None, 5, 345)
    assert (result.date, result.start, result.stop) == (DAY, at(14, 3), at(14, 8))


def test_probe_stops_before_midnight_and_keeps_the_current_date() -> None:
    result = plan(at(23, 57), 1, None, 10, 345)
    assert (result.date, result.stop, result.skipped) == (DAY, at(23, 59, 30), False)


def test_probe_too_close_to_midnight_is_skipped() -> None:
    assert plan(at(23, 58, 31), 1, None, 5, 345).skipped is True


def test_probe_for_a_day_that_is_not_today_is_skipped() -> None:
    assert plan(at(0, 5), 2, date(2026, 12, 21), 5, 345).skipped is True


def test_probe_respects_the_budget() -> None:
    assert plan(at(1), 1, None, 500, 345).stop == at(6, 45)


# --- the recorder --------------------------------------------------------------------


class FakeClock:
    """A clock that only moves when the script sleeps or ingest "runs"."""

    def __init__(self, start: datetime) -> None:
        self.current = start
        self.slept: list[float] = []

    def now(self) -> datetime:
        return self.current

    def sleep(self, seconds: float) -> None:
        self.slept.append(seconds)
        self.current += timedelta(seconds=seconds)


def fake_ingest(
    clock: FakeClock, messages: dict[str, int], *, code: int = 0, calls: list[list[str]]
) -> Callable[[Sequence[str], float], int]:
    """An ingest stand-in that writes a real raw tree and advances the clock."""

    def run(command: Sequence[str], timeout: float) -> int:
        args = list(command)
        calls.append(args)
        out = Path(args[args.index("--out") + 1])
        with RawWriter(out) as writer:
            for venue in args[args.index("--venues") + 1].split(","):
                # Every connection starts with a control line, which is not venue data.
                for seq in range(messages.get(venue, 0) + 1):
                    writer.write(
                        RawMessage(
                            venue=venue,
                            connection_id=f"{venue}-1",
                            ingest_seq=seq,
                            recv_ts_ns=ns(clock.current) + seq,
                            kind="msg" if seq else "control",
                            payload='{"kind":"msg"}',
                        )
                    )
        clock.current += timedelta(seconds=float(args[args.index("--duration") + 1]))
        return code

    return run


def record(
    tmp_path: Path,
    clock: FakeClock,
    messages: dict[str, int],
    *extra: str,
    code: int = 0,
) -> tuple[int, dict[str, object], list[list[str]]]:
    calls: list[list[str]] = []
    meta = tmp_path / "out" / "meta.json"
    result = main(
        ["--segment", "1", "--data", str(tmp_path / "out/data"), "--meta", str(meta), *extra],
        now=clock.now,
        sleep=clock.sleep,
        run=fake_ingest(clock, messages, code=code, calls=calls),
    )
    return result, json.loads(meta.read_text()), calls


def test_meta_describes_the_recording(tmp_path: Path) -> None:
    clock = FakeClock(at(23, 47, day=21))
    messages = {"coinbase": 5, "kraken": 3, "bitfinex": 2}
    code, meta, calls = record(tmp_path, clock, messages)

    assert code == 0
    assert clock.slept == [13 * 60]
    assert set(meta) == {
        "segment",
        "date",
        "start_ns",
        "end_ns",
        "skipped",
        "ingest_exit_code",
        "venues",
        "data_bytes",
    }
    assert (meta["segment"], meta["date"], meta["skipped"]) == (1, "2026-12-22", False)
    assert (meta["start_ns"], meta["end_ns"]) == (ns(at(0)), ns(at(5, 32)))
    assert meta["ingest_exit_code"] == 0
    data = tmp_path / "out/data"
    venues = meta["venues"]
    assert isinstance(venues, dict)
    assert {venue: entry["raw_messages"] for venue, entry in venues.items()} == messages
    for venue, entry in venues.items():
        files = (data / "raw" / f"venue={venue}").rglob("*.zst")
        assert entry["raw_bytes"] == sum(path.stat().st_size for path in files) > 0
    assert meta["data_bytes"] == sum(p.stat().st_size for p in data.rglob("*") if p.is_file())

    (command,) = calls
    assert command[command.index("--duration") + 1] == str(5 * 3600 + 32 * 60)
    assert command[command.index("--max-gb") + 1] == "4"
    assert command[command.index("--symbols") + 1] == "BTC-USD,ETH-USD"


def test_time_lost_after_planning_shortens_the_recording(tmp_path: Path) -> None:
    clock = FakeClock(at(5, 50))
    oversleep = 100.0

    def sleep(seconds: float) -> None:
        clock.sleep(seconds + oversleep)

    calls: list[list[str]] = []
    main(
        ["--segment", "2", "--data", str(tmp_path / "d"), "--meta", str(tmp_path / "m.json")],
        now=clock.now,
        sleep=sleep,
        run=fake_ingest(clock, {"kraken": 1}, calls=calls),
    )
    assert calls[0][calls[0].index("--duration") + 1] == str(335 * 60 - 100)


def test_one_silent_venue_is_a_warning(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    clock = FakeClock(at(1))
    code, meta, _ = record(tmp_path, clock, {"coinbase": 4, "bitfinex": 1}, "--minutes", "5")
    assert code == 0
    venues = meta["venues"]
    assert isinstance(venues, dict)
    assert venues["kraken"]["raw_messages"] == 0
    warnings = [
        line for line in capsys.readouterr().out.splitlines() if line.startswith("::warning::")
    ]
    assert len(warnings) == 1
    assert "kraken" in warnings[0]


def test_all_silent_fails(tmp_path: Path) -> None:
    code, meta, _ = record(tmp_path, FakeClock(at(1)), {}, "--minutes", "5")
    assert code == 1
    assert meta["skipped"] is False


def test_failed_ingest_with_data_is_kept_and_reported(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    everything = dict.fromkeys(VENUES, 1)
    code, meta, _ = record(tmp_path, FakeClock(at(1)), everything, "--minutes", "5", code=3)
    assert code == 0
    assert meta["ingest_exit_code"] == 3
    assert "::warning::" in capsys.readouterr().out


def test_skipped_segment_records_nothing(tmp_path: Path) -> None:
    clock = FakeClock(at(5, 59))
    code, meta, calls = record(tmp_path, clock, {"kraken": 1})
    assert (code, meta["skipped"], calls, clock.slept) == (0, True, [], [])
    assert meta["ingest_exit_code"] is None
    assert meta["data_bytes"] == 0


def test_truncated_raw_file_still_counts_what_is_readable(tmp_path: Path) -> None:
    clock = FakeClock(at(1))
    inner = fake_ingest(clock, {"kraken": 3}, calls=[])

    def run(command: Sequence[str], timeout: float) -> int:
        code = inner(command, timeout)
        for path in tmp_path.rglob("coinbase-1*.zst"):
            path.write_bytes(path.read_bytes()[:-3])
        return code

    meta = tmp_path / "m.json"
    argv = ["--segment", "1", "--data", str(tmp_path / "d"), "--meta", str(meta), "--minutes", "5"]
    assert main(argv, now=clock.now, sleep=clock.sleep, run=run) == 0
    assert json.loads(meta.read_text())["venues"]["kraken"]["raw_messages"] == 3


@pytest.mark.parametrize(
    "extra",
    [
        ["--segment", "0"],
        ["--segment", "5"],
        ["--date", "2026-13-01"],
        ["--date", "20261222"],
        ["--minutes", "0"],
        ["--minutes", "nan"],
        ["--max-minutes", "-1"],
        ["--max-gb", "0"],
        ["--venues", "coinbase,nowhere"],
        ["--venues", ","],
        ["--symbols", ""],
    ],
)
def test_bad_arguments_exit_2(tmp_path: Path, extra: list[str]) -> None:
    argv = ["--segment", "1", "--data", str(tmp_path / "d"), "--meta", str(tmp_path / "m.json")]
    with pytest.raises(SystemExit) as caught:
        main([*argv, *extra])
    assert caught.value.code == 2
    assert list(tmp_path.iterdir()) == []


def test_existing_data_is_refused(tmp_path: Path) -> None:
    # Counts and sizes in the meta file must describe this segment only.
    (tmp_path / "d/raw").mkdir(parents=True)
    argv = ["--segment", "1", "--data", str(tmp_path / "d"), "--meta", str(tmp_path / "m.json")]
    with pytest.raises(SystemExit) as caught:
        main(argv)
    assert caught.value.code == 2


# --- resolving a workflow run ---------------------------------------------------------


@pytest.mark.parametrize(
    ("text", "segments"),
    [("1", 1), ("4", 4), (" 3 ", 3), ("0", 1), ("-2", 1), ("5", 4), ("999", 4)]
    + [(text, 1) for text in ("", "two", "2.5", "nan", "1;2")],
)
def test_clamp_segments(text: str, segments: int) -> None:
    assert clamp_segments(text) == segments


@pytest.mark.parametrize(
    ("now", "minutes", "expected"),
    [
        (at(23, 47), "", "2026-12-23"),
        (at(0, 40), "", "2026-12-22"),
        (at(23, 47), "5", "2026-12-22"),
    ],
)
def test_resolve_prints_the_outputs(
    now: datetime, minutes: str, expected: str, capsys: pytest.CaptureFixture[str]
) -> None:
    argv = ["resolve", "--segments=9", f"--minutes={minutes}", "--publish=true"]
    assert main(argv, now=lambda: now) == 0
    assert capsys.readouterr().out.splitlines() == [
        f"date={expected}",
        "segments=4",
        f"minutes={minutes}",
        "publish=true",
    ]


@pytest.mark.parametrize("extra", [["--minutes=soon"], ["--minutes=0"], ["--publish=yes"]])
def test_resolve_rejects_bad_input(extra: list[str], capsys: pytest.CaptureFixture[str]) -> None:
    # A mistyped probe must not turn into a six-hour recording.
    argv = ["resolve", "--segments=1", "--minutes=", "--publish=false", *extra]
    with pytest.raises(SystemExit) as caught:
        main(argv)
    assert caught.value.code == 2
    assert capsys.readouterr().out == ""


def test_run_ingest_returns_the_exit_code() -> None:
    assert run_ingest([sys.executable, "-c", "raise SystemExit(3)"], 30) == 3


def test_run_ingest_stops_a_hung_process() -> None:
    assert run_ingest([sys.executable, "-c", "import time; time.sleep(60)"], 0.01) != 0
    assert INGEST_GRACE_SECONDS >= 60


def test_runs_as_a_script() -> None:
    done = subprocess.run(
        [sys.executable, "scripts/capture_segment.py", "--help"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert done.returncode == 0
    assert "--max-minutes" in done.stdout
