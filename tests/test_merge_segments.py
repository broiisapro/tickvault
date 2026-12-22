"""Tests for merging a day's segments (issue #156).

The segments are the recorded Coinbase and Kraken captures replayed through the
real pipeline, the second one received six hours later on new connections, the
way the next capture job of the same day would have recorded it.
"""

from __future__ import annotations

import dataclasses
import json
import shutil
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import pytest

from scripts.merge_segments import main
from tickvault.models import TABLES
from tickvault.pipeline import run_replay
from tickvault.qa.report import exit_code, run_qa, totals
from tickvault.rawio import iter_raw
from tickvault.storage.compact import compact
from tickvault.storage.raw_writer import RawWriter

FIXTURES = Path(__file__).resolve().parent / "fixtures"
DATE = "2026-10-15"
HOUR_NS = 3_600_000_000_000


def meta(
    segment: int, *, day: str = DATE, skipped: bool = False, messages: int = 7
) -> dict[str, Any]:
    start = 1_792_022_400_000_000_000 + (segment - 1) * 6 * HOUR_NS
    return {
        "segment": segment,
        "date": day,
        "start_ns": start,
        "end_ns": start if skipped else start + HOUR_NS,
        "skipped": skipped,
        "ingest_exit_code": None if skipped else 0,
        "venues": {"kraken": {"raw_messages": 0 if skipped else messages, "raw_bytes": 1}},
        "data_bytes": 1,
    }


def write_meta(directory: Path, document: dict[str, Any]) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "meta.json").write_text(json.dumps(document))


@pytest.fixture(scope="module")
def recorded(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """``segment-1`` and ``segment-2`` as the capture jobs upload them."""
    inputs = tmp_path_factory.mktemp("recorded")
    for segment in (1, 2):
        data = inputs / f"segment-{segment}/data"
        with RawWriter(data) as writer:
            for venue in ("coinbase", "kraken"):
                for message in iter_raw(FIXTURES / f"{venue}_btc_5m.jsonl.zst"):
                    writer.write(
                        dataclasses.replace(
                            message,
                            connection_id=f"{message.connection_id}-s{segment}",
                            recv_ts_ns=message.recv_ts_ns + (segment - 1) * 6 * HOUR_NS,
                        )
                    )
        run_replay(data / "raw", data)
        write_meta(data.parent, meta(segment))
    return inputs


def small(inputs: Path, name: str, document: dict[str, Any], files: dict[str, bytes]) -> None:
    """One hand-made segment, for the rules that do not depend on real rows."""
    write_meta(inputs / name, document)
    for relative, content in files.items():
        path = inputs / name / "data" / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)


def merge(inputs: Path, out: Path) -> int:
    argv = ["--inputs", str(inputs), "--out", str(out)]
    return main([*argv, "--segments", str(out.parent / f"{out.name}-segments.json")])


def tree(root: Path) -> dict[str, bytes]:
    return {
        path.relative_to(root).as_posix(): path.read_bytes()
        for path in sorted(root.rglob("*"))
        if path.is_file()
    }


def rows(root: Path, table: str) -> int:
    files = (root / "norm" / table).rglob("*.parquet")
    return sum(pq.ParquetFile(path).metadata.num_rows for path in files)


def test_rows_add_up_and_the_hand_off_is_clean(recorded: Path, tmp_path: Path) -> None:
    out = tmp_path / "root"
    assert merge(recorded, out) == 0

    inputs = [recorded / f"segment-{k}/data" for k in (1, 2)]
    counts = {table: rows(out, table) for table in TABLES}
    assert counts == {table: sum(rows(data, table) for data in inputs) for table in TABLES}
    assert counts["trades"] > 0

    single = totals(run_qa(inputs[0], DATE))
    merged = run_qa(out, DATE)
    assert exit_code(merged) == 0
    assert (totals(merged).unexplained, totals(merged).book_missing) == (0, 0)
    assert totals(merged).messages == 2 * single.messages

    # The unchanged compaction accepts the merged root and loses nothing.
    compact(out, DATE)
    assert {table: rows(out, table) for table in TABLES} == counts


def test_two_runs_are_identical_and_inputs_stay_untouched(recorded: Path, tmp_path: Path) -> None:
    before = tree(recorded)
    assert merge(recorded, tmp_path / "a") == 0
    assert merge(recorded, tmp_path / "b") == 0
    assert tree(tmp_path / "a") == tree(tmp_path / "b") != {}
    assert tree(recorded) == before
    first, second = (tmp_path / f"{name}-segments.json" for name in "ab")
    assert first.read_bytes() == second.read_bytes()


def test_segments_file_lists_the_day_in_order(tmp_path: Path) -> None:
    inputs = tmp_path / "in"
    small(inputs, "a", meta(3), {"raw/3": b"3"})
    small(inputs, "b", meta(1), {"raw/1": b"1"})
    small(inputs, "c", meta(2, skipped=True), {})
    assert merge(inputs, tmp_path / "out") == 0
    document = json.loads((tmp_path / "out-segments.json").read_text())
    assert document == {"date": DATE, "segments": [meta(1), meta(3)]}
    assert tree(tmp_path / "out") == {"raw/1": b"1", "raw/3": b"3"}


def test_a_skipped_segment_may_carry_another_date(tmp_path: Path) -> None:
    inputs = tmp_path / "in"
    small(inputs, "a", meta(1), {"raw/1": b"1"})
    small(inputs, "b", meta(2, day="2026-10-16", skipped=True), {})
    assert merge(inputs, tmp_path / "out") == 0


def test_identical_duplicates_are_accepted(tmp_path: Path) -> None:
    inputs = tmp_path / "in"
    small(inputs, "a", meta(1), {"norm/x.parquet": b"same"})
    shutil.copytree(inputs / "a", inputs / "a-again")
    assert merge(inputs, tmp_path / "out") == 0
    assert tree(tmp_path / "out") == {"norm/x.parquet": b"same"}
    # One recording uploaded twice is still one segment.
    assert json.loads((tmp_path / "out-segments.json").read_text())["segments"] == [meta(1)]


def test_conflicting_files_leave_no_output(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    inputs = tmp_path / "in"
    small(inputs, "a", meta(1), {"norm/a": b"fine", "norm/x": b"one"})
    small(inputs, "b", meta(2), {"norm/x": b"two"})
    assert merge(inputs, tmp_path / "out") == 1
    assert "norm/x" in capsys.readouterr().err
    assert [path.name for path in tmp_path.iterdir()] == ["in"]


def test_mixed_dates_fail(tmp_path: Path) -> None:
    inputs = tmp_path / "in"
    small(inputs, "a", meta(1), {"raw/1": b"1"})
    small(inputs, "b", meta(2, day="2026-10-16"), {"raw/2": b"2"})
    assert merge(inputs, tmp_path / "out") == 1
    assert [path.name for path in tmp_path.iterdir()] == ["in"]


@pytest.mark.parametrize("kind", ["empty", "skipped", "silent", "no meta", "broken meta"])
def test_no_usable_segment_fails(tmp_path: Path, kind: str) -> None:
    inputs = tmp_path / "in"
    inputs.mkdir()
    if kind == "skipped":
        small(inputs, "a", meta(1, skipped=True), {})
    elif kind == "silent":
        small(inputs, "a", meta(1, messages=0), {"raw/1": b"control lines only"})
    elif kind != "empty":
        small(inputs, "a", meta(1), {"raw/1": b"1"})
        path = inputs / "a/meta.json"
        path.unlink() if kind == "no meta" else path.write_text("{")
    assert merge(inputs, tmp_path / "out") == 1
    assert [path.name for path in tmp_path.iterdir()] == ["in"]


def test_a_segment_without_meta_does_not_cost_the_day(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    inputs = tmp_path / "in"
    small(inputs, "a", meta(1), {"raw/1": b"1"})
    small(inputs, "b", meta(2), {"raw/2": b"2"})
    (inputs / "b/meta.json").unlink()
    assert merge(inputs, tmp_path / "out") == 0
    assert tree(tmp_path / "out") == {"raw/1": b"1"}
    assert "::warning::" in capsys.readouterr().out


def test_files_are_linked_not_copied(tmp_path: Path) -> None:
    inputs = tmp_path / "in"
    small(inputs, "a", meta(1), {"raw/1": b"1"})
    assert merge(inputs, tmp_path / "out") == 0
    assert (tmp_path / "out/raw/1").samefile(inputs / "a/data/raw/1")


def test_bad_arguments_exit_2(tmp_path: Path) -> None:
    (tmp_path / "in").mkdir()
    (tmp_path / "full").mkdir()
    (tmp_path / "full/file").write_text("x")
    for inputs, out in (("missing", "out"), ("in", "full")):
        with pytest.raises(SystemExit) as caught:
            merge(tmp_path / inputs, tmp_path / out)
        assert caught.value.code == 2
    assert (tmp_path / "full/file").read_text() == "x"
