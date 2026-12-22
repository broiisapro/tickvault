#!/usr/bin/env python3
"""Merge the segments recorded on one UTC day into one data root.

Each subdirectory of ``--inputs`` is one segment as ``scripts/capture_segment.py``
left it: ``data/`` (``raw/`` and ``norm/``) next to ``meta.json``::

    uv run python scripts/merge_segments.py \\
        --inputs segments --out day --segments segments.json

The output holds the files of every segment under their own relative paths. File
names carry the connection id, so segments do not collide; the same path may
appear twice only with identical bytes. Files are hard-linked where the file
system allows it, so merging needs no extra disk space.

``--segments`` receives ``{"date", "segments": [<meta objects, ascending>]}``.
Skipped segments are left out. A directory without a readable ``meta.json`` is
left out with a ``::warning::`` line, because nothing says when it was recorded.
The pause between two segments is not filled or hidden: it shows as the time no
segment covers.

The output is assembled next to ``--out`` and moved into place at the end, so a
refused merge leaves nothing behind. Exit code: 0 when merged; 1 when segments
disagree about the date or about a file, or when no segment holds any venue
message; 2 for bad arguments.
"""

from __future__ import annotations

import argparse
import filecmp
import json
import os
import shutil
import sys
import tempfile
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

_LAYERS = ("raw", "norm")


class MergeError(RuntimeError):
    """The segments cannot become one data root."""


@dataclass(frozen=True, slots=True)
class Segment:
    """One recorded segment: its meta document and its data root."""

    meta: dict[str, Any]
    data: Path

    @property
    def order(self) -> tuple[int, int]:
        return (self.meta["segment"], self.meta["start_ns"])

    @property
    def messages(self) -> int:
        return sum(venue["raw_messages"] for venue in self.meta["venues"].values())


def merge_segments(inputs: Path, out: Path, segments_file: Path) -> int:
    """Merge every segment under ``inputs`` and return the number of files in ``out``."""
    segments = _load_segments(inputs)
    if not any(segment.messages for segment in segments):
        raise MergeError(f"no usable segment under {inputs}")
    dates = sorted({segment.meta["date"] for segment in segments})
    if len(dates) > 1:
        raise MergeError(f"segments of different dates: {', '.join(dates)}")

    out.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=f".{out.name}-", dir=out.parent) as scratch:
        root = Path(scratch) / "root"
        root.mkdir()
        files = sum(_add_files(segment.data, root) for segment in segments)
        if out.exists():
            out.rmdir()  # Checked to be empty; replacing it keeps the move atomic.
        root.rename(out)

    metas: list[dict[str, Any]] = []
    for segment in segments:
        if segment.meta not in metas:
            metas.append(segment.meta)
    segments_file.parent.mkdir(parents=True, exist_ok=True)
    document = {"date": dates[0], "segments": metas}
    segments_file.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
    return files


def _load_segments(inputs: Path) -> list[Segment]:
    segments = []
    for directory in sorted(path for path in inputs.iterdir() if path.is_dir()):
        try:
            segment = Segment(
                json.loads((directory / "meta.json").read_bytes()), directory / "data"
            )
            if segment.meta["skipped"]:
                print(f"{directory.name}: skipped by its recorder")
                continue
            # Read here so that an incomplete document is rejected as a whole.
            print(f"{directory.name}: {segment.meta['date']}, {segment.messages} messages")
            _ = segment.order
        except (OSError, ValueError, KeyError, TypeError, AttributeError) as exc:
            print(f"::warning::{directory.name}: ignored, unreadable meta.json: {exc!r}")
            continue
        segments.append(segment)
    return sorted(segments, key=lambda segment: segment.order)


def _add_files(data: Path, root: Path) -> int:
    """Link the files of one segment into ``root``; return how many were new."""
    added = 0
    for layer in _LAYERS:
        for source in sorted(path for path in (data / layer).rglob("*") if path.is_file()):
            relative = source.relative_to(data)
            target = root / relative
            if target.exists():
                if not filecmp.cmp(source, target, shallow=False):
                    raise MergeError(f"two segments disagree about {relative.as_posix()}")
                continue
            target.parent.mkdir(parents=True, exist_ok=True)
            try:
                os.link(source, target)
            except OSError:
                shutil.copy2(source, target)
            added += 1
    return added


def main(argv: Sequence[str] | None = None) -> int:
    """Command-line entry point."""
    parser = argparse.ArgumentParser(description="Merge a day's segments into one data root.")
    parser.add_argument("--inputs", type=Path, required=True, help="directory of segments")
    parser.add_argument("--out", type=Path, required=True, help="new data root")
    parser.add_argument("--segments", type=Path, required=True, help="segments.json to write")
    args = parser.parse_args(argv)
    if not args.inputs.is_dir():
        parser.error(f"--inputs is not a directory: {args.inputs}")
    if args.out.exists() and (not args.out.is_dir() or any(args.out.iterdir())):
        parser.error(f"--out must be a new or empty directory: {args.out}")
    try:
        files = merge_segments(args.inputs, args.out, args.segments)
    except MergeError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    print(f"merged {files} files into {args.out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
