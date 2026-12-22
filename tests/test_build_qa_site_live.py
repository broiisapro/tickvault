"""Tests for the published site-data mode of :mod:`scripts.build_qa_site` (#162).

The synthetic site-data tree follows the C2 layout: ``latest.json``,
``history.json``, ``reports/qa-<date>.{json,md}`` and ``samples/<date>/...``
with a manifest, checksums and sample metadata. No publish code is imported.
"""

from __future__ import annotations

import hashlib
import json
import re
from datetime import date, timedelta
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import unquote, urlparse

import pytest

from scripts import build_qa_site
from tickvault.qa.metrics import QARow
from tickvault.qa.report import QAReport, to_json, to_markdown

_ROOT = Path(__file__).resolve().parents[1]
_VENUES = ("coinbase", "kraken")

# Recorded from a build of dashboard/sample with origin/main's builder before #162.
_ORIGIN_MAIN_DIGEST = {
    ".nojekyll": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    "index.html": "89f64b2e39b9bf68e39499ac600835c0ec4544eb410283208ebef212b890b278",
    "latest.json": "3645c4502a65375bf9b70edbcfb05b29c1cb4e8ac214a707e0af7648221d6a50",
    "qa-2026-10-15.html": "7999728c511d8d9717c1d33ffd3d7a1dbe87adde2bd9f1102044606b40d925fe",
    "qa-2026-10-15.json": "f641a5a500a28cb4aea680035af59d5742efdfd9d9d678dc2ee07e4c928d9871",
    "qa-2026-10-15.md": "fe0725145617cc858fcae83e855209af2a05252e5ce0830fc9542c2cfeea1ac7",
}


def _tree_digest(root: Path) -> dict[str, str]:
    return {
        path.relative_to(root).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in sorted(root.rglob("*"))
        if path.is_file()
    }


def _make_sample(day_dir: Path, day: str) -> None:
    partition = day_dir / "norm" / "trades" / "venue=coinbase" / f"date={day}" / "hour=17"
    partition.mkdir(parents=True)
    (partition / f"sample-{day}-17.parquet").write_bytes(f"parquet-{day}".encode())
    manifest_dir = day_dir / "manifests" / f"date={day}"
    manifest_dir.mkdir(parents=True)
    (manifest_dir / "manifest.json").write_text(
        json.dumps({"date": day, "files": [], "totals": {}}, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    (day_dir / "sample.json").write_text(
        json.dumps({"date": day, "hour": "17", "symbol": "BTC-USD"}, indent=2, sort_keys=True)
        + "\n",
        encoding="utf-8",
    )
    files = sorted(
        path for path in day_dir.rglob("*") if path.is_file() and path.name != "SHA256SUMS"
    )
    lines = [
        f"{hashlib.sha256(path.read_bytes()).hexdigest()}  {path.relative_to(day_dir).as_posix()}"
        for path in files
    ]
    (day_dir / "SHA256SUMS").write_text("\n".join(lines) + "\n", encoding="utf-8")


def _make_site_data(
    root: Path,
    n_days: int,
    *,
    window_days: int = 30,
    bad_index: int | None = 1,
    no_sample_index: int | None = 0,
) -> list[str]:
    start = date(2026, 11, 1)
    dates = [(start + timedelta(days=index)).isoformat() for index in range(n_days)]
    reports = root / "reports"
    samples = root / "samples"
    reports.mkdir(parents=True)
    samples.mkdir(parents=True)
    history_days: list[dict[str, object]] = []
    latest_payload: dict[str, object] | None = None
    for index, day in enumerate(dates):
        unexplained = 1 if bad_index is not None and index == bad_index else 0
        exit_code = 1 if unexplained > 0 else 0
        segments = 1 + (index % 4)
        captured_minutes = min(1440, 345 * segments)
        rows = [
            QARow(
                venue=venue,
                symbol="BTC-USD",
                date=day,
                messages=1000 + index + (100 if venue == "kraken" else 0),
                trades=10,
                book_deltas=100,
                venue_snapshots=2,
                gaps=unexplained,
                resyncs=0,
                checksum_failures=0,
                reconnects=0,
                invariant_violations=0,
                lag_p50_ms=1.0,
                lag_p99_ms=2.0,
                coverage=0.99 if venue == "coinbase" else 0.98,
                unexplained=unexplained,
                book_missing=False,
            )
            for venue in _VENUES
        ]
        report = QAReport(
            rows=tuple(rows), generated_from="/home/runner/work/tickvault/data", date=day
        )
        (reports / f"qa-{day}.json").write_text(to_json(report), encoding="utf-8")
        (reports / f"qa-{day}.md").write_text(to_markdown(report), encoding="utf-8")
        history_days.append(
            {
                "date": day,
                "unexplained": unexplained,
                "book_missing": 0,
                "exit_code": exit_code,
                "segments": segments,
                "captured_minutes": captured_minutes,
                "venues": {
                    "coinbase": {
                        "messages": 1000 + index,
                        "coverage": 0.99,
                        "uptime": 0.95,
                        "day_share": round(captured_minutes / 1440, 4),
                        "unexplained": unexplained,
                    },
                    "kraken": {
                        "messages": 2000 + index,
                        "coverage": 0.98,
                        "uptime": 0.90,
                        "day_share": round(captured_minutes / 1440, 4),
                        "unexplained": 0,
                    },
                },
            }
        )
        if index != no_sample_index:
            _make_sample(samples / day, day)
        if index == n_days - 1:
            sample = (
                None
                if index == no_sample_index
                else f"samples/{day}/manifests/date={day}/manifest.json"
            )
            latest_payload = {
                "date": day,
                "generated_at": "2026-12-21T08:00:00Z",
                "source": "live",
                "rows": len(rows),
                "unexplained": unexplained,
                "book_missing": 0,
                "exit_code": exit_code,
                "venues": list(_VENUES),
                "sample": sample,
            }
    (root / "history.json").write_text(
        json.dumps({"window_days": window_days, "days": history_days}, indent=2) + "\n",
        encoding="utf-8",
    )
    assert latest_payload is not None
    # Deliberately not the compact formatting a rebuild would produce.
    (root / "latest.json").write_text(json.dumps(latest_payload, indent=4) + "\n", encoding="utf-8")
    return dates


class _PageParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.references: list[str] = []
        self.scripts = 0

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag == "script":
            self.scripts += 1
        for name, value in attrs:
            if name in {"href", "src"} and value is not None:
                self.references.append(value)


def _assert_links_resolve(html_path: Path) -> None:
    parser = _PageParser()
    parser.feed(html_path.read_text(encoding="utf-8"))
    assert parser.scripts == 0, f"script tag in {html_path}"
    for reference in parser.references:
        parsed = urlparse(reference)
        assert parsed.scheme not in {"http", "https"} or reference.startswith(
            (build_qa_site.REPOSITORY_URL, build_qa_site.PAGES_URL)
        )
        assert not reference.startswith("/"), f"root-relative link {reference!r} in {html_path}"
        if parsed.scheme in {"http", "https", "mailto"} or not parsed.path:
            continue
        target = (html_path.parent / unquote(parsed.path)).resolve()
        assert target.is_file(), f"broken link {reference!r} in {html_path}"


def test_site_data_builds_pages_charts_samples_and_resolving_links(tmp_path: Path) -> None:
    site_data = tmp_path / "site-data"
    out = tmp_path / "site"
    dates = _make_site_data(site_data, 3, bad_index=1, no_sample_index=0)

    assert build_qa_site.main(["--site-data", str(site_data), "--out", str(out)]) == 0

    for day in dates:
        for suffix in (".html", ".json", ".md"):
            assert (out / f"qa-{day}{suffix}").is_file(), (day, suffix)
        assert (out / f"qa-{day}.json").read_bytes() == (
            site_data / "reports" / f"qa-{day}.json"
        ).read_bytes()
        assert (out / f"qa-{day}.md").read_bytes() == (
            site_data / "reports" / f"qa-{day}.md"
        ).read_bytes()
    assert (out / "index.html").is_file()
    assert (out / "history.html").is_file()
    assert (out / "samples" / "index.html").is_file()
    assert (out / ".nojekyll").read_text(encoding="utf-8") == ""
    assert (out / "latest.json").read_bytes() == (site_data / "latest.json").read_bytes()

    for day in dates[1:]:
        assert (out / "samples" / day / "sample.json").read_bytes() == (
            site_data / "samples" / day / "sample.json"
        ).read_bytes()
    assert not (site_data / "samples" / dates[0]).exists()

    index = (out / "index.html").read_text(encoding="utf-8")
    latest_day = dates[-1]
    assert f"Latest report &mdash; {latest_day}" in index
    assert "scheduled daily capture" in index
    assert "always-on" not in index.lower()
    assert "24/7" not in index
    assert "uptime of a server" not in index.lower()
    assert 'href="qa-' + latest_day + '.html"' in index
    assert 'href="history.html"' in index
    assert 'href="samples/index.html"' in index
    assert f'href="samples/{latest_day}/manifests/date={latest_day}/manifest.json"' in index
    assert index.count('role="img"') == len(_VENUES)
    assert index.count("<svg ") == len(_VENUES)
    assert index.count("<rect ") == 3 * len(_VENUES)
    assert 'aria-label="Day share for coinbase' in index
    assert 'aria-label="Day share for kraken' in index
    assert "2026-11-01" in index and latest_day in index

    history = (out / "history.html").read_text(encoding="utf-8")
    for head in (
        "Uptime during capture",
        "Day share",
        "Coverage",
        "Messages",
        "Captured hours",
        "Segments",
    ):
        assert head in history
    for day in dates:
        assert day in history
        assert f'href="qa-{day}.html"' in history
    bad_day = dates[1]
    assert re.search(rf'<tr class="bad">(?:(?!</tr>).)*{bad_day}', history, re.S)
    assert re.search(rf'<tr class="bad">(?:(?!</tr>).)*{bad_day}', index, re.S)
    assert "tr.bad td { background: #d3332a22; }" in history

    samples_index = (out / "samples" / "index.html").read_text(encoding="utf-8")
    assert f"samples/{dates[0]}/" not in samples_index
    for day in dates[1:]:
        command = (
            "tickvault verify --manifest https://tickvault.mokshsiruvani.com/"
            f"samples/{day}/manifests/date={day}/manifest.json"
        )
        assert command in samples_index
        for path in (out / "samples" / day).rglob("*"):
            if path.is_file():
                digest = hashlib.sha256(path.read_bytes()).hexdigest()
                assert digest in samples_index, (day, path)

    for html_file in out.rglob("*.html"):
        _assert_links_resolve(html_file)


def test_35_days_uses_window_and_two_builds_are_byte_identical(tmp_path: Path) -> None:
    site_data = tmp_path / "site-data"
    dates = _make_site_data(
        site_data, 35, window_days=30, bad_index=34, no_sample_index=5
    )
    first = tmp_path / "first"
    second = tmp_path / "second"

    build_qa_site.build_site_from_site_data(site_data, first)
    build_qa_site.build_site_from_site_data(site_data, second)

    assert _tree_digest(first) == _tree_digest(second)

    # Every history day has its report pages, even outside the displayed window.
    for day in dates:
        for suffix in (".html", ".json", ".md"):
            assert (first / f"qa-{day}{suffix}").is_file()
    history = (first / "history.html").read_text(encoding="utf-8")
    body = re.search(r"<tbody>(.*?)</tbody>", history, re.S)
    assert body is not None
    assert len(re.findall(r"<tr(?: class=\"bad\")?>", body.group(1))) == 30
    for old_day in dates[:5]:
        assert f'href="qa-{old_day}.html"' not in body.group(1)
    for day in dates[-30:]:
        assert f'href="qa-{day}.html"' in body.group(1)

    index = (first / "index.html").read_text(encoding="utf-8")
    assert index.count("<rect ") == 30 * len(_VENUES)
    assert "bad-note" in index
    assert re.search(rf'<tr class="bad">(?:(?!</tr>).)*{dates[-1]}', index, re.S)

    for html_file in first.rglob("*.html"):
        _assert_links_resolve(html_file)


def test_data_mode_output_is_byte_identical_to_origin_main(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(_ROOT)
    out = tmp_path / "site"
    assert build_qa_site.main(["--data", "dashboard/sample", "--out", str(out)]) == 0
    assert _tree_digest(out) == _ORIGIN_MAIN_DIGEST


def test_cli_rejects_both_modes(tmp_path: Path) -> None:
    with pytest.raises(SystemExit) as exc:
        build_qa_site.main(
            [
                "--data",
                str(tmp_path / "data"),
                "--site-data",
                str(tmp_path / "site-data"),
                "--out",
                str(tmp_path / "out"),
            ]
        )
    assert exc.value.code == 2
