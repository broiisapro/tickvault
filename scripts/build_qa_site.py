"""Build the static QA site published on GitHub Pages.

Usage::

    uv run python scripts/build_qa_site.py --site-data site-data --out site
    uv run python scripts/build_qa_site.py --data dashboard/sample --out site

``--site-data`` builds the public site from the published site-data tree
(layout in ``docs/epic-07-scheduled-capture.md``): ``index.html`` (latest day,
the 30-day table and one inline SVG chart per venue), ``history.html``,
``qa-<date>.{html,md,json}`` for every published day, ``samples/index.html`` plus
the published ``samples/**`` files, ``latest.json`` copied unchanged and
``.nojekyll``.

``--data`` is the unchanged Phase 1 fallback: for every UTC date with
normalized Parquet partitions under ``<data>/norm``, the script computes the
same per-day QA report as ``tickvault qa --date`` and writes
``qa-<date>.json``, ``qa-<date>.md`` and ``qa-<date>.html``. ``index.html``
shows the latest report and links every date; ``latest.json`` is the compact
machine-readable summary (``date``, ``source``, ``rows``, ``unexplained``,
``book_missing``, ``exit_code``).

Both modes are deterministic: no wall-clock timestamps are embedded, dates are
sorted, and two builds of the same tree are byte-identical. Only the standard
library and the ``tickvault`` package are used.
"""

from __future__ import annotations

import argparse
import hashlib
import html
import json
import re
import shutil
import sys
from collections.abc import Mapping, Sequence
from dataclasses import fields
from datetime import date as Date
from pathlib import Path
from urllib.parse import quote

from tickvault.qa.metrics import QARow
from tickvault.qa.report import QAReport, exit_code, run_qa, to_json, to_markdown, totals

REPOSITORY_URL = "https://github.com/broiisapro/tickvault"
"""Where the published site links back to."""

PAGES_URL = "https://broiisapro.github.io/tickvault"
"""Public GitHub Pages address used in the sample verification commands."""

_EXPLANATION = (
    "Gaps are sequence numbers missing from a venue feed; resyncs are "
    "recovery snapshots requested after an anomaly; checksum failures are "
    "Kraken book updates whose CRC32 checksum did not match; invariant "
    "violations are books that broke cross-side rules; and unexplained counts "
    "anomalies with no later resync for the same venue and symbol. A row is "
    "highlighted when it is unexplained or has messages but no venue snapshot."
)

_COLUMNS = tuple(field.name for field in fields(QARow))

_TOTAL_COLUMNS = (
    "messages",
    "trades",
    "book_deltas",
    "venue_snapshots",
    "gaps",
    "resyncs",
    "checksum_failures",
    "reconnects",
    "invariant_violations",
    "unexplained",
    "book_missing",
)

_STYLE = """\
:root { color-scheme: light dark; }
* { box-sizing: border-box; }
body { margin: 2rem auto; max-width: 76rem; padding: 0 1rem;
       font: 15px/1.5 system-ui, -apple-system, "Segoe UI", sans-serif; }
h1 { font-size: 1.4rem; margin-bottom: .25rem; }
h2 { font-size: 1.1rem; margin-top: 2rem; }
a { color: inherit; }
code { font-size: .9em; }
.muted { color: #767676; }
.table-wrap { overflow-x: auto; }
table { border-collapse: collapse; width: 100%; margin: 1rem 0;
        font-variant-numeric: tabular-nums; }
th, td { border: 1px solid #8886; padding: .25rem .5rem; text-align: right;
         white-space: nowrap; }
th:nth-child(-n+3), td:nth-child(-n+3) { text-align: left; }
tr.bad td { background: #d3332a22; }
tr.totals td { font-weight: 600; }
"""

_LIVE_STYLE = _STYLE + """\
nav { display: flex; flex-wrap: wrap; gap: 1rem; margin: .5rem 0 1rem; }
nav a { font-weight: 600; }
.summary { margin: .5rem 0; }
.bad-note { color: #b42318; font-weight: 600; }
.charts { display: grid; grid-template-columns: repeat(auto-fit, minmax(18rem, 1fr));
           gap: 1rem 1.5rem; margin: 1rem 0; }
figure.chart { margin: 0; }
figure.chart figcaption { font-weight: 600; margin-bottom: .25rem; }
svg.chart-svg { display: block; width: 100%; height: auto; }
svg.chart-svg text { fill: currentColor; font-size: 10px; }
pre { overflow-x: auto; padding: .5rem; border: 1px solid #8886; }
td code { white-space: nowrap; }
"""

_SCHEDULED_NOTE = (
    "TickVault uses scheduled daily capture on GitHub's hosted runners: each "
    "day covers only the captured share of the UTC day shown below, and the "
    "gaps between capture windows are expected."
)

_UPTIME_NOTE = (
    "Uptime during capture is the share of captured UTC minutes in which a "
    "venue delivered at least one raw message; day share is the number of "
    "minutes with at least one raw message divided by 1,440."
)


def _partition_dates(root: Path) -> list[str]:
    """Sorted ``YYYY-MM-DD`` partition dates present under ``root/norm``."""
    norm = root / "norm"
    if not norm.is_dir():
        return []
    dates: set[str] = set()
    for table_dir in norm.iterdir():
        if not table_dir.is_dir():
            continue
        for venue_dir in table_dir.glob("venue=*"):
            if not venue_dir.is_dir():
                continue
            for date_dir in venue_dir.glob("date=*"):
                day = date_dir.name.removeprefix("date=")
                try:
                    dates.add(Date.fromisoformat(day).isoformat())
                except ValueError:
                    continue
    return sorted(dates)


def _cell(value: object) -> str:
    return html.escape(str(value))


def _table_html(report: QAReport, *, scope_cols: bool = False) -> str:
    """The report as one HTML table with a totals row."""
    scope = ' scope="col"' if scope_cols else ""
    head = "".join(f"<th{scope}>{_cell(column)}</th>" for column in _COLUMNS)
    lines = ['<div class="table-wrap">', "<table>", f"<thead><tr>{head}</tr></thead>", "<tbody>"]
    for row in report.rows:
        classes = ' class="bad"' if row.unexplained > 0 or row.book_missing else ""
        cells = "".join(f"<td>{_cell(getattr(row, column))}</td>" for column in _COLUMNS)
        lines.append(f"<tr{classes}>{cells}</tr>")
    summed = totals(report)
    total_cells = []
    for column in _COLUMNS:
        if column == "venue":
            value: object = "TOTAL"
        elif column in _TOTAL_COLUMNS:
            value = getattr(summed, column)
        else:
            value = "-"
        total_cells.append(f"<td>{_cell(value)}</td>")
    lines.append(f'<tr class="totals">{"".join(total_cells)}</tr>')
    lines.extend(["</tbody>", "</table>", "</div>"])
    return "\n".join(lines)


def _page(title: str, body: str, *, style: str = _STYLE) -> str:
    return (
        "<!DOCTYPE html>\n"
        '<html lang="en">\n'
        "<head>\n"
        '<meta charset="utf-8">\n'
        '<meta name="viewport" content="width=device-width, initial-scale=1">\n'
        f"<title>{_cell(title)}</title>\n"
        f"<style>\n{style}</style>\n"
        "</head>\n"
        "<body>\n"
        f"{body}\n"
        "</body>\n"
        "</html>\n"
    )


def _source_line(source: str) -> str:
    return (
        f'<p class="muted">Source: <code>{_cell(source)}</code> &middot; '
        f'<a href="{REPOSITORY_URL}">Repository</a></p>'
    )


def _date_body(report: QAReport, day: str, source: str) -> str:
    return "\n".join(
        [
            f"<h1>TickVault data quality &mdash; {_cell(day)}</h1>",
            _source_line(source),
            '<p><a href="index.html">All reports</a></p>',
            _table_html(report),
        ]
    )


def _index_body(reports: dict[str, QAReport], source: str) -> str:
    lines = [
        "<h1>TickVault data quality</h1>",
        _source_line(source),
        f"<p>{_EXPLANATION}</p>",
    ]
    if reports:
        latest = max(reports)
        lines.append(f"<h2>Latest report &mdash; {_cell(latest)}</h2>")
        lines.append(
            f'<p><a href="qa-{_cell(latest)}.html">Open the {_cell(latest)} page</a> '
            f"&middot; exit code {exit_code(reports[latest])}</p>"
        )
        lines.append(_table_html(reports[latest]))
        lines.append("<h2>History</h2>")
        lines.append("<ul>")
        for day in sorted(reports, reverse=True):
            lines.append(f'<li><a href="qa-{_cell(day)}.html">{_cell(day)}</a></li>')
        lines.append("</ul>")
    else:
        lines.append("<p>No QA reports yet.</p>")
    return "\n".join(lines)


def _latest_payload(report: QAReport | None, source: str) -> dict[str, object]:
    if report is None:
        return {
            "date": None,
            "source": source,
            "rows": 0,
            "unexplained": 0,
            "book_missing": 0,
            "exit_code": 0,
        }
    summed = totals(report)
    return {
        "date": report.date,
        "source": source,
        "rows": len(report.rows),
        "unexplained": summed.unexplained,
        "book_missing": summed.book_missing,
        "exit_code": exit_code(report),
    }


def build_site(data: str | Path, out: str | Path) -> list[Path]:
    """Write the QA site for ``data`` into ``out``; return the written files."""
    root = Path(data)
    out_dir = Path(out)
    out_dir.mkdir(parents=True, exist_ok=True)
    source = str(root)
    reports = {day: run_qa(root, day) for day in _partition_dates(root)}
    written: list[Path] = []
    for day, report in reports.items():
        paths = {
            out_dir / f"qa-{day}.json": to_json(report),
            out_dir / f"qa-{day}.md": to_markdown(report),
            out_dir / f"qa-{day}.html": _page(
                f"TickVault QA {day}", _date_body(report, day, source)
            ),
        }
        for path, text in paths.items():
            path.write_text(text, encoding="utf-8")
            written.append(path)
    latest = reports[max(reports)] if reports else None
    latest_json = out_dir / "latest.json"
    latest_json.write_text(
        json.dumps(_latest_payload(latest, source), indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    written.append(latest_json)
    index = out_dir / "index.html"
    index.write_text(_page("TickVault data quality", _index_body(reports, source)), "utf-8")
    written.append(index)
    nojekyll = out_dir / ".nojekyll"
    nojekyll.write_text("", encoding="utf-8")
    written.append(nojekyll)
    return written


def _is_iso_date(value: object) -> bool:
    if not isinstance(value, str) or len(value) != 10:
        return False
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
        return False
    try:
        return Date.fromisoformat(value).isoformat() == value
    except ValueError:
        return False


def _as_int(value: object, default: int = 0) -> int:
    if isinstance(value, bool):
        return default
    if isinstance(value, int):
        return value
    if isinstance(value, float) and value.is_integer():
        return int(value)
    return default


def _as_float(value: object) -> float:
    if isinstance(value, bool):
        return 0.0
    if isinstance(value, int | float):
        return float(value)
    return 0.0


def _days_label(count: int) -> str:
    return "1 day" if count == 1 else f"{count} days"


def _nav(*, root: str = "") -> str:
    return (
        '<nav aria-label="Site pages">'
        f'<a href="{root}index.html">Latest</a>'
        f'<a href="{root}history.html">History</a>'
        f'<a href="{root}samples/index.html">Samples</a>'
        f'<a href="{REPOSITORY_URL}">Repository</a>'
        "</nav>"
    )


def _load_latest(path: Path) -> tuple[bytes, dict[str, object]]:
    raw = path.read_bytes()
    document = json.loads(raw.decode("utf-8"))
    if not isinstance(document, dict):
        raise ValueError(f"{path}: expected a JSON object")
    return raw, document


def _load_history(path: Path) -> tuple[int, list[dict[str, object]]]:
    if not path.is_file():
        return 30, []
    document = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(document, dict):
        raise ValueError(f"{path}: expected a JSON object")
    window = _as_int(document.get("window_days"), 30)
    if window <= 0:
        window = 30
    raw_days = document.get("days", [])
    if not isinstance(raw_days, list):
        raise ValueError(f"{path}: 'days' must be a list")
    by_date: dict[str, dict[str, object]] = {}
    for item in raw_days:
        if not isinstance(item, dict):
            continue
        day = item.get("date")
        if _is_iso_date(day) and isinstance(day, str):
            by_date[day] = item
    return window, [by_date[day] for day in sorted(by_date)]


def _history_venues(days: Sequence[Mapping[str, object]]) -> list[str]:
    venues: set[str] = set()
    for day in days:
        entries = day.get("venues")
        if isinstance(entries, dict):
            venues.update(venue for venue in entries if isinstance(venue, str))
    return sorted(venues)


def _load_report(path: Path, day: str) -> QAReport | None:
    if not path.is_file():
        return None
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(document, dict):
            return None
        raw_rows = document.get("rows")
        if not isinstance(raw_rows, list):
            return None
        rows: list[QARow] = []
        for raw_row in raw_rows:
            if not isinstance(raw_row, dict):
                return None
            rows.append(QARow(**{name: raw_row[name] for name in _COLUMNS}))
        date_value = document.get("date")
        report_date = str(date_value) if isinstance(date_value, str) else day
        generated_from = document.get("generated_from")
        return QAReport(
            rows=tuple(rows),
            generated_from=str(generated_from) if isinstance(generated_from, str) else "",
            date=report_date,
        )
    except (OSError, UnicodeDecodeError, json.JSONDecodeError, KeyError, TypeError, ValueError):
        return None


def _captured_hours(minutes: int) -> str:
    return f"{minutes / 60:.2f} h"


def _venue_cells(entry: object) -> list[str]:
    if not isinstance(entry, dict):
        return ["<td>-</td>"] * 4
    messages = _as_int(entry.get("messages"))
    coverage = _as_float(entry.get("coverage"))
    uptime = _as_float(entry.get("uptime"))
    day_share = _as_float(entry.get("day_share"))
    return [
        f"<td>{_cell(f'{uptime * 100:.1f}%')}</td>",
        f"<td>{_cell(f'{day_share * 100:.1f}%')}</td>",
        f"<td>{_cell(f'{coverage:.4f}')}</td>",
        f"<td>{_cell(f'{messages:,}')}</td>",
    ]


def _history_table(days: Sequence[Mapping[str, object]], venues: Sequence[str]) -> str:
    if not days:
        return "<p>No days have been published yet.</p>"
    lines = ['<div class="table-wrap">', "<table>"]
    if venues:
        first_head = [
            '<th scope="col" rowspan="2">Date</th>',
            '<th scope="col" rowspan="2">Segments</th>',
            '<th scope="col" rowspan="2">Captured hours</th>',
            '<th scope="col" rowspan="2">Unexplained</th>',
            '<th scope="col" rowspan="2">Report</th>',
        ]
        first_head.extend(
            f'<th scope="colgroup" colspan="4">{_cell(venue)}</th>' for venue in venues
        )
        second_head: list[str] = []
        for _venue in venues:
            second_head.extend(
                [
                    '<th scope="col">Uptime during capture</th>',
                    '<th scope="col">Day share</th>',
                    '<th scope="col">Coverage</th>',
                    '<th scope="col">Messages</th>',
                ]
            )
        lines.append(
            f"<thead><tr>{''.join(first_head)}</tr><tr>{''.join(second_head)}</tr></thead>"
        )
    else:
        plain = ["Date", "Segments", "Captured hours", "Unexplained", "Report"]
        plain_head = "".join(f'<th scope="col">{head}</th>' for head in plain)
        lines.append(f"<thead><tr>{plain_head}</tr></thead>")
    lines.append("<tbody>")
    for day in days:
        date_text = str(day.get("date", ""))
        segments = _as_int(day.get("segments"))
        captured_minutes = _as_int(day.get("captured_minutes"), 1440)
        unexplained = _as_int(day.get("unexplained"))
        exit_value = _as_int(day.get("exit_code"))
        book_missing = _as_int(day.get("book_missing"))
        bad = unexplained > 0 or exit_value != 0 or book_missing > 0
        row_open = '<tr class="bad">' if bad else "<tr>"
        cells = [
            f'<td><a href="qa-{_cell(date_text)}.html">{_cell(date_text)}</a></td>',
            f"<td>{segments}</td>",
            f'<td title="{captured_minutes} captured minutes">'
            f"{_cell(_captured_hours(captured_minutes))}</td>",
            f"<td>{unexplained}</td>",
            f'<td><a href="qa-{_cell(date_text)}.html">report</a></td>',
        ]
        venue_map = day.get("venues")
        for venue in venues:
            entry = venue_map.get(venue) if isinstance(venue_map, dict) else None
            cells.extend(_venue_cells(entry))
        lines.append(f"{row_open}{''.join(cells)}</tr>")
    lines.extend(["</tbody>", "</table>", "</div>"])
    return "\n".join(lines)


def _slug(value: str) -> str:
    slug = re.sub(r"[^a-z0-9]+", "-", value.lower()).strip("-")
    return slug or "venue"


def _venue_chart(days: Sequence[Mapping[str, object]], venue: str) -> str:
    width, height = 640, 150
    left, right, top, bottom = 44, 12, 12, 24
    plot_w = width - left - right
    plot_h = height - top - bottom
    count = len(days)
    slot_w = plot_w / count if count else plot_w
    bar_w = max(1.0, slot_w * 0.72)
    slug = _slug(venue)
    title_id = f"chart-{slug}-title"
    desc_id = f"chart-{slug}-desc"
    first_date = str(days[0].get("date", "")) if days else ""
    last_date = str(days[-1].get("date", "")) if days else ""
    label = f"Day share for {venue}: share of each UTC day with at least one raw message"
    parts = [
        f'<svg class="chart-svg" role="img" aria-labelledby="{title_id} {desc_id}" '
        f'aria-label="{html.escape(label, quote=True)}" viewBox="0 0 {width} {height}" '
        'xmlns="http://www.w3.org/2000/svg">',
        f'<title id="{title_id}">{_cell(label)}</title>',
        f'<desc id="{desc_id}">Bar chart of day share for {_cell(venue)} from '
        f"{_cell(first_date)} to {_cell(last_date)}; the values are also in the "
        "history table.</desc>",
    ]
    for fraction in (0.0, 0.5, 1.0):
        y = top + plot_h * (1.0 - fraction)
        parts.append(
            f'<line x1="{left}" y1="{y:.1f}" x2="{left + plot_w}" y2="{y:.1f}" '
            'stroke="#8886" stroke-width="1"/>'
        )
        parts.append(
            f'<text x="{left - 6}" y="{y + 3:.1f}" text-anchor="end">{int(fraction * 100)}%</text>'
        )
    baseline = top + plot_h
    for index, day in enumerate(days):
        date_text = str(day.get("date", ""))
        venue_map = day.get("venues")
        entry = venue_map.get(venue) if isinstance(venue_map, dict) else None
        raw_share = entry.get("day_share") if isinstance(entry, dict) else 0.0
        share = max(0.0, min(1.0, _as_float(raw_share)))
        bar_h = share * plot_h
        x = left + index * slot_w + (slot_w - bar_w) / 2
        y = baseline - bar_h
        parts.append(
            f'<rect x="{x:.2f}" y="{y:.2f}" width="{bar_w:.2f}" height="{bar_h:.2f}" '
            f'fill="#2563eb"><title>{_cell(date_text)}: {share * 100:.1f}%</title></rect>'
        )
    if count == 1:
        parts.append(
            f'<text x="{left + plot_w / 2:.1f}" y="{height - 6}" text-anchor="middle">'
            f"{_cell(first_date)}</text>"
        )
    elif count > 1:
        parts.append(
            f'<text x="{left}" y="{height - 6}" text-anchor="start">{_cell(first_date)}</text>'
        )
        parts.append(
            f'<text x="{left + plot_w}" y="{height - 6}" text-anchor="end">'
            f"{_cell(last_date)}</text>"
        )
    parts.append("</svg>")
    return "\n".join(parts)


def _charts_html(days: Sequence[Mapping[str, object]], venues: Sequence[str]) -> str:
    if not days or not venues:
        return "<p>No per-venue charts yet.</p>"
    figures = []
    for venue in venues:
        figures.append(
            '<figure class="chart">\n'
            f"{_venue_chart(days, venue)}\n"
            f"<figcaption>{_cell(venue)} &mdash; share of each UTC day with at least one "
            "raw message</figcaption>\n"
            "</figure>"
        )
    return '<div class="charts">\n' + "\n".join(figures) + "\n</div>"


def _live_date_body(report: QAReport | None, day: str, *, has_sample: bool) -> str:
    links = [
        f'<a href="qa-{_cell(day)}.md">Markdown</a>',
        f'<a href="qa-{_cell(day)}.json">JSON</a>',
    ]
    if has_sample:
        links.append(f'<a href="samples/index.html#samples-{_cell(day)}">Sample files</a>')
    lines = [
        f"<h1>TickVault data quality &mdash; {_cell(day)}</h1>",
        _nav(),
        f'<p class="muted">{_cell(_SCHEDULED_NOTE)}</p>',
        f'<p class="muted">{" &middot; ".join(links)}</p>',
    ]
    if report is None:
        lines.append("<p>No QA report rows were published for this day.</p>")
    else:
        lines.append(_table_html(report, scope_cols=True))
        lines.append(_source_line("published daily report"))
    return "\n".join(lines)


def _live_index_body(
    latest_doc: Mapping[str, object],
    latest_date: str | None,
    history_days: Sequence[Mapping[str, object]],
    window_days: int,
    venues: Sequence[str],
    latest_report: QAReport | None,
    latest_history: Mapping[str, object] | None,
    latest_sample_href: str | None,
) -> str:
    window = list(history_days[-window_days:])
    lines = [
        "<h1>TickVault data quality</h1>",
        _nav(),
        f"<p>{_cell(_SCHEDULED_NOTE)}</p>",
        f'<p class="muted">{_cell(_UPTIME_NOTE)}</p>',
    ]
    if latest_date is not None:
        unexplained = _as_int(latest_doc.get("unexplained"))
        book_missing = _as_int(latest_doc.get("book_missing"))
        exit_value = _as_int(latest_doc.get("exit_code"))
        rows_count = _as_int(latest_doc.get("rows"))
        generated_at = latest_doc.get("generated_at")
        generated_text = (
            f" &middot; generated {_cell(generated_at)}"
            if isinstance(generated_at, str)
            else ""
        )
        lines.append(f"<h2>Latest report &mdash; {_cell(latest_date)}</h2>")
        lines.append(
            f'<p class="summary">Exit code {exit_value} &middot; {unexplained} unexplained '
            f"&middot; {book_missing} missing book &middot; {rows_count} row(s){generated_text}</p>"
        )
        if unexplained > 0 or exit_value != 0 or book_missing > 0:
            lines.append(
                '<p class="bad-note">This report has unexplained anomalies, a missing book '
                "or a non-zero QA exit code.</p>"
            )
        report_links = (
            f'<a href="qa-{_cell(latest_date)}.html">Open the {_cell(latest_date)} report</a>'
            f' &middot; <a href="qa-{_cell(latest_date)}.md">Markdown</a>'
            f' &middot; <a href="qa-{_cell(latest_date)}.json">JSON</a>'
        )
        if latest_sample_href is not None:
            report_links += (
                f' &middot; <a href="{_cell(latest_sample_href)}">Daily sample manifest</a>'
            )
        lines.append(f"<p>{report_links}</p>")
        if latest_report is not None:
            lines.append(_table_html(latest_report, scope_cols=True))
        elif latest_history is not None:
            lines.append(_history_table([latest_history], venues))
        else:
            lines.append("<p>No QA report rows were published for the latest day.</p>")
    else:
        lines.append("<p>No days have been published yet.</p>")
    if window:
        lines.append(f"<h2>Day share &mdash; last {_days_label(len(window))}</h2>")
        lines.append(_charts_html(window, venues))
        lines.append(f"<h2>Last {_days_label(len(window))}</h2>")
        lines.append(_history_table(window, venues))
        lines.append(
            '<p><a href="history.html">History and column definitions</a> &middot; '
            '<a href="samples/index.html">Sample downloads and checksums</a></p>'
        )
    else:
        lines.append("<p>No days have been published yet.</p>")
    source = latest_doc.get("source")
    lines.append(_source_line(str(source) if isinstance(source, str) else "live"))
    return "\n".join(lines)


def _live_history_body(
    history_days: Sequence[Mapping[str, object]], window_days: int, venues: Sequence[str]
) -> str:
    window = list(history_days[-window_days:])
    lines = [
        "<h1>TickVault data quality history</h1>",
        _nav(),
        f"<p>{_cell(_SCHEDULED_NOTE)}</p>",
        f'<p class="muted">{_cell(_UPTIME_NOTE)} {_cell(_EXPLANATION)}</p>',
        _history_table(window, venues),
        '<p><a href="index.html">Latest report</a> &middot; '
        '<a href="samples/index.html">Sample downloads and checksums</a></p>',
    ]
    return "\n".join(lines)


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while chunk := handle.read(1 << 20):
            digest.update(chunk)
    return digest.hexdigest()


def _sample_days(samples_root: Path) -> list[Path]:
    if not samples_root.is_dir():
        return []
    return sorted(
        (
            path
            for path in samples_root.iterdir()
            if path.is_dir() and _is_iso_date(path.name)
        ),
        key=lambda path: path.name,
    )


def _samples_body(samples_root: Path) -> str:
    lines = [
        "<h1>TickVault public samples</h1>",
        _nav(root="../"),
        f"<p>{_cell(_SCHEDULED_NOTE)}</p>",
        "<p>Each sample is one symbol and one UTC hour from a captured day, with a "
        "manifest, checksums and the normalized Parquet tables. Verify a sample "
        "from a fresh clone of the repository with the command shown for its day.</p>",
    ]
    days = _sample_days(samples_root)
    if not days:
        lines.append("<p>No samples have been published yet.</p>")
        return "\n".join(lines)
    for day_dir in reversed(days):
        day = day_dir.name
        files = sorted(path for path in day_dir.rglob("*") if path.is_file())
        verify = (
            f"tickvault verify --manifest {PAGES_URL}/samples/{day}/"
            f"manifests/date={day}/manifest.json"
        )
        lines.append(f'<h2 id="samples-{_cell(day)}">{_cell(day)}</h2>')
        lines.append('<p>Verify the sample files from a fresh clone:</p>')
        lines.append(f"<pre><code>{_cell(verify)}</code></pre>")
        if not files:
            lines.append("<p>No files were published for this sample.</p>")
            continue
        lines.extend(
            [
                '<div class="table-wrap">',
                "<table>",
                '<thead><tr><th scope="col">File</th><th scope="col">Bytes</th>'
                '<th scope="col">SHA-256</th></tr></thead>',
                "<tbody>",
            ]
        )
        for path in files:
            relative = path.relative_to(day_dir).as_posix()
            display = f"samples/{day}/{relative}"
            href = quote(f"{day}/{relative}", safe="/=")
            lines.append(
                "<tr>"
                f'<td><a href="{_cell(href)}">{_cell(display)}</a></td>'
                f"<td>{path.stat().st_size:,}</td>"
                f"<td><code>{_sha256_file(path)}</code></td>"
                "</tr>"
            )
        lines.extend(["</tbody>", "</table>", "</div>"])
    return "\n".join(lines)


def build_site_from_site_data(site_data: str | Path, out: str | Path) -> list[Path]:
    """Build the public site from a published site-data tree into ``out``."""
    root = Path(site_data)
    out_dir = Path(out)
    if not root.is_dir():
        raise FileNotFoundError(f"site-data directory not found: {root}")
    latest_path = root / "latest.json"
    if not latest_path.is_file():
        raise FileNotFoundError(f"site-data has no latest.json: {latest_path}")
    latest_raw, latest_doc = _load_latest(latest_path)
    window_days, history_days = _load_history(root / "history.json")
    out_dir.mkdir(parents=True, exist_ok=True)
    written: list[Path] = []

    latest_out = out_dir / "latest.json"
    latest_out.write_bytes(latest_raw)
    written.append(latest_out)

    latest_value = latest_doc.get("date")
    latest_date = str(latest_value) if _is_iso_date(latest_value) else None
    history_by_date = {str(day["date"]): day for day in history_days}
    if latest_date is None and history_days:
        latest_date = str(history_days[-1]["date"])
    report_dates = sorted(set(history_by_date) | ({latest_date} if latest_date else set()))
    venues = _history_venues(history_days)

    source_samples = root / "samples"
    samples_out = out_dir / "samples"
    if source_samples.is_dir():
        shutil.copytree(source_samples, samples_out, dirs_exist_ok=True)
    else:
        samples_out.mkdir(parents=True, exist_ok=True)

    for day in report_dates:
        report_json_src = root / "reports" / f"qa-{day}.json"
        report_md_src = root / "reports" / f"qa-{day}.md"
        report = _load_report(report_json_src, day)
        json_out = out_dir / f"qa-{day}.json"
        if report_json_src.is_file():
            shutil.copyfile(report_json_src, json_out)
        else:
            fallback = {"date": day, "generated_from": "live", "rows": []}
            json_out.write_text(
                json.dumps(fallback, indent=2, sort_keys=True) + "\n", encoding="utf-8"
            )
        written.append(json_out)
        md_out = out_dir / f"qa-{day}.md"
        if report_md_src.is_file():
            shutil.copyfile(report_md_src, md_out)
        elif report is not None:
            md_out.write_text(to_markdown(report), encoding="utf-8")
        else:
            md_out.write_text(
                f"# TickVault QA {day}\n\nNo QA report was published for this day.\n",
                encoding="utf-8",
            )
        written.append(md_out)
        has_sample = (samples_out / day).is_dir()
        html_out = out_dir / f"qa-{day}.html"
        html_out.write_text(
            _page(
                f"TickVault QA {day}",
                _live_date_body(report, day, has_sample=has_sample),
                style=_LIVE_STYLE,
            ),
            encoding="utf-8",
        )
        written.append(html_out)

    latest_report = (
        _load_report(root / "reports" / f"qa-{latest_date}.json", latest_date)
        if latest_date is not None
        else None
    )
    latest_history = history_by_date.get(latest_date) if latest_date is not None else None
    latest_sample_href: str | None = None
    sample_value = latest_doc.get("sample")
    if isinstance(sample_value, str) and sample_value.startswith("samples/"):
        candidate = (out_dir / sample_value).resolve()
        if candidate.is_relative_to(out_dir.resolve()) and candidate.is_file():
            latest_sample_href = quote(sample_value, safe="/=")
    index_out = out_dir / "index.html"
    index_out.write_text(
        _page(
            "TickVault data quality",
            _live_index_body(
                latest_doc,
                latest_date,
                history_days,
                window_days,
                venues,
                latest_report,
                latest_history,
                latest_sample_href,
            ),
            style=_LIVE_STYLE,
        ),
        encoding="utf-8",
    )
    written.append(index_out)
    history_out = out_dir / "history.html"
    history_out.write_text(
        _page(
            "TickVault data quality history",
            _live_history_body(history_days, window_days, venues),
            style=_LIVE_STYLE,
        ),
        encoding="utf-8",
    )
    written.append(history_out)
    samples_index = samples_out / "index.html"
    samples_index.write_text(
        _page("TickVault public samples", _samples_body(samples_out), style=_LIVE_STYLE),
        encoding="utf-8",
    )
    written.append(samples_index)
    nojekyll = out_dir / ".nojekyll"
    nojekyll.write_text("", encoding="utf-8")
    written.append(nojekyll)
    return written


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--site-data",
        type=Path,
        default=None,
        help="Published site-data directory (latest.json, history.json, reports/, samples/).",
    )
    parser.add_argument(
        "--data",
        type=Path,
        default=None,
        help="Data root with a norm/ tree (fallback default: dashboard/sample).",
    )
    parser.add_argument(
        "--out",
        type=Path,
        default=Path("site"),
        help="Directory to write the static site into (default: site).",
    )
    args = parser.parse_args(argv)
    if args.site_data is not None and args.data is not None:
        parser.error("--data and --site-data are mutually exclusive")
    try:
        if args.site_data is not None:
            written = build_site_from_site_data(args.site_data, args.out)
        else:
            data_dir = args.data if args.data is not None else Path("dashboard/sample")
            written = build_site(data_dir, args.out)
    except (OSError, ValueError) as exc:
        print(f"build_qa_site: {exc}", file=sys.stderr)
        return 1
    date_pages = [
        path for path in written if path.name.startswith("qa-") and path.suffix == ".html"
    ]
    print(f"wrote {len(written)} files ({len(date_pages)} date page(s)) into {args.out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
