#!/usr/bin/env python3
"""Check that the published latest.json is fresh and QA-clean.

Fetches ``latest.json`` (by default from the public GitHub Pages address),
parses ``generated_at`` and exits non-zero with a clear message when the
report is older than ``--max-age-hours`` (default 36), or when
``unexplained > 0`` or ``exit_code != 0``. Uses only the standard library so
the freshness workflow needs no dependency installation.
"""

from __future__ import annotations

import argparse
import json
import sys
import urllib.error
import urllib.request
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

LATEST_URL = "https://broiisapro.github.io/tickvault/latest.json"
MAX_AGE_HOURS = 36.0
DEFAULT_TIMEOUT = 30.0


class FreshnessError(RuntimeError):
    """The latest report could not be fetched or parsed."""


@dataclass(frozen=True, slots=True)
class CheckResult:
    """Outcome of one freshness check."""

    ok: bool
    reasons: tuple[str, ...]
    summary: str


def fetch_latest(url: str, *, timeout: float = DEFAULT_TIMEOUT) -> object:
    """Fetch and decode ``url`` as JSON; raise :class:`FreshnessError` on failure."""
    try:
        request = urllib.request.Request(url, headers={"User-Agent": "tickvault-freshness"})
        with urllib.request.urlopen(request, timeout=timeout) as response:
            payload = response.read()
    except urllib.error.HTTPError as exc:
        raise FreshnessError(f"HTTP {exc.code} fetching {url}: {exc.reason}") from exc
    except (urllib.error.URLError, TimeoutError, OSError, ValueError) as exc:
        raise FreshnessError(f"cannot fetch {url}: {exc}") from exc
    try:
        return json.loads(payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise FreshnessError(f"malformed JSON from {url}: {exc}") from exc


def _parse_generated_at(document: dict[str, object]) -> tuple[str, datetime]:
    raw = document.get("generated_at")
    if not isinstance(raw, str):
        raise FreshnessError("latest.json has no generated_at string")
    try:
        parsed = datetime.fromisoformat(raw)
    except ValueError as exc:
        raise FreshnessError(f"malformed generated_at {raw!r}: {exc}") from exc
    if parsed.tzinfo is None:
        raise FreshnessError(f"generated_at is not timezone-aware: {raw!r}")
    return raw, parsed.astimezone(UTC)


def _require_int(document: dict[str, object], name: str) -> int:
    value = document.get(name)
    if isinstance(value, bool) or not isinstance(value, int):
        raise FreshnessError(f"latest.json {name} must be an integer, got {value!r}")
    return value


def evaluate(
    document: object, *, now: datetime, max_age_hours: float = MAX_AGE_HOURS
) -> CheckResult:
    """Evaluate a parsed ``latest.json`` document against ``now``."""
    if not isinstance(document, dict):
        raise FreshnessError("latest.json is not a JSON object")
    raw_generated, generated_at = _parse_generated_at(document)
    unexplained = _require_int(document, "unexplained")
    exit_code = _require_int(document, "exit_code")
    age = now.astimezone(UTC) - generated_at
    age_hours = age.total_seconds() / 3600.0
    reasons: list[str] = []
    if age > timedelta(hours=max_age_hours):
        reasons.append(
            f"stale: generated_at {raw_generated} is {age_hours:.1f} h old "
            f"(limit {max_age_hours:g} h)"
        )
    if unexplained > 0:
        reasons.append(f"unclean: unexplained={unexplained}")
    if exit_code != 0:
        reasons.append(f"unclean: exit_code={exit_code}")
    date_value = document.get("date")
    date_text = date_value if isinstance(date_value, str) else "unknown"
    summary = (
        f"date={date_text} generated_at={raw_generated} age={age_hours:.1f} h "
        f"unexplained={unexplained} exit_code={exit_code}"
    )
    return CheckResult(ok=not reasons, reasons=tuple(reasons), summary=summary)


def _utcnow() -> datetime:
    return datetime.now(UTC)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default=LATEST_URL, help="latest.json URL to check.")
    parser.add_argument(
        "--max-age-hours",
        type=float,
        default=MAX_AGE_HOURS,
        help=f"maximum age of generated_at in hours (default: {MAX_AGE_HOURS:g}).",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=DEFAULT_TIMEOUT,
        help=f"HTTP timeout in seconds (default: {DEFAULT_TIMEOUT:g}).",
    )
    args = parser.parse_args(argv)
    if args.max_age_hours <= 0:
        parser.error("--max-age-hours must be positive")
    if args.timeout <= 0:
        parser.error("--timeout must be positive")
    try:
        document = fetch_latest(args.url, timeout=args.timeout)
        result = evaluate(document, now=_utcnow(), max_age_hours=args.max_age_hours)
    except FreshnessError as exc:
        print(f"freshness: FAILED: {exc}", file=sys.stderr)
        return 1
    if result.ok:
        print(f"freshness: OK: {result.summary}")
        return 0
    print(f"freshness: FAILED: {result.summary}", file=sys.stderr)
    for reason in result.reasons:
        print(f"freshness: {reason}", file=sys.stderr)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
