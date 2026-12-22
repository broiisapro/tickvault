"""Tests for scripts/check_freshness.py and .github/workflows/freshness.yml (#164).

All checks use a fixed clock and fake HTTP responses; nothing touches the
network.
"""

from __future__ import annotations

import urllib.error
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
import yaml

from scripts import check_freshness

_ROOT = Path(__file__).resolve().parents[1]
_WORKFLOW_PATH = _ROOT / ".github" / "workflows" / "freshness.yml"
_NOW = datetime(2026, 12, 22, 12, 0, tzinfo=UTC)


def _document(**overrides: object) -> dict[str, object]:
    payload: dict[str, object] = {
        "date": "2026-12-22",
        "generated_at": "2026-12-22T08:00:00Z",
        "source": "live",
        "rows": 4,
        "unexplained": 0,
        "book_missing": 0,
        "exit_code": 0,
        "venues": ["coinbase", "kraken"],
        "sample": "samples/2026-12-22/manifests/date=2026-12-22/manifest.json",
    }
    payload.update(overrides)
    return payload


class _FakeResponse:
    def __init__(self, payload: bytes) -> None:
        self._payload = payload

    def read(self) -> bytes:
        return self._payload

    def __enter__(self) -> _FakeResponse:
        return self

    def __exit__(self, *exc: object) -> bool:
        return False


def test_fresh_document_passes_at_and_below_limit() -> None:
    result = check_freshness.evaluate(_document(), now=_NOW)
    assert result.ok
    assert result.reasons == ()
    assert "date=2026-12-22" in result.summary
    assert "unexplained=0" in result.summary

    exact_limit = check_freshness.evaluate(
        _document(generated_at="2026-12-21T00:00:00Z"), now=_NOW
    )
    assert exact_limit.ok


def test_stale_document_fails_and_cli_exits_nonzero(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    stale = _document(generated_at="2026-12-20T23:00:00Z")
    result = check_freshness.evaluate(stale, now=_NOW)
    assert not result.ok
    assert any(reason.startswith("stale:") and "37.0 h" in reason for reason in result.reasons)
    assert not any(reason.startswith("unclean:") for reason in result.reasons)

    monkeypatch.setattr(check_freshness, "fetch_latest", lambda url, timeout=30.0: stale)
    monkeypatch.setattr(check_freshness, "_utcnow", lambda: _NOW)
    assert check_freshness.main(["--max-age-hours", "36"]) == 1
    captured = capsys.readouterr()
    assert "FAILED" in captured.err
    assert "stale:" in captured.err
    assert "limit 36 h" in captured.err


def test_fresh_cli_exits_zero(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(check_freshness, "fetch_latest", lambda url, timeout=30.0: _document())
    monkeypatch.setattr(check_freshness, "_utcnow", lambda: _NOW)
    assert check_freshness.main([]) == 0
    captured = capsys.readouterr()
    assert "freshness: OK:" in captured.out
    assert captured.err == ""


@pytest.mark.parametrize(
    ("overrides", "expected"),
    [
        ({"unexplained": 2}, "unclean: unexplained=2"),
        ({"exit_code": 1}, "unclean: exit_code=1"),
        ({"unexplained": 1, "exit_code": 1}, "unclean: unexplained=1"),
    ],
)
def test_unclean_document_fails(overrides: dict[str, object], expected: str) -> None:
    result = check_freshness.evaluate(_document(**overrides), now=_NOW)
    assert not result.ok
    assert expected in result.reasons
    assert not any(reason.startswith("stale:") for reason in result.reasons)


def test_unclean_exit_code_cli_message(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(
        check_freshness, "fetch_latest", lambda url, timeout=30.0: _document(exit_code=1)
    )
    monkeypatch.setattr(check_freshness, "_utcnow", lambda: _NOW)
    assert check_freshness.main([]) == 1
    captured = capsys.readouterr()
    assert "FAILED" in captured.err
    assert "unclean: exit_code=1" in captured.err


def test_malformed_json_fails_with_clear_message(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def fake_urlopen(request: object, timeout: float = 0.0) -> _FakeResponse:
        return _FakeResponse(b"{not json")

    monkeypatch.setattr(check_freshness.urllib.request, "urlopen", fake_urlopen)
    with pytest.raises(check_freshness.FreshnessError, match="malformed JSON"):
        check_freshness.fetch_latest("https://example.test/latest.json")
    assert check_freshness.main(["--url", "https://example.test/latest.json"]) == 1
    assert "malformed JSON" in capsys.readouterr().err


def test_malformed_fields_fail() -> None:
    with pytest.raises(check_freshness.FreshnessError, match="generated_at"):
        check_freshness.evaluate(_document(generated_at="yesterday"), now=_NOW)
    with pytest.raises(check_freshness.FreshnessError, match="generated_at"):
        check_freshness.evaluate(_document(generated_at="2026-12-22T08:00:00"), now=_NOW)
    with pytest.raises(check_freshness.FreshnessError, match="unexplained"):
        check_freshness.evaluate(_document(unexplained="0"), now=_NOW)
    with pytest.raises(check_freshness.FreshnessError, match="exit_code"):
        check_freshness.evaluate(_document(exit_code=None), now=_NOW)
    with pytest.raises(check_freshness.FreshnessError, match="JSON object"):
        check_freshness.evaluate([], now=_NOW)


def test_http_error_fails_with_clear_message(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def fake_urlopen(request: object, timeout: float = 0.0) -> _FakeResponse:
        raise urllib.error.HTTPError(
            "https://example.test/latest.json", 503, "Service Unavailable", {}, None
        )

    monkeypatch.setattr(check_freshness.urllib.request, "urlopen", fake_urlopen)
    with pytest.raises(check_freshness.FreshnessError, match="HTTP 503"):
        check_freshness.fetch_latest("https://example.test/latest.json")
    assert check_freshness.main(["--url", "https://example.test/latest.json"]) == 1
    captured = capsys.readouterr()
    assert "HTTP 503" in captured.err


def _workflow() -> dict[str, Any]:
    document = yaml.safe_load(_WORKFLOW_PATH.read_text(encoding="utf-8"))
    assert isinstance(document, dict)
    return document


def test_freshness_workflow_schedule_guard_and_script_call() -> None:
    document = _workflow()
    triggers = document.get("on")
    if triggers is None:
        triggers = document.get(True)  # type: ignore[call-overload]
    assert isinstance(triggers, dict)
    assert set(triggers) == {"schedule", "workflow_dispatch"}
    assert triggers["schedule"] == [{"cron": "41 7 * * *"}]
    assert document["permissions"] == {"contents": "read"}
    jobs = document["jobs"]
    assert isinstance(jobs, dict)
    assert set(jobs) == {"freshness"}
    job = jobs["freshness"]
    assert job["name"] == "freshness"
    assert job["if"] == "vars.TICKVAULT_LIVE == 'on'"
    assert job["runs-on"] == "ubuntu-24.04-arm"
    steps = job["steps"]
    assert isinstance(steps, list)
    uses = [step["uses"] for step in steps if "uses" in step]
    assert uses == ["actions/checkout@v7"]
    run_blocks = [step["run"] for step in steps if "run" in step]
    assert len(run_blocks) == 1
    run = " ".join(run_blocks[0].split())
    assert "python3 scripts/check_freshness.py" in run
    assert "--url https://broiisapro.github.io/tickvault/latest.json" in run
    assert "--max-age-hours 36" in run
    assert "${{" not in run_blocks[0]
