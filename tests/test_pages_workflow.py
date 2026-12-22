"""Workflow assertions for .github/workflows/pages.yml (issue #163).

Pages runs only on GitHub, so these tests parse the workflow file and assert
the triggers, permissions, pinned actions, published-branch fetch and bundled
sample fallback step.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml

_ROOT = Path(__file__).resolve().parents[1]
_WORKFLOW_PATH = _ROOT / ".github" / "workflows" / "pages.yml"


def _load_workflow() -> dict[str, Any]:
    document = yaml.safe_load(_WORKFLOW_PATH.read_text(encoding="utf-8"))
    assert isinstance(document, dict)
    return document


def _triggers(document: dict[str, Any]) -> dict[str, Any]:
    # PyYAML 1.1 reads the unquoted key ``on`` as boolean True.
    triggers = document.get("on")
    if triggers is None:
        triggers = document.get(True)  # type: ignore[call-overload]
    assert isinstance(triggers, dict)
    return triggers


def _steps(job: dict[str, Any]) -> list[dict[str, Any]]:
    steps = job.get("steps")
    assert isinstance(steps, list)
    assert all(isinstance(step, dict) for step in steps)
    return steps


def test_triggers_are_push_to_main_site_paths_and_dispatch() -> None:
    triggers = _triggers(_load_workflow())
    assert set(triggers) == {"push", "workflow_dispatch"}
    push = triggers["push"]
    assert isinstance(push, dict)
    assert push["branches"] == ["main"]
    paths = push["paths"]
    assert isinstance(paths, list)
    for expected in ("dashboard/sample/**", "scripts/build_qa_site.py", "tickvault/qa/**"):
        assert expected in paths


def test_permissions_and_concurrency_are_unchanged() -> None:
    document = _load_workflow()
    assert document["permissions"] == {
        "contents": "read",
        "pages": "write",
        "id-token": "write",
    }
    assert document["concurrency"] == {"group": "pages", "cancel-in-progress": False}


def test_jobs_keep_guards_runner_and_pinned_actions() -> None:
    document = _load_workflow()
    jobs = document["jobs"]
    assert isinstance(jobs, dict)
    assert set(jobs) == {"site-build", "site-deploy"}
    site_build = jobs["site-build"]
    site_deploy = jobs["site-deploy"]
    for job in (site_build, site_deploy):
        assert job["if"] == "vars.TICKVAULT_PAGES == 'on'"
        assert job["runs-on"] == "ubuntu-24.04-arm"
    assert site_deploy["needs"] == "site-build"

    uses = [
        step["uses"]
        for job in (site_build, site_deploy)
        for step in _steps(job)
        if "uses" in step
    ]
    for expected in (
        "actions/checkout@v7",
        "astral-sh/setup-uv@v10.3.0",
        "actions/upload-pages-artifact@v5",
        "actions/deploy-pages@v5",
    ):
        assert expected in uses
    for action in uses:
        assert "@" in action
        version = action.rsplit("@", 1)[1]
        assert version not in {"main", "master", "latest"}


def test_site_build_fetches_published_branch_or_uses_bundled_fallback() -> None:
    document = _load_workflow()
    job = document["jobs"]["site-build"]
    steps = _steps(job)

    checkout = next(step for step in steps if step.get("uses") == "actions/checkout@v7")
    assert checkout["with"]["ref"] == "main"

    check = next(step for step in steps if step.get("id") == "published")
    check_run = check["run"]
    assert "git ls-remote" in check_run
    assert "--heads origin published" in check_run
    assert "$GITHUB_OUTPUT" in check_run

    fetch = next(step for step in steps if step.get("name") == "Fetch published site-data")
    assert fetch["if"] == "steps.published.outputs.exists == 'true'"
    assert "git fetch" in fetch["run"]
    assert "origin published" in fetch["run"]
    assert "site-data" in fetch["run"]

    published_build = next(
        step for step in steps if step.get("name") == "Build site from published site-data"
    )
    assert published_build["if"] == "steps.published.outputs.exists == 'true'"
    assert (
        "scripts/build_qa_site.py --site-data site-data --out site" in published_build["run"]
    )

    fallback = next(
        step for step in steps if step.get("name") == "Build site from bundled sample (fallback)"
    )
    assert fallback["if"] == "steps.published.outputs.exists != 'true'"
    assert "scripts/build_qa_site.py --data dashboard/sample --out site" in fallback["run"]

    upload = next(
        step for step in steps if step.get("uses") == "actions/upload-pages-artifact@v5"
    )
    assert upload["with"] == {"path": "site", "include-hidden-files": True}
