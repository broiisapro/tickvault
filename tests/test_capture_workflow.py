"""Structural tests for ``.github/workflows/capture.yml`` (CONTRACTS C1)."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
import yaml

WORKFLOW = Path(__file__).resolve().parents[1] / ".github/workflows/capture.yml"


@pytest.fixture(scope="module")
def workflow() -> dict[Any, Any]:
    document = yaml.safe_load(WORKFLOW.read_text())
    assert isinstance(document, dict)
    return document


def triggers(workflow: dict[Any, Any]) -> dict[str, Any]:
    # YAML 1.1 reads the bare key ``on`` as a boolean.
    found = workflow[True]
    assert isinstance(found, dict)
    return found


def capture_jobs(workflow: dict[Any, Any]) -> list[dict[str, Any]]:
    return [job for name, job in workflow["jobs"].items() if name.startswith("capture-")]


def steps(workflow: dict[Any, Any]) -> Iterator[dict[str, Any]]:
    for job in workflow["jobs"].values():
        yield from job["steps"]


def test_dispatch_only(workflow: dict[Any, Any]) -> None:
    assert set(triggers(workflow)) == {"workflow_dispatch"}
    assert triggers(workflow)["workflow_dispatch"]["inputs"]["minutes"]["default"] == "5"


def test_read_only_permissions(workflow: dict[Any, Any]) -> None:
    assert workflow["permissions"] == {"contents": "read"}
    assert all("permissions" not in job for job in workflow["jobs"].values())


def test_capture_jobs_run_on_arm_within_the_job_limit(workflow: dict[Any, Any]) -> None:
    jobs = capture_jobs(workflow)
    assert jobs
    for job in jobs:
        assert job["runs-on"] == "ubuntu-24.04-arm"
        assert job["timeout-minutes"] == 360


def test_segments_are_uploaded_for_three_days(workflow: dict[Any, Any]) -> None:
    for number, job in enumerate(capture_jobs(workflow), start=1):
        (upload,) = [s for s in job["steps"] if "upload-artifact" in s.get("uses", "")]
        assert upload["with"]["name"] == f"segment-{number}"
        assert upload["with"]["retention-days"] == 3
        # A failed recording is still evidence.
        assert upload["if"] == "${{ !cancelled() }}"


def test_no_expression_is_interpolated_into_a_shell_step(workflow: dict[Any, Any]) -> None:
    scripts = [step["run"] for step in steps(workflow) if "run" in step]
    assert scripts
    assert not [script for script in scripts if "${{" in script]


def test_no_secret_is_used() -> None:
    assert "secrets." not in WORKFLOW.read_text()
