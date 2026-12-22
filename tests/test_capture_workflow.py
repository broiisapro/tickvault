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


def test_triggers_and_inputs(workflow: dict[Any, Any]) -> None:
    assert set(triggers(workflow)) == {"schedule", "workflow_dispatch"}
    assert triggers(workflow)["schedule"] == [{"cron": "47 23 * * *"}]
    inputs = triggers(workflow)["workflow_dispatch"]["inputs"]
    assert {name: entry["default"] for name, entry in inputs.items()} == {
        "segments": 1,
        "minutes": "",
        "publish": False,
    }


def test_schedule_does_nothing_until_live_is_on(workflow: dict[Any, Any]) -> None:
    # Every other job requires this one to have succeeded.
    condition = workflow["jobs"]["resolve"]["if"]
    assert condition == "github.event_name != 'schedule' || vars.TICKVAULT_LIVE == 'on'"


def test_resolve_reads_the_variable_only_on_schedule(workflow: dict[Any, Any]) -> None:
    job = workflow["jobs"]["resolve"]
    assert set(job["outputs"]) == {"date", "segments", "minutes", "publish"}
    (step,) = [s for s in job["steps"] if s.get("id") == "resolve"]
    assert step["env"] == {
        "SEGMENTS": "${{ github.event_name == 'schedule' && vars.TICKVAULT_SEGMENTS"
        " || inputs.segments }}",
        "MINUTES": "${{ inputs.minutes }}",
        "PUBLISH": "${{ github.event_name == 'schedule' || inputs.publish }}",
    }
    # Without it a failing resolver would be hidden by the pipe into tee.
    assert step["shell"] == "bash"


def test_segments_run_one_after_the_other(workflow: dict[Any, Any]) -> None:
    jobs = workflow["jobs"]
    names = [name for name in jobs if name.startswith("capture-")]
    assert names == ["capture-1", "capture-2", "capture-3", "capture-4"]
    for number, name in enumerate(names, start=1):
        previous = [f"capture-{number - 1}"] if number > 1 else []
        assert jobs[name]["needs"] == ["resolve", *previous]
        assert jobs[name]["env"]["SEGMENT"] == str(number)
        # Not success(): a failed segment must not stop the ones after it.
        assert jobs[name]["if"] == (
            "${{ !cancelled() && needs.resolve.result == 'success'"
            f" && needs.resolve.outputs.segments >= {number} }}}}"
        )


def test_every_segment_is_told_the_date(workflow: dict[Any, Any]) -> None:
    # Resolved once, so a segment that starts late cannot pick another day.
    for job in capture_jobs(workflow):
        assert job["env"]["DATE"] == "${{ needs.resolve.outputs.date }}"
        (record,) = [s for s in job["steps"] if s.get("name") == "Record"]
        assert '--date "$DATE"' in record["run"]
        assert '--segment "$SEGMENT"' in record["run"]


def test_no_workflow_level_concurrency(workflow: dict[Any, Any]) -> None:
    # The next day's run has to start while this one is still recording.
    assert "concurrency" not in workflow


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
    for job in capture_jobs(workflow):
        (upload,) = [s for s in job["steps"] if "upload-artifact" in s.get("uses", "")]
        assert upload["with"]["name"] == "segment-${{ env.SEGMENT }}"
        assert upload["with"]["retention-days"] == 3
        # A failed recording is still evidence.
        assert upload["if"] == "${{ !cancelled() }}"


def test_no_expression_is_interpolated_into_a_shell_step(workflow: dict[Any, Any]) -> None:
    scripts = [step["run"] for step in steps(workflow) if "run" in step]
    assert scripts
    assert not [script for script in scripts if "${{" in script]


def test_no_secret_is_used() -> None:
    assert "secrets." not in WORKFLOW.read_text()
