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


def test_only_the_publish_job_can_write(workflow: dict[Any, Any]) -> None:
    assert workflow["permissions"] == {"contents": "read"}
    granted = {
        name: job["permissions"] for name, job in workflow["jobs"].items() if "permissions" in job
    }
    assert granted == {"publish": {"contents": "write", "actions": "write"}}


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


def test_publish_waits_for_every_segment_and_needs_one_artifact(workflow: dict[Any, Any]) -> None:
    names = [f"capture-{number}" for number in range(1, 5)]
    for name in names:
        job = workflow["jobs"][name]
        assert job["outputs"] == {"artifact": "${{ steps.upload.outputs.artifact-id }}"}
        (upload,) = [s for s in job["steps"] if s.get("id") == "upload"]
        assert "upload-artifact" in upload["uses"]
    publish = workflow["jobs"]["publish"]
    assert publish["needs"] == ["resolve", *names]
    artifacts = " || ".join(f"needs.{name}.outputs.artifact" for name in names)
    assert publish["if"] == (
        f"${{{{ !cancelled() && needs.resolve.result == 'success' && ({artifacts}) }}}}"
    )


def test_only_publishing_is_serialized(workflow: dict[Any, Any]) -> None:
    found = {n: job["concurrency"] for n, job in workflow["jobs"].items() if "concurrency" in job}
    assert found == {"publish": {"group": "publish-site-data", "cancel-in-progress": False}}


def test_publish_steps_run_in_order(workflow: dict[Any, Any]) -> None:
    job = workflow["jobs"]["publish"]
    text = [f"{step.get('uses', '')} {step.get('run', '')}" for step in job["steps"]]
    order = [
        "git ls-remote",  # The published history is read before anything is added to it.
        "actions/download-artifact",
        "scripts/merge_segments.py",
        "scripts/publish_daily.py",
        "actions/upload-artifact",
        "scripts/push_site_data.sh",
        "gh workflow run pages.yml",
    ]
    positions = [[i for i, step in enumerate(text) if needle in step] for needle in order]
    assert all(len(found) == 1 for found in positions), positions
    assert positions == sorted(positions)


def test_publish_input_decides_between_push_and_artifact(workflow: dict[Any, Any]) -> None:
    steps_ = workflow["jobs"]["publish"]["steps"]
    (upload,) = [s for s in steps_ if "upload-artifact" in s.get("uses", "")]
    assert upload["if"] == "needs.resolve.outputs.publish != 'true'"
    assert upload["with"] == {"name": "site-data", "path": "site-data/", "retention-days": 3}
    for needle in ("push_site_data.sh", "gh workflow run"):
        (step,) = [s for s in steps_ if needle in s.get("run", "")]
        assert step["if"] == "needs.resolve.outputs.publish == 'true'"


def test_push_expects_the_commit_that_was_read(workflow: dict[Any, Any]) -> None:
    steps_ = workflow["jobs"]["publish"]["steps"]
    (push,) = [s for s in steps_ if "push_site_data.sh" in s.get("run", "")]
    assert push["env"]["EXPECT"] == "${{ steps.published.outputs.expect }}"
    assert '--expect "$EXPECT"' in push["run"]
    assert push["env"]["GITHUB_TOKEN"] == "${{ github.token }}"
    for name in ("NAME", "EMAIL"):
        variable = f"TICKVAULT_PUBLISH_{name}"
        assert push["env"][variable] == f"${{{{ vars.{variable} }}}}"


def test_no_expression_is_interpolated_into_a_shell_step(workflow: dict[Any, Any]) -> None:
    scripts = [step["run"] for step in steps(workflow) if "run" in step]
    assert scripts
    assert not [script for script in scripts if "${{" in script]


def test_no_secret_is_used() -> None:
    assert "secrets." not in WORKFLOW.read_text()
