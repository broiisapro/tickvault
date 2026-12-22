"""Tests for ``scripts/push_site_data.sh`` (issue #161; CONTRACTS C2).

Every test runs the real script against a local bare repository (the
``TICKVAULT_PUBLISH_REMOTE`` override) with a throwaway ``HOME`` whose
``.gitconfig`` must never change, so the published commit identity can only
come from ``TICKVAULT_PUBLISH_NAME`` / ``TICKVAULT_PUBLISH_EMAIL``.
"""

from __future__ import annotations

import json
import os
import shutil
import stat
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "push_site_data.sh"
DATE = "2026-10-15"
TOKEN = "s3cr3t-token-value-0123456789"
NAME = "Publish Bot"
EMAIL = "publish@example.com"


def _git(cwd: Path, *args: str) -> str:
    completed = subprocess.run(
        ["git", "-C", str(cwd), *args],
        check=True,
        capture_output=True,
        text=True,
    )
    return completed.stdout.strip()


def _bare(tmp_path: Path, name: str = "remote.git") -> Path:
    repo = tmp_path / name
    subprocess.run(
        ["git", "init", "--bare", "--initial-branch=main", str(repo)],
        check=True,
        capture_output=True,
    )
    return repo


def _site_data(tmp_path: Path, *, date: str = DATE, name: str = "site-data") -> Path:
    site = tmp_path / name
    sample_dir = site / "samples" / date
    (site / "reports").mkdir(parents=True)
    (sample_dir / "norm" / "trades" / "venue=coinbase" / f"date={date}" / "hour=17").mkdir(
        parents=True
    )
    latest = {
        "date": date,
        "generated_at": "2026-12-22T00:00:00Z",
        "source": "live",
        "rows": 2,
        "unexplained": 0,
        "book_missing": 0,
        "exit_code": 0,
        "venues": ["coinbase", "kraken"],
        "sample": f"samples/{date}/manifests/date={date}/manifest.json",
    }
    (site / "latest.json").write_text(
        json.dumps(latest, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    (site / "history.json").write_text(
        json.dumps({"window_days": 30, "days": []}, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    (site / "reports" / f"qa-{date}.json").write_text("{}\n", encoding="utf-8")
    (site / "reports" / f"qa-{date}.md").write_text("| venue |\n", encoding="utf-8")
    (sample_dir / "sample.json").write_text(
        json.dumps({"date": date, "hour": "17", "symbol": "BTC-USD"}) + "\n",
        encoding="utf-8",
    )
    (sample_dir / "norm" / "trades" / "venue=coinbase" / f"date={date}" / "hour=17").joinpath(
        f"sample-{date}-17.parquet"
    ).write_bytes(b"\x00PAR1-binary\xff\n")
    return site


def _tree_digest(root: Path) -> dict[str, bytes]:
    return {
        path.relative_to(root).as_posix(): path.read_bytes()
        for path in sorted(root.rglob("*"))
        if path.is_file() and ".git" not in path.relative_to(root).parts
    }


def _committed_tree(bare: Path, branch: str = "published") -> dict[str, bytes]:
    names = _git(bare, "ls-tree", "-r", "--name-only", f"refs/heads/{branch}").splitlines()
    committed: dict[str, bytes] = {}
    for name in names:
        completed = subprocess.run(
            ["git", "-C", str(bare), "show", f"refs/heads/{branch}:{name}"],
            check=True,
            capture_output=True,
        )
        committed[name] = completed.stdout
    return committed


def _home(tmp_path: Path) -> Path:
    home = tmp_path / "home"
    home.mkdir(exist_ok=True)
    config = home / ".gitconfig"
    if not config.exists():
        config.write_text(
            "[user]\n\tname = Global User\n\temail = global@example.com\n",
            encoding="utf-8",
        )
    return home


def _env(tmp_path: Path, remote: Path | None, **overrides: str) -> dict[str, str]:
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith("TICKVAULT_PUBLISH_")
        and key
        not in (
            "GITHUB_TOKEN",
            "GITHUB_REPOSITORY",
            "GIT_ASKPASS",
            "GIT_AUTHOR_NAME",
            "GIT_AUTHOR_EMAIL",
            "GIT_COMMITTER_NAME",
            "GIT_COMMITTER_EMAIL",
            "GIT_DIR",
            "GIT_WORK_TREE",
        )
    }
    env["HOME"] = str(_home(tmp_path))
    env["TICKVAULT_PUBLISH_NAME"] = NAME
    env["TICKVAULT_PUBLISH_EMAIL"] = EMAIL
    env["GITHUB_TOKEN"] = TOKEN
    if remote is not None:
        env["TICKVAULT_PUBLISH_REMOTE"] = str(remote)
    env.update(overrides)
    return env


def _run(
    args: list[str], *,
    env: dict[str, str],
    script: Path = SCRIPT,
    cwd: Path | None = None,
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["bash", str(script), *args],
        env=env,
        cwd=cwd,
        capture_output=True,
        text=True,
        check=False,
    )


def _no_token_anywhere(tmp_path: Path, *outputs: str) -> None:
    for output in outputs:
        assert TOKEN not in output
    for path in tmp_path.rglob("*"):
        if path.is_file():
            assert TOKEN.encode() not in path.read_bytes(), path


def test_creates_the_branch_with_one_commit_and_the_exact_tree(
    tmp_path: Path,
) -> None:
    remote = _bare(tmp_path)
    site = _site_data(tmp_path)
    expected = _tree_digest(site)
    env = _env(tmp_path, remote)
    global_before = (Path(env["HOME"]) / ".gitconfig").read_bytes()

    result = _run(["--site-data", str(site)], env=env)

    assert result.returncode == 0, result.stderr
    assert DATE in result.stdout
    assert "published" in result.stdout
    assert _git(remote, "rev-list", "--count", "refs/heads/published") == "1"
    assert _git(remote, "log", "-1", "--format=%s", "refs/heads/published") == f"data: {DATE}"
    assert _git(remote, "log", "-1", "--format=%an <%ae>", "refs/heads/published") == (
        f"{NAME} <{EMAIL}>"
    )
    assert _git(remote, "log", "-1", "--format=%cn <%ce>", "refs/heads/published") == (
        f"{NAME} <{EMAIL}>"
    )
    assert _committed_tree(remote) == expected
    assert (Path(env["HOME"]) / ".gitconfig").read_bytes() == global_before
    _no_token_anywhere(tmp_path, result.stdout, result.stderr)


def test_second_run_replaces_the_branch_and_keeps_one_commit(
    tmp_path: Path,
) -> None:
    remote = _bare(tmp_path)
    site = _site_data(tmp_path)
    env = _env(tmp_path, remote)
    first = _run(["--site-data", str(site)], env=env)
    assert first.returncode == 0, first.stderr
    first_sha = _git(remote, "rev-parse", "refs/heads/published")

    shutil.rmtree(site / "samples" / DATE)
    (site / "reports" / f"qa-{DATE}.json").unlink()
    (site / "extra.txt").write_text("new day\n", encoding="utf-8")
    latest = json.loads((site / "latest.json").read_text(encoding="utf-8"))
    latest["date"] = "2026-10-16"
    (site / "latest.json").write_text(
        json.dumps(latest, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    second = _run(["--site-data", str(site), "--expect", first_sha], env=env)

    assert second.returncode == 0, second.stderr
    second_sha = _git(remote, "rev-parse", "refs/heads/published")
    assert second_sha != first_sha
    assert _git(remote, "rev-list", "--count", "refs/heads/published") == "1"
    assert _git(remote, "log", "-1", "--format=%s", "refs/heads/published") == "data: 2026-10-16"
    assert _committed_tree(remote) == _tree_digest(site)
    _no_token_anywhere(tmp_path, first.stdout, first.stderr, second.stdout, second.stderr)

    # Without --expect the branch is force-pushed again and stays one commit.
    (site / "extra.txt").write_text("third version\n", encoding="utf-8")
    third = _run(["--site-data", str(site)], env=env)
    assert third.returncode == 0, third.stderr
    assert _git(remote, "rev-list", "--count", "refs/heads/published") == "1"
    assert _git(remote, "rev-parse", "refs/heads/published") != second_sha
    assert _committed_tree(remote) == _tree_digest(site)


def test_expect_refuses_a_moved_branch_and_accepts_the_current_sha(
    tmp_path: Path,
) -> None:
    remote = _bare(tmp_path)
    site = _site_data(tmp_path)
    env = _env(tmp_path, remote)
    assert _run(["--site-data", str(site)], env=env).returncode == 0
    first_sha = _git(remote, "rev-parse", "refs/heads/published")

    (site / "extra.txt").write_text("moved\n", encoding="utf-8")
    assert _run(["--site-data", str(site)], env=env).returncode == 0
    moved_sha = _git(remote, "rev-parse", "refs/heads/published")
    assert moved_sha != first_sha
    moved_tree = _committed_tree(remote)

    (site / "extra.txt").write_text("stale push\n", encoding="utf-8")
    refused = _run(["--site-data", str(site), "--expect", first_sha], env=env)
    assert refused.returncode == 1
    assert "moved" in refused.stderr
    assert first_sha in refused.stderr
    assert moved_sha in refused.stderr
    assert _git(remote, "rev-parse", "refs/heads/published") == moved_sha
    assert _committed_tree(remote) == moved_tree

    # A SHA that matches the remote branch is accepted.
    accepted = _run(["--site-data", str(site), "--expect", moved_sha], env=env)
    assert accepted.returncode == 0, accepted.stderr
    assert _git(remote, "rev-list", "--count", "refs/heads/published") == "1"
    assert _committed_tree(remote) == _tree_digest(site)


def test_expect_none_requires_the_branch_not_to_exist(tmp_path: Path) -> None:
    remote = _bare(tmp_path)
    site = _site_data(tmp_path)
    env = _env(tmp_path, remote)

    created = _run(["--site-data", str(site), "--expect", "none"], env=env)
    assert created.returncode == 0, created.stderr
    created_sha = _git(remote, "rev-parse", "refs/heads/published")
    created_tree = _committed_tree(remote)

    (site / "extra.txt").write_text("second\n", encoding="utf-8")
    refused = _run(["--site-data", str(site), "--expect", "none"], env=env)
    assert refused.returncode == 1
    assert "already exists" in refused.stderr
    assert created_sha in refused.stderr
    assert _git(remote, "rev-parse", "refs/heads/published") == created_sha
    assert _committed_tree(remote) == created_tree

    other_remote = _bare(tmp_path, "other.git")
    env_other = _env(tmp_path, other_remote)
    missing = _run(["--site-data", str(site), "--expect", created_sha], env=env_other)
    assert missing.returncode == 1
    assert "does not exist" in missing.stderr
    assert _git(other_remote, "for-each-ref", "refs/heads/published") == ""


def test_never_pushes_main_or_master(tmp_path: Path) -> None:
    remote = _bare(tmp_path)
    for branch in ("main", "master"):
        site = _site_data(tmp_path, name=f"site-{branch}")
        env = _env(tmp_path, remote)
        result = _run(["--site-data", str(site), "--branch", branch], env=env)
        assert result.returncode == 2
        assert "refus" in result.stderr.lower()
        assert branch in result.stderr
        assert _git(remote, "for-each-ref", "refs/heads") == ""
    bad_name = _run(
        ["--site-data", str(_site_data(tmp_path)), "--branch", "bad..name"],
        env=_env(tmp_path, remote),
    )
    assert bad_name.returncode == 2
    assert "branch" in bad_name.stderr


@pytest.mark.parametrize(
    "overrides",
    [
        {"TICKVAULT_PUBLISH_NAME": None},
        {"TICKVAULT_PUBLISH_EMAIL": None},
        {"TICKVAULT_PUBLISH_NAME": ""},
        {"TICKVAULT_PUBLISH_EMAIL": ""},
    ],
)
def test_missing_publish_identity_exits_2(
    tmp_path: Path, overrides: dict[str, str | None]
) -> None:
    remote = _bare(tmp_path)
    site = _site_data(tmp_path)
    env = _env(tmp_path, remote)
    for key, value in overrides.items():
        if value is None:
            env.pop(key, None)
        else:
            env[key] = value
    result = _run(["--site-data", str(site)], env=env)

    assert result.returncode == 2
    assert "TICKVAULT_PUBLISH_NAME" in result.stderr
    assert "TICKVAULT_PUBLISH_EMAIL" in result.stderr
    assert _git(remote, "for-each-ref", "refs/heads") == ""


def test_usage_errors_and_missing_inputs(tmp_path: Path) -> None:
    remote = _bare(tmp_path)
    site = _site_data(tmp_path)
    env = _env(tmp_path, remote)

    assert _run([], env=env).returncode == 2
    missing_dir = _run(["--site-data", str(tmp_path / "missing")], env=env)
    assert missing_dir.returncode == 2
    assert "not found" in missing_dir.stderr
    unknown = _run(["--site-data", str(site), "--bogus"], env=env)
    assert unknown.returncode == 2
    bad_expect = _run(["--site-data", str(site), "--expect", "not-a-sha"], env=env)
    assert bad_expect.returncode == 2
    assert "--expect" in bad_expect.stderr
    bad_branch = _run(["--site-data", str(site), "--branch", "a..b"], env=env)
    assert bad_branch.returncode == 2

    no_remote_env = _env(tmp_path, None)
    no_remote = _run(["--site-data", str(site)], env=no_remote_env)
    assert no_remote.returncode == 2
    assert "TICKVAULT_PUBLISH_REMOTE" in no_remote.stderr
    assert "GITHUB_REPOSITORY" in no_remote.stderr

    (site / "latest.json").unlink()
    no_latest = _run(["--site-data", str(site)], env=env)
    assert no_latest.returncode == 1
    assert "latest.json" in no_latest.stderr
    assert _git(remote, "for-each-ref", "refs/heads") == ""

    help_result = _run(["--help"], env=env)
    assert help_result.returncode == 0
    assert "--site-data" in help_result.stdout


def test_git_directory_in_site_data_is_not_committed(tmp_path: Path) -> None:
    remote = _bare(tmp_path)
    site = _site_data(tmp_path)
    (site / ".git").mkdir()
    (site / ".git" / "HEAD").write_text("ref: refs/heads/published\n", encoding="utf-8")
    (site / ".gitignore").write_text("ignored\n", encoding="utf-8")
    env = _env(tmp_path, remote)

    result = _run(["--site-data", str(site)], env=env)

    assert result.returncode == 0, result.stderr
    committed = _committed_tree(remote)
    assert ".git/HEAD" not in committed
    assert ".gitignore" in committed
    assert committed == _tree_digest(site)


def test_token_is_used_only_through_git_askpass(tmp_path: Path) -> None:
    remote = _bare(tmp_path)
    site = _site_data(tmp_path)
    real_git = shutil.which("git")
    assert real_git is not None
    wrapper_dir = tmp_path / "bin"
    wrapper_dir.mkdir()
    log = tmp_path / "git-wrapper.log"
    wrapper = wrapper_dir / "git"
    wrapper.write_text(
        "#!/bin/sh\n"
        'case " $* " in\n'
        '  *" push "*|*" ls-remote "*)\n'
        '    printf "ARGV:%s\\n" "$*" >> "$FAKE_GIT_LOG"\n'
        '    printf "GIT_ASKPASS=%s\\n" "${GIT_ASKPASS:-}" >> "$FAKE_GIT_LOG"\n'
        '    if [ -n "${GIT_ASKPASS:-}" ] && [ -x "$GIT_ASKPASS" ]; then\n'
        '      user="$("$GIT_ASKPASS" "Username for \'https://github.com\':")"\n'
        '      pass="$("$GIT_ASKPASS" "Password for \'https://github.com\':")"\n'
        '      printf "ASKPASS_USER=%s\\n" "$user" >> "$FAKE_GIT_LOG"\n'
        '      if [ "$pass" = "${GITHUB_TOKEN:-}" ]; then\n'
        '        printf "ASKPASS_PASSWORD=matches-token\\n" >> "$FAKE_GIT_LOG"\n'
        "      else\n"
        '        printf "ASKPASS_PASSWORD=wrong\\n" >> "$FAKE_GIT_LOG"\n'
        "      fi\n"
        "    fi\n"
        "    ;;\n"
        "esac\n"
        f'exec "{real_git}" "$@"\n',
        encoding="utf-8",
    )
    wrapper.chmod(wrapper.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    env = _env(tmp_path, remote)
    env["PATH"] = f"{wrapper_dir}{os.pathsep}{env.get('PATH', '')}"
    env["FAKE_GIT_LOG"] = str(log)

    result = _run(["--site-data", str(site)], env=env)

    assert result.returncode == 0, result.stderr
    recorded = log.read_text(encoding="utf-8")
    assert "ARGV:" in recorded
    assert "GIT_ASKPASS=" in recorded
    assert "ASKPASS_USER=x-access-token" in recorded
    assert "ASKPASS_PASSWORD=matches-token" in recorded
    assert TOKEN not in recorded
    assert TOKEN not in result.stdout
    assert TOKEN not in result.stderr
    assert _committed_tree(remote) == _tree_digest(site)
    _no_token_anywhere(tmp_path, result.stdout, result.stderr)


def test_checkout_and_global_configuration_are_untouched(tmp_path: Path) -> None:
    remote = _bare(tmp_path)
    site = _site_data(tmp_path)
    env = _env(tmp_path, remote)
    checkout = tmp_path / "checkout"
    subprocess.run(
        ["git", "init", "-q", "--initial-branch=work", str(checkout)],
        check=True,
        env=env,
    )
    _git(checkout, "config", "user.name", "Checkout User")
    _git(checkout, "config", "user.email", "checkout@example.com")
    checkout_config_before = (checkout / ".git" / "config").read_bytes()
    global_before = (Path(env["HOME"]) / ".gitconfig").read_bytes()

    result = _run(["--site-data", str(site)], env=env, cwd=checkout)

    assert result.returncode == 0, result.stderr
    assert (checkout / ".git" / "config").read_bytes() == checkout_config_before
    assert (Path(env["HOME"]) / ".gitconfig").read_bytes() == global_before
    assert _git(remote, "log", "-1", "--format=%an <%ae>", "refs/heads/published") == (
        f"{NAME} <{EMAIL}>"
    )
