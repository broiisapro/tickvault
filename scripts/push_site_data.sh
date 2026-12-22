#!/usr/bin/env bash
# Push a site-data tree as one single-commit published branch (CONTRACTS C2).
#
# Usage:
#   scripts/push_site_data.sh --site-data DIR [--branch published]
#                             [--expect SHA|none]
#
# Builds a fresh throwaway repository holding one commit
# "data: <latest.json date>" whose tree is DIR (a .git entry inside DIR is not
# copied), then force-pushes that commit to --branch. main and master are
# refused. The commit identity is set only in the throwaway repository.
#
# --expect SHA   push only when the remote branch still points at SHA
# --expect none  push only when the remote branch does not exist yet
#
# Environment:
#   TICKVAULT_PUBLISH_NAME    author and committer name (required)
#   TICKVAULT_PUBLISH_EMAIL   author and committer email (required)
#   TICKVAULT_PUBLISH_REMOTE  remote path or URL
#                             (default https://github.com/${GITHUB_REPOSITORY}.git)
#   GITHUB_TOKEN              read only by the git askpass helper; never put
#                             in argv, output or a URL stored on disk
#
# Exit codes: 0 pushed, 1 push refused or failed / unreadable input,
# 2 usage error (including missing identity or a refused branch).
set -euo pipefail

usage() {
  cat <<'EOF'
Usage: scripts/push_site_data.sh --site-data DIR [--branch published]
                                       [--expect SHA|none]

Push the site-data tree as a single commit "data: <latest.json date>" to the
published branch. Environment: TICKVAULT_PUBLISH_NAME, TICKVAULT_PUBLISH_EMAIL
(required), TICKVAULT_PUBLISH_REMOTE (default https://github.com/${GITHUB_REPOSITORY}.git),
GITHUB_TOKEN (used only through GIT_ASKPASS).
EOF
}

site_data=""
branch="published"
expect=""
expect_set=0

while [ "$#" -gt 0 ]; do
  case "$1" in
    --site-data)
      if [ "$#" -lt 2 ]; then
        echo "push_site_data: --site-data needs a directory" >&2
        exit 2
      fi
      site_data="$2"
      shift 2
      ;;
    --branch)
      if [ "$#" -lt 2 ]; then
        echo "push_site_data: --branch needs a name" >&2
        exit 2
      fi
      branch="$2"
      shift 2
      ;;
    --expect)
      if [ "$#" -lt 2 ]; then
        echo "push_site_data: --expect needs a commit SHA or 'none'" >&2
        exit 2
      fi
      expect="$2"
      expect_set=1
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "push_site_data: unknown argument: $1" >&2
      exit 2
      ;;
  esac
done

if [ -z "$site_data" ]; then
  echo "push_site_data: --site-data DIR is required" >&2
  exit 2
fi
if [ ! -d "$site_data" ]; then
  echo "push_site_data: site-data directory not found: $site_data" >&2
  exit 2
fi
case "$branch" in
  main|master)
    echo "push_site_data: refusing to push to protected branch '$branch'" >&2
    exit 2
    ;;
esac
if ! git check-ref-format --branch "$branch" >/dev/null 2>&1; then
  echo "push_site_data: invalid branch name: $branch" >&2
  exit 2
fi
if [ -z "${TICKVAULT_PUBLISH_NAME:-}" ] || [ -z "${TICKVAULT_PUBLISH_EMAIL:-}" ]; then
  echo "push_site_data: TICKVAULT_PUBLISH_NAME and TICKVAULT_PUBLISH_EMAIL must be set" >&2
  exit 2
fi
remote="${TICKVAULT_PUBLISH_REMOTE:-}"
if [ -z "$remote" ]; then
  if [ -z "${GITHUB_REPOSITORY:-}" ]; then
    echo "push_site_data: set TICKVAULT_PUBLISH_REMOTE or GITHUB_REPOSITORY" >&2
    exit 2
  fi
  remote="https://github.com/${GITHUB_REPOSITORY}.git"
fi
if [ "$expect_set" = 1 ]; then
  if [ "$expect" != "none" ]; then
    case "$expect" in
      *[!0-9a-fA-F]*)
        echo "push_site_data: --expect must be a full commit SHA or 'none'" >&2
        exit 2
        ;;
    esac
    if [ "${#expect}" != 40 ] && [ "${#expect}" != 64 ]; then
      echo "push_site_data: --expect must be a full commit SHA (40 or 64 hex digits) or 'none'" >&2
      exit 2
    fi
  fi
fi

# Isolate every git command from the invoking checkout and user configuration.
unset GIT_DIR GIT_WORK_TREE GIT_INDEX_FILE
unset GIT_AUTHOR_NAME GIT_AUTHOR_EMAIL GIT_COMMITTER_NAME GIT_COMMITTER_EMAIL
if [ -n "${GITHUB_TOKEN:-}" ]; then
  export GITHUB_TOKEN
fi

work="$(mktemp -d "${TMPDIR:-/tmp}/tickvault-push.XXXXXXXX")"
cleanup() {
  rm -rf "$work"
}
trap cleanup EXIT HUP INT TERM

repo="$work/repo"
empty_hooks="$work/empty-hooks"
askpass="$work/askpass.sh"
mkdir -p "$empty_hooks"
cat > "$askpass" <<'ASKPASS'
#!/bin/sh
case "$1" in
  *Username*|*username*) printf '%s\n' 'x-access-token' ;;
  *) printf '%s\n' "${GITHUB_TOKEN:-}" ;;
esac
ASKPASS
chmod 700 "$askpass"

git_isolated() {
  GIT_CONFIG_GLOBAL=/dev/null \
  GIT_CONFIG_SYSTEM=/dev/null \
  GIT_TERMINAL_PROMPT=0 \
  GIT_ASKPASS="$askpass" \
  git "$@"
}

if [ ! -f "$site_data/latest.json" ]; then
  echo "push_site_data: latest.json not found in $site_data" >&2
  exit 1
fi
date="$(grep -o -E '"date"[[:space:]]*:[[:space:]]*"[0-9]{4}-[0-9]{2}-[0-9]{2}"' \
  "$site_data/latest.json" | head -n 1 | sed -E 's/.*"([0-9]{4}-[0-9]{2}-[0-9]{2})"/\1/')"
if [ -z "$date" ]; then
  echo "push_site_data: cannot read the published date from $site_data/latest.json" >&2
  exit 1
fi

if ! git_isolated init -q --initial-branch="$branch" "$repo"; then
  echo "push_site_data: cannot create the throwaway repository" >&2
  exit 1
fi
git_isolated -C "$repo" config user.name "$TICKVAULT_PUBLISH_NAME"
git_isolated -C "$repo" config user.email "$TICKVAULT_PUBLISH_EMAIL"
git_isolated -C "$repo" config commit.gpgsign false
git_isolated -C "$repo" config core.hooksPath "$empty_hooks"

if ! tar -C "$site_data" --exclude='.git' -cf - . | tar -C "$repo" -xf -; then
  echo "push_site_data: cannot copy site-data from $site_data" >&2
  exit 1
fi
if ! git_isolated -C "$repo" add -A; then
  echo "push_site_data: cannot stage the site-data tree" >&2
  exit 1
fi
if ! git_isolated -C "$repo" commit -q -m "data: $date"; then
  echo "push_site_data: cannot commit the site-data tree" >&2
  exit 1
fi
commit_sha="$(git_isolated -C "$repo" rev-parse HEAD)"

if ! remote_lines="$(git_isolated ls-remote --heads "$remote" "refs/heads/$branch")"; then
  echo "push_site_data: cannot read branch '$branch' from $remote" >&2
  exit 1
fi
remote_sha="$(printf '%s\n' "$remote_lines" | awk 'NR == 1 { print $1 }')"
if [ "$expect_set" = 1 ]; then
  if [ "$expect" = "none" ]; then
    if [ -n "$remote_sha" ]; then
      echo "push_site_data: branch '$branch' already exists at $remote_sha; --expect none requires it not to exist" >&2
      exit 1
    fi
  else
    expected_lc="$(printf '%s' "$expect" | tr 'A-F' 'a-f')"
    if [ -z "$remote_sha" ]; then
      echo "push_site_data: branch '$branch' does not exist; expected $expected_lc" >&2
      exit 1
    fi
    if [ "$remote_sha" != "$expected_lc" ]; then
      echo "push_site_data: branch '$branch' moved: expected $expected_lc, remote has $remote_sha" >&2
      exit 1
    fi
  fi
fi

if [ "$expect_set" = 1 ]; then
  if [ "$expect" = "none" ]; then
    push_args=(--force-with-lease="refs/heads/$branch:")
  else
    push_args=(--force-with-lease="refs/heads/$branch:$expected_lc")
  fi
else
  push_args=(--force)
fi

if ! push_output="$(git_isolated -C "$repo" push "${push_args[@]}" "$remote" "HEAD:refs/heads/$branch" 2>&1)"; then
  printf '%s\n' "$push_output" >&2
  echo "push_site_data: push to '$branch' failed" >&2
  exit 1
fi

echo "push_site_data: pushed data: $date ($commit_sha) to $branch"
