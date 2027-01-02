#!/usr/bin/env bash
# Deployment fixture for the simulated hosts.
#
# End state, and why it is asymmetric: the bare remote /srv/git/demo.git has
# main at commit 2 while the checkout /srv/app sits on branch main at commit 1,
# clean and one commit behind origin/main. So the first deploy is a real forward
# move to commit 2 and a rollback returns to commit 1; starting from a plain copy
# of the remote (HEAD already at commit 2) would leave both no-ops.
#
# Usage: seed-repo.sh [--help]. It takes no other argument, and an unknown one
# exits 2 instead of running the rebuild it was probably not asking for.
#
# Two effects fall outside the fixture trees. Each run holds an exclusive lock
# on /srv/.seed-repo.lock so two runs cannot rebuild the same fixture at once.
# A run that builds the fixture writes safe.directory entries for /srv/app and
# /srv/git/demo.git into $HOME/.gitconfig (HOME=/root in the image): the agent's
# later `git -C /srv/app ...` calls pass no -c safe.directory, and git honours
# safe.directory only in protected config — system, global or command scope —
# so the exemption cannot be scoped to a file inside the fixture tree.
set -euo pipefail

readonly LOG_PREFIX="${FLEETVIEW_HOST_NAME:-seed-repo}"
# Single literal root: every other path below derives from it.
readonly SRV_ROOT="/srv"
readonly REMOTE_DIR="${SRV_ROOT}/git/demo.git"
readonly APP_DIR="${SRV_ROOT}/app"
readonly COMPOSE_FILE="${APP_DIR}/docker-compose.yml"
readonly LOCK_FILE="${SRV_ROOT}/.seed-repo.lock"

log() { printf '[%s] %s\n' "$LOG_PREFIX" "$*"; }

usage() {
  cat <<'EOF'
Usage: seed-repo.sh [--help]

Create the deterministic two-commit git fixture the simulated hosts deploy
from: bare remote /srv/git/demo.git on main at commit 2, checkout /srv/app on
main at commit 1 with a clean tree, one commit behind origin/main. Takes no
argument; re-running against a complete fixture changes nothing.

  -h, --help  print this help and exit

A run that builds the fixture adds safe.directory entries for both fixture
paths to $HOME/.gitconfig; every run holds /srv/.seed-repo.lock while it works.
EOF
}

# Determinism: no host git config leaks in, identity and dates are fixed, so both
# commits hash identically in every image build and every test run.
export HOME="${HOME:-/root}"
export GIT_CONFIG_GLOBAL=/dev/null
export GIT_CONFIG_SYSTEM=/dev/null
export GIT_AUTHOR_NAME="fleetview-fixture" GIT_AUTHOR_EMAIL="fixture@fleetview.invalid"
export GIT_COMMITTER_NAME="fleetview-fixture" GIT_COMMITTER_EMAIL="fixture@fleetview.invalid"

# safe.directory per call: a root-owned fixture never trips "dubious ownership".
gitf() {
  git -c safe.directory="$APP_DIR" -c safe.directory="$REMOTE_DIR" \
      -c commit.gpgsign=false -c core.autocrlf=false "$@"
}

# Once this run starts creating the fixture, a failure removes the half-built
# result so the next run starts clean; a complete fixture is never touched.
building=0
cleanup() {
  local status=$?
  if (( building == 1 && status != 0 )); then
    rm -rf -- "$REMOTE_DIR" "$APP_DIR"
    log "removed the partial fixture after failure (exit ${status})"
  fi
  return 0
}
trap cleanup EXIT

# Re-running must never rewrite a commit that may already have been deployed.
fixture_complete() {
  [[ -d "$REMOTE_DIR" && -d "$APP_DIR/.git" ]] || return 1
  local count
  count=$(gitf -C "$APP_DIR" rev-list --count origin/main 2>/dev/null) || return 1
  (( count >= 2 ))
}

write_fixture_files() {
  # Quoted heredoc: nothing is interpolated, so the bytes are identical per build.
  cat > "$COMPOSE_FILE" <<'YAML'
# Fleetview's deployment fixture application: image-only, on a tag the local
# stack already carries on the daemon, so `docker compose up -d --no-deps demo`
# recreates the service with no build and no registry pull.
name: fleetview-demo

services:
  demo:
    image: postgres:17.12-alpine3.25
    entrypoint: ["/bin/sleep", "infinity"]
    restart: "no"
    environment:
      RELEASE: "1"
YAML
  cat > "$APP_DIR/README.md" <<'MD'
# Fleetview deployment fixture

Deployment fixture for Fleetview's simulated hosts. Commit 2 changes only the
`RELEASE` value in `docker-compose.yml`.
MD
}

main() {
  local arg commit1 commit2 head origin_main path

  for arg in "$@"; do
    case "$arg" in
      -h | --help)
        usage
        exit 0
        ;;
      *)
        printf '[%s] unknown argument: %s\n' "$LOG_PREFIX" "$arg" >&2
        usage >&2
        exit 2
        ;;
    esac
  done

  # Two concurrent runs would both remove and re-initialise the same two trees
  # and leave a mixed fixture, so the lock is taken before anything reads the
  # fixture, and is released when this process exits.
  mkdir -p "$SRV_ROOT"
  exec {lock_fd}>"$LOCK_FILE"
  if ! flock --nonblock "$lock_fd"; then
    printf '[%s] another run holds %s; refusing to touch the fixture\n' "$LOG_PREFIX" "$LOCK_FILE" >&2
    exit 1
  fi

  if fixture_complete; then
    log "fixture already present (HEAD=$(gitf -C "$APP_DIR" rev-parse HEAD) origin/main=$(gitf -C "$APP_DIR" rev-parse origin/main))"
    return 0
  fi

  building=1
  # An incomplete fixture (no way to tell how far a previous run got) is rebuilt
  # from scratch so no stray object or remote can skew the SHAs.
  rm -rf -- "$REMOTE_DIR" "$APP_DIR"
  mkdir -p "${SRV_ROOT}/git" "$APP_DIR"

  gitf init --quiet --bare --initial-branch=main "$REMOTE_DIR"
  gitf init --quiet --initial-branch=main "$APP_DIR"

  write_fixture_files

  gitf -C "$APP_DIR" add -- docker-compose.yml README.md
  export GIT_AUTHOR_DATE="2026-05-01T00:00:00Z" GIT_COMMITTER_DATE="2026-05-01T00:00:00Z"
  gitf -C "$APP_DIR" commit --quiet --message "demo: initial release"
  commit1=$(gitf -C "$APP_DIR" rev-parse HEAD)

  # Commit 2 touches this one line only, so the deploy diff proves the deploy.
  sed -i 's/^      RELEASE: "1"$/      RELEASE: "2"/' "$COMPOSE_FILE"
  gitf -C "$APP_DIR" add -- docker-compose.yml
  export GIT_AUTHOR_DATE="2026-05-02T00:00:00Z" GIT_COMMITTER_DATE="2026-05-02T00:00:00Z"
  gitf -C "$APP_DIR" commit --quiet --message "demo: release 2"
  commit2=$(gitf -C "$APP_DIR" rev-parse HEAD)

  gitf -C "$APP_DIR" remote add origin "$REMOTE_DIR"
  gitf -C "$APP_DIR" push --quiet --set-upstream origin main

  # Back to commit 1: HEAD trails origin/main by exactly one commit.
  gitf -C "$APP_DIR" reset --quiet --hard "$commit1"
  [[ -z "$(gitf -C "$APP_DIR" status --porcelain)" ]] || { log "working tree is not clean after reset"; return 1; }

  head=$(gitf -C "$APP_DIR" rev-parse HEAD)
  origin_main=$(gitf -C "$APP_DIR" rev-parse origin/main)
  if [[ ! "$head" =~ ^[0-9a-f]{40}$ || ! "$origin_main" =~ ^[0-9a-f]{40}$ || "$head" == "$origin_main" ]]; then
    log "unexpected fixture state: commit1=${commit1} commit2=${commit2} head=${head} origin_main=${origin_main}"
    return 1
  fi

  # Later `git -C /srv/app ...` runs by the agent must not be refused for
  # ownership. --global writes $HOME/.gitconfig, so the /dev/null override is
  # dropped for these two calls or the write would go to /dev/null. --replace-all
  # with the exact path as the value-pattern adds the entry once, collapses any
  # duplicate an older run appended, and leaves other entries untouched.
  for path in "$APP_DIR" "$REMOTE_DIR"; do
    env -u GIT_CONFIG_GLOBAL -u GIT_CONFIG_SYSTEM \
      git config --global --replace-all safe.directory "$path" "^${path//./\\.}$"
  done
  chmod -R a+rX "$SRV_ROOT"

  building=0
  log "commit1=${commit1} commit2=${commit2} head=${head} origin_main=${origin_main}"
  log "remote=${REMOTE_DIR} checkout=${APP_DIR} compose=${COMPOSE_FILE}"
}

main "$@"
