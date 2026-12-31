"""Acceptance row 7 — one-click deploy with streamed output and rollback (plan 0.10.2).

Reviewer action: Host -> Deployments, deploy the seeded target (the second commit), then roll
back. Observable result: the streamed output shows the git work and the service restart, the
deployment records ``from_sha`` and ``to_sha`` with status ``succeeded``, and the rollback
records the reverse as its own row and leaves ``/srv/app`` at the commit it replaced.

The negatives the row names: a deploy to a target whose checkout lies outside what the host may
deploy from is refused before any git work, and a failing restart marks the deployment
``failed`` while the previous commit stays the rollback target.

How the module sees the host. The suite drives the stack through its public HTTP and WebSocket
contracts only — ``tests/e2e/conftest.py`` records that nothing here shells out to ``docker``
or ``git`` — so every fact below is read from ``GET /api/v1/deployments``, the progress socket
``WS /api/v1/deployments/{id}/stream`` and the ``output_excerpt`` the run's row stores. The
agent is the only process that reads the checkout, and its own record is what this module
asserts on:

* the agent reports ``succeeded`` only after ``git reset --hard <to_sha>`` left ``HEAD`` at
  ``to_sha`` and the compose restart argv exited zero (``agent/internal/channel/deploy.go``),
  so the row's pair of commits together with the commands echoed into the run's output is the
  product's own statement that the checkout moved and the service was recreated;
* the commit a rollback restored is proven by the *next* deployment's ``from_sha``, which is
  the commit the agent read out of the checkout before touching it;
* the fixture repository's two commits are never hardcoded: they are read from the deployment
  history the fixture's own runs leave, and a stack nothing has deployed to yet is deployed
  once here so the pair is on record. ``deploy/simhost/seed-repo.sh`` builds the same two
  commits in every image (fixed author dates, fixed content), so the shas are stable but
  still measured rather than assumed.

State is self-normalising. Every test measures the commit the checkout stands at from the
history, drives it where it needs it through the product's own endpoints, and leaves the
checkout deployed at the branch head with the ``demo`` service running and no deployment in
``running`` — so the module passes on a fresh stack and again on every consecutive run. Two
states a repeated run can meet are handled by measurement rather than assumption: restoring
the trailing commit rolls back the deploy whose own two commits are the trailing commit and
the head (a deploy that found the checkout already at the head moves nothing and would
restore the head), and a target an earlier run stored that a recreated simulated host's
agent was never told about is answered by writing one more target, which pushes the host's
whole target list again to its agent.

Host actions are limited to thirty a minute per user (plan 0.7.3), and the whole suite spends
one account's budget. A 429 is the server saying how long to wait, so that wait is honoured and
the identical request presented again with the same idempotency key — the only wait in this
module that is not a poll, and the reason a repeated run cannot fail on the budget it spent.
"""

from __future__ import annotations

import re
import time
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

import pytest
from support import ApiResponse, WsClosed, WsTimeout, new_request_id, wait_for
from websockets.exceptions import WebSocketException

pytestmark = pytest.mark.e2e

# The seeded host and the target the seed job gives it: the checkout, the compose file and the
# service the restart argv names are the ones deploy/simhost/seed-repo.sh builds.
SEEDED_HOST_NAME = "sim-host-a"
FIXTURE_REPO_PATH = "/srv/app"
FIXTURE_COMPOSE_FILE = "/srv/app/docker-compose.yml"
FIXTURE_SERVICE_NAME = "demo"
FIXTURE_REMOTE = "origin"
FIXTURE_BRANCH = "main"

# The restart step of a compose target as the agent echoes it into the run's output
# (plan 0.4.3: `docker compose -f <compose_file> up -d --no-deps <service>`). Seeing it in the
# output is what this module reads as "the service was restarted": the run reports
# ``succeeded`` only after that command exited zero.
RESTART_ARGV = "up -d --no-deps demo"

# A checkout path that is absolute and exists on the host but lies outside the one root the
# simulated host's agent is configured to deploy from (plan 0.4.3).
OUTSIDE_REPO_PATH = "/etc"

# A compose service name the fixture's compose file does not define: the git step before the
# restart runs and lands the branch head, and the restart itself cannot succeed.
MISSING_SERVICE_NAME = "fleetview-e2e-missing"

# A deployment's terminal statuses; anything else is still running.
TERMINAL_STATUSES = ("succeeded", "failed")

# The refusal code an agent answers a deploy of an id it holds no target for
# (`agent/internal/channel/deploy.go`). A run refused that way invokes nothing on the
# checkout, so the row records neither commit and this code is all its output holds.
TARGET_REFUSED_CODE = "deploy_failed"

# A resolved commit sha in the spelling the deployments table holds.
_SHA = re.compile(r"^[0-9a-f]{40}$")

# How long one deployment may take from the accepted POST to its terminal row, and how often
# its row is polled while it runs. A deploy is a fetch plus a compose recreate; two seconds
# keeps a run's progress from being polled faster than the host works (plan 0.14.1).
DEPLOY_TIMEOUT_SECONDS = 240.0
POLL_INTERVAL_SECONDS = 2.0

# Host actions are limited to thirty a minute per user (plan 0.7.3), and the whole suite
# spends one account's budget: a module re-run inside the window, or a full run whose modules
# sit next to each other, can meet a 429. The server says how long to wait, so the wait is
# honoured and the same request presented again — with the same idempotency key, so a replay
# can only return the deployment the first attempt created. The ceiling keeps a refusal from
# holding a run longer than a minute and a half.
RATE_LIMIT_WAIT_SECONDS = 90.0
RATE_LIMIT_POLL_SECONDS = 1.0

# The frame counts and statuses this module prints carry no payload and no credential
# (plan 0.14.1): only shas, counts and statuses are ever echoed into the test output.
_MAX_PRINTED_TEXT = 400


@dataclass(frozen=True, slots=True)
class Repository:
    """The fixture repository as the deployment history describes it."""

    host_id: str
    target_id: int
    # The commit the checkout trails the branch head by (commit 1 of the fixture).
    old_sha: str
    # The branch head the remote advertises and a deploy lands on (commit 2).
    new_sha: str


@dataclass(frozen=True, slots=True)
class Run:
    """One deployment this module started, with what its progress socket delivered."""

    deployment_id: int
    accepted_status: str
    frames: list[dict[str, Any]]
    transport: str
    observed_running: bool
    elapsed_seconds: float


# ------------------------------------------------------------------------------ the fleet


def _seeded_host(admin: Any) -> dict[str, Any]:
    """Return the seeded host's fleet row, or fail saying the seed job left it out."""
    for host in admin.get("/hosts"):
        if host["name"] == SEEDED_HOST_NAME:
            return dict(host)
    raise AssertionError(f"GET /api/v1/hosts holds no host named {SEEDED_HOST_NAME!r}")


def _targets(admin: Any, host_id: str) -> list[dict[str, Any]]:
    """Return every deployment target configured for one host."""
    return [dict(target) for target in admin.get(f"/hosts/{host_id}/deployment-targets")]


def _target_for(
    admin: Any,
    host_id: str,
    repo_path: str,
    *,
    service_name: str | None = None,
) -> dict[str, Any] | None:
    """Return the host's target for ``repo_path`` — and ``service_name`` when one is named.

    The API publishes no route that deletes a deployment target, so a target this module
    creates for a negative case is looked up before it is created again: repeated runs reuse
    the one row instead of adding another per run.
    """
    for target in _targets(admin, host_id):
        if target["repo_path"] != repo_path:
            continue
        if service_name is not None and target["service_name"] != service_name:
            continue
        return target
    return None


def _target_payload(repo_path: str, *, service_name: str, compose_file: str) -> dict[str, Any]:
    """Return the body that configures one compose deployment target for ``repo_path``."""
    return {
        "repo_path": repo_path,
        "remote": FIXTURE_REMOTE,
        "branch": FIXTURE_BRANCH,
        "service_kind": "compose",
        "service_name": service_name,
        "compose_file": compose_file,
    }


def _create_target(admin: Any, host_id: str, payload: dict[str, Any]) -> dict[str, Any]:
    """Create one deployment target, which re-pushes the host's whole target list.

    Every write to a host's managed configuration sends the host's effective agent
    configuration, and that configuration lists every stored deployment target. A target
    an earlier run created stays in PostgreSQL while a recreated simulated host comes back
    with only the configuration its seed wrote, so the host can hold a target its agent
    was never told about; writing one more target is what tells the agent again.
    """
    created = admin.post(f"/hosts/{host_id}/deployment-targets", payload=payload)
    return dict(created["target"])


def _rows(admin: Any, host_id: str, *, status: str | None = None) -> list[dict[str, Any]]:
    """Return a host's deployment history, newest first, optionally filtered by status."""
    params: dict[str, Any] = {"host_id": host_id}
    if status is not None:
        params["status"] = status
    return [dict(row) for row in admin.get("/deployments", params=params)]


def _fixture_rows(admin: Any, repository: Repository) -> list[dict[str, Any]]:
    """Return the fixture target's deployment rows, newest first."""
    rows = _rows(admin, repository.host_id)
    return [row for row in rows if int(row["target_id"]) == repository.target_id]


def _deployment(admin: Any, host_id: str, deployment_id: int) -> dict[str, Any]:
    """Return one deployment row from the host's history."""
    for row in _rows(admin, host_id):
        if int(row["id"]) == deployment_id:
            return row
    raise AssertionError(f"GET /api/v1/deployments holds no row {deployment_id} for {host_id}")


def _latest_matching(
    admin: Any,
    repository: Repository,
    *,
    kind: str | None = None,
    status: str | None = None,
    from_sha: str | None = None,
    to_sha: str | None = None,
) -> dict[str, Any] | None:
    """Return the newest row of the fixture target matching every field that is given."""
    for row in _fixture_rows(admin, repository):
        if kind is not None and row["kind"] != kind:
            continue
        if status is not None and row["status"] != status:
            continue
        if from_sha is not None and row["from_sha"] != from_sha:
            continue
        if to_sha is not None and row["to_sha"] != to_sha:
            continue
        return row
    return None


def _current_head(admin: Any, repository: Repository) -> str:
    """Return the commit the fixture checkout stands at, as its history records it.

    Every deployment of the fixture target this module starts ends ``succeeded``, so the
    newest row that recorded an arriving commit names where the checkout was left. A stack
    nothing has deployed to yet stands where the fixture script leaves it — on the commit
    that trails the branch head.
    """
    for row in _fixture_rows(admin, repository):
        sha = row["to_sha"]
        if isinstance(sha, str) and _SHA.match(sha):
            return sha
    return repository.old_sha


# --------------------------------------------------------------------------- deployments


def _read_progress(
    admin: Any,
    host_id: str,
    deployment_id: int,
    *,
    timeout: float = DEPLOY_TIMEOUT_SECONDS,
) -> tuple[list[dict[str, Any]], str, bool]:
    """Read one deployment's progress socket until its terminal status frame.

    Returns the frames, the transport that carried them and whether the row was still
    ``running`` when the first output frame arrived — the difference between watching a live
    run and reading a finished one's replay. The socket authenticates with a single-use
    ``stream`` ticket and the account's refresh cookie (plan 0.4.5), and replays what the run
    printed so far before following it, so connecting just after the POST shows the whole
    sequence. A socket that refuses the handshake or stalls is not a failure of the
    deployment: the frames gathered so far are returned and the transport string says what
    happened, and the caller reads the row instead.
    """
    ticket = admin.post("/stream/tickets", payload={"resource": "stream", "params": {}})
    try:
        socket = admin.ws(f"/deployments/{deployment_id}/stream", {"ticket": str(ticket["ticket"])})
    except (OSError, WebSocketException) as error:
        # A handshake the server refuses or cannot complete is not a failure of the
        # deployment: the caller reads the run's row and the transport string says so.
        return [], f"progress socket refused the handshake ({type(error).__name__})", False
    frames: list[dict[str, Any]] = []
    observed_running = False
    checked = False
    deadline = time.monotonic() + timeout
    try:
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            try:
                frame = dict(socket.recv(remaining))
            except (WsTimeout, WsClosed):
                break
            frames.append(frame)
            if not checked and frame.get("type") == "output":
                checked = True
                observed_running = _deployment(admin, host_id, deployment_id)["status"] == "running"
            if frame.get("type") == "status" and frame.get("status") in TERMINAL_STATUSES:
                break
    finally:
        socket.close()
    return frames, f"WS /api/v1/deployments/{deployment_id}/stream", observed_running


def _post_exchange(admin: Any, path: str, payload: dict[str, Any]) -> ApiResponse:
    """POST one host action and return its exchange, waiting out a rate-limit window.

    Every deploy, rollback and refused deploy in this module is a host action, which
    plan 0.7.3 limits to thirty a minute per user. A 429 is the server saying how long to
    wait, so the wait is honoured and the identical body presented again: the answer to a
    refused attempt is not a deployment, and the key it carries makes a replay harmless.
    """

    def attempt() -> ApiResponse | None:
        exchange = admin.call("POST", path, payload=payload)
        return None if exchange.status == 429 else exchange

    return wait_for(
        attempt,
        timeout=RATE_LIMIT_WAIT_SECONDS,
        interval=RATE_LIMIT_POLL_SECONDS,
        what=f"POST {path} to be accepted rather than rate limited",
    )


def _post_action(admin: Any, path: str, payload: dict[str, Any]) -> Any:
    """POST one host action that must be accepted, and return its decoded body."""
    exchange = _post_exchange(admin, path, payload)
    assert exchange.status in (200, 201, 202), (
        f"POST {path} answered {exchange.status}: {exchange.body!r}"
    )
    return exchange.body


def _deploy(admin: Any, host_id: str, target_id: int) -> Run:
    """Start one deployment of a configured target with ``ref`` omitted, and read its progress.

    ``ref`` is omitted on purpose: the branch head is what the target configures, and no
    branch name, path or command string ever leaves this module as deploy input (plan 0.4.3).
    """
    started = time.monotonic()
    accepted = _post_action(
        admin,
        "/deployments",
        payload={
            "host_id": host_id,
            "target_id": target_id,
            "request_id": new_request_id(),
        },
    )
    deployment_id = int(accepted["deployment_id"])
    accepted_status = str(accepted["status"])
    assert accepted_status in ("running", "succeeded"), (
        f"POST /api/v1/deployments answered status {accepted_status!r} for deployment "
        f"{deployment_id}"
    )
    frames, transport, observed_running = _read_progress(admin, host_id, deployment_id)
    return Run(
        deployment_id=deployment_id,
        accepted_status=accepted_status,
        frames=frames,
        transport=transport,
        observed_running=observed_running,
        elapsed_seconds=time.monotonic() - started,
    )


def _wait_terminal(admin: Any, host_id: str, deployment_id: int) -> dict[str, Any]:
    """Poll one deployment row until it reaches a terminal status, and return it."""
    return wait_for(
        lambda: (
            row
            if (row := _deployment(admin, host_id, deployment_id))["status"] in TERMINAL_STATUSES
            else None
        ),
        timeout=DEPLOY_TIMEOUT_SECONDS,
        interval=POLL_INTERVAL_SECONDS,
        what=f"deployment {deployment_id} to reach a terminal status",
    )


def _deploy_and_settle(admin: Any, host_id: str, target_id: int) -> tuple[Run, dict[str, Any]]:
    """Start one deployment, wait for its terminal row and return both."""
    run = _deploy(admin, host_id, target_id)
    return run, _wait_terminal(admin, host_id, run.deployment_id)


def _rollback(
    admin: Any, host_id: str, deployment_id: int
) -> tuple[int, list[dict[str, Any]], str]:
    """Roll one deployment back and read the rollback's own progress socket."""
    accepted = _post_action(
        admin,
        f"/deployments/{deployment_id}/rollback",
        payload={"request_id": new_request_id()},
    )
    rollback_id = int(accepted["deployment_id"])
    assert rollback_id != deployment_id, "the rollback rewrote the deployment it reversed"
    frames, transport, _observed = _read_progress(admin, host_id, rollback_id)
    return rollback_id, frames, transport


# ------------------------------------------------------------------------------ evidence


def _output_text(frames: Sequence[dict[str, Any]]) -> str:
    """Return the output lines a progress socket delivered, newline-joined."""
    return "\n".join(
        str(frame.get("line") or "") for frame in frames if frame.get("type") == "output"
    )


def _evidence(run: Run, row: dict[str, Any]) -> tuple[str, str]:
    """Return the run's output text and where it came from.

    The progress socket is preferred: for a live run it carries the agent's lines as they
    arrive, and for a finished one it replays the stored excerpt. A socket that delivered no
    output line at all falls back to the row's own ``output_excerpt``, which is the text the
    replay is built from.
    """
    streamed = _output_text(run.frames)
    if streamed.strip():
        return streamed, "progress socket"
    return str(row.get("output_excerpt") or ""), "stored output_excerpt"


def _restart_output(text: str) -> str:
    """Return what the run printed after the restart command's echo — compose's own report.

    The agent echoes ``+ docker compose ... up -d --no-deps <service>`` before running it, and
    compose answers by naming the container it recreated or left running. That answer is what
    distinguishes a restart the host really performed from a command the agent only announced.
    """
    index = text.find(RESTART_ARGV)
    return "" if index < 0 else text[index + len(RESTART_ARGV) :]


def _excerpt(text: str) -> str:
    """Return a bounded prefix of ``text`` for a test-output note."""
    clipped = " ".join(text.split())
    return clipped[:_MAX_PRINTED_TEXT]


def _refused_before_starting(row: dict[str, Any], text: str) -> bool:
    """Whether the host answered the deploy without reading its checkout.

    An agent that holds no target of the requested id refuses the run before it invokes
    anything, so the row records neither commit and its output is the refusal code alone.
    """
    return (
        row["status"] == "failed"
        and row["from_sha"] is None
        and row["to_sha"] is None
        and text.strip() == TARGET_REFUSED_CODE
    )


def _deploy_on_a_known_target(
    admin: Any,
    host_id: str,
    target: dict[str, Any],
    payload: dict[str, Any],
) -> tuple[Run, dict[str, Any], str, str]:
    """Deploy ``target``, re-issuing the host's target list once if its agent lacks it.

    Returns the run, its terminal row, the recorded output and where that output came
    from. A host that refuses the run before starting it is holding a target its agent was
    never told about, so one more target is written to push the list again and the run is
    repeated on the same target — the row a rollback reverses then names the target the
    history already holds. The note printed makes a run that recovered this way visible.
    """
    run, row = _deploy_and_settle(admin, host_id, int(target["id"]))
    text, source = _evidence(run, row)
    if not _refused_before_starting(row, text):
        return run, row, text, source
    print(
        f"NOTE deployment {row['id']} of target {target['id']} was refused before the host read "
        f"its checkout ({_excerpt(text)!r}); writing a target re-pushes the host's target list"
    )
    _create_target(admin, host_id, payload)
    run, row = _deploy_and_settle(admin, host_id, int(target["id"]))
    text, source = _evidence(run, row)
    return run, row, text, source


# ------------------------------------------------------------------------------ fixture


def _resolve_pair(rows: Sequence[dict[str, Any]]) -> tuple[str, str] | None:
    """Return the fixture's ``(trailing, head)`` commits as the target's history records them.

    A successful ``deploy`` lands on the branch head, so its ``to_sha`` is that head and the
    other commit the history names is the one the checkout trailed by. A rollback row states
    the same pair the other way round. A history holding only no-op deploys or failures names
    one commit and answers ``None``, which is what makes the caller deploy once.
    """
    seen = {
        sha
        for row in rows
        for sha in (row.get("from_sha"), row.get("to_sha"))
        if isinstance(sha, str) and _SHA.match(sha)
    }
    for row in rows:
        if row.get("status") != "succeeded":
            continue
        to_sha = row.get("to_sha")
        if row.get("kind") == "deploy" and isinstance(to_sha, str):
            other = seen - {to_sha}
            if len(other) == 1:
                return other.pop(), to_sha
        if row.get("kind") == "rollback" and isinstance(row.get("from_sha"), str) and to_sha:
            return str(to_sha), str(row["from_sha"])
    return None


@pytest.fixture(scope="module")
def repository(admin: Any) -> Repository:
    """Resolve the fixture target and the repository's two commits from the API.

    The shas are never hardcoded: they are read from the deployment history the fixture's own
    runs leave behind. A stack nothing has deployed to yet records no pair, so one deploy of
    the seeded target is issued here — the commit the agent found in the checkout and the one
    it landed on are the pair every test below is derived from.
    """
    host = _seeded_host(admin)
    host_id = str(host["id"])
    target = _target_for(admin, host_id, FIXTURE_REPO_PATH)
    if target is None:
        pytest.skip(
            f"{SEEDED_HOST_NAME} has no deployment target on {FIXTURE_REPO_PATH}; the seed job "
            "creates one for each simulated host"
        )
    target_id = int(target["id"])
    rows = [row for row in _rows(admin, host_id) if int(row["target_id"]) == target_id]
    pair = _resolve_pair(rows)
    if pair is None:
        _run, row = _deploy_and_settle(admin, host_id, target_id)
        assert row["status"] == "succeeded", (
            f"the fixture's first deploy ended {row['status']!r}: "
            f"{_excerpt(str(row.get('output_excerpt') or ''))!r}"
        )
        pair = (str(row["from_sha"]), str(row["to_sha"]))
    old_sha, new_sha = pair
    assert _SHA.match(old_sha) and _SHA.match(new_sha), (
        f"the fixture history names {old_sha!r} and {new_sha!r}, which are not two commit shas"
    )
    assert old_sha != new_sha, (
        f"the fixture history names one commit ({old_sha!r}) twice, so the checkout never moved"
    )
    return Repository(host_id=host_id, target_id=target_id, old_sha=old_sha, new_sha=new_sha)


# ------------------------------------------------------------------------ state drivers


def _land_on_head(admin: Any, repository: Repository) -> dict[str, Any]:
    """Return the row that landed the checkout on the branch head, deploying if it is behind."""
    latest = _latest_matching(admin, repository, status="succeeded")
    if _current_head(admin, repository) == repository.new_sha and latest is not None:
        return latest
    _run, row = _deploy_and_settle(admin, repository.host_id, repository.target_id)
    assert row["status"] == "succeeded", (
        f"deploying the fixture target ended {row['status']!r}: "
        f"{_excerpt(str(row.get('output_excerpt') or ''))!r}"
    )
    assert row["to_sha"] == repository.new_sha, (
        f"the deploy landed on {row['to_sha']!r}, not the branch head {repository.new_sha!r}"
    )
    return row


def _land_on_tail(admin: Any, repository: Repository) -> dict[str, Any] | None:
    """Leave the checkout on the commit it trails the branch head by, and return that row.

    A stack a previous run already deployed stands on the branch head; rolling back the
    deploy that moved the checkout there is what puts the fixture where a fresh build
    starts, so the deploy under test is a real forward move rather than a no-op reset. A
    deploy that found the checkout already at the head records the head as both of its
    commits, and rolling that row back restores the head again, so the row to reverse is
    the one whose two commits are the trailing commit and the head.
    """
    if _current_head(admin, repository) == repository.old_sha:
        rows = _fixture_rows(admin, repository)
        return rows[0] if rows else None
    previous = _latest_matching(
        admin,
        repository,
        kind="deploy",
        status="succeeded",
        from_sha=repository.old_sha,
        to_sha=repository.new_sha,
    )
    if previous is None:
        raise AssertionError(
            f"the fixture checkout stands at {repository.new_sha!r} and the history records no "
            f"successful deploy that moved {repository.old_sha[:12]} there, so no row names the "
            "trailing commit to roll back to"
        )
    rollback_id, _frames, _transport = _rollback(admin, repository.host_id, int(previous["id"]))
    rolled = _wait_terminal(admin, repository.host_id, rollback_id)
    assert rolled["status"] == "succeeded", (
        f"restoring the trailing commit ended {rolled['status']!r}: "
        f"{_excerpt(str(rolled.get('output_excerpt') or ''))!r}"
    )
    assert rolled["to_sha"] == repository.old_sha, (
        f"the rollback restored {rolled['to_sha']!r}, not the trailing commit "
        f"{repository.old_sha!r}"
    )
    return rolled


def _moving_deploy(admin: Any, repository: Repository) -> dict[str, Any]:
    """Return the newest successful deploy that moved the checkout to the branch head.

    When the history holds none — a stack only ever deployed while already at the head — one
    is created by restoring the trailing commit and deploying forward again, so the row a
    rollback reverses always describes a real move.
    """
    row = _latest_matching(
        admin,
        repository,
        kind="deploy",
        status="succeeded",
        from_sha=repository.old_sha,
        to_sha=repository.new_sha,
    )
    if row is not None:
        return row
    _land_on_tail(admin, repository)
    _run, landed = _deploy_and_settle(admin, repository.host_id, repository.target_id)
    assert landed["status"] == "succeeded", (
        f"deploying the fixture target ended {landed['status']!r}: "
        f"{_excerpt(str(landed.get('output_excerpt') or ''))!r}"
    )
    return landed


# ------------------------------------------------------------------------------- tests


def test_deploy_advances_the_checkout_and_restarts_the_service(
    admin: Any, repository: Repository
) -> None:
    """A deploy lands the branch head, records the move and restarts the configured service."""
    _land_on_tail(admin, repository)
    pre_head = _current_head(admin, repository)
    assert pre_head == repository.old_sha, (
        f"the fixture checkout stands at {pre_head!r} after restoring the trailing commit "
        f"{repository.old_sha!r}"
    )

    run, row = _deploy_and_settle(admin, repository.host_id, repository.target_id)
    print(
        f"MEASURE deploy {row['id']} on {SEEDED_HOST_NAME}: {pre_head[:12]} -> "
        f"{str(row['to_sha'])[:12]} in {run.elapsed_seconds:.1f}s, status={row['status']!r}, "
        f"{len(run.frames)} progress frame(s) over {run.transport}"
    )
    assert row["status"] == "succeeded", (
        f"the deploy ended {row['status']!r}: {_excerpt(str(row.get('output_excerpt') or ''))!r}"
    )
    assert row["kind"] == "deploy", f"the row is of kind {row['kind']!r}"
    assert row["from_sha"] == pre_head, (
        f"the deploy recorded from_sha {row['from_sha']!r}, where the checkout stood at "
        f"{pre_head!r}"
    )
    assert row["to_sha"] == repository.new_sha, (
        f"the deploy landed on {row['to_sha']!r}, not the branch head {repository.new_sha!r}"
    )
    assert row["finished_at"], "the succeeded deployment carries no finished_at"

    text, source = _evidence(run, row)
    assert "git fetch" in text or "git ls-remote" in text, (
        f"the run's output ({source}) names no fetch step: {_excerpt(text)!r}"
    )
    assert "git reset --hard" in text and repository.new_sha in text, (
        f"the run's output ({source}) does not show the reset to {repository.new_sha[:12]}: "
        f"{_excerpt(text)!r}"
    )
    assert RESTART_ARGV in text, (
        f"the run's output ({source}) does not show the restart of {FIXTURE_SERVICE_NAME!r} "
        f"({RESTART_ARGV!r}): {_excerpt(text)!r}"
    )
    assert text.find("git reset --hard") < text.find(RESTART_ARGV), (
        f"the run's output ({source}) restarts the service before it resets the checkout: "
        f"{_excerpt(text)!r}"
    )
    reported = _restart_output(text)
    assert FIXTURE_SERVICE_NAME in reported, (
        f"the run's output ({source}) carries no compose report on {FIXTURE_SERVICE_NAME!r} "
        f"after the restart command, so the host's answer to the restart is not on record: "
        f"{_excerpt(reported)!r}"
    )
    excerpt = str(row.get("output_excerpt") or "")
    assert RESTART_ARGV in excerpt, (
        f"the stored output_excerpt does not record the restart step: {_excerpt(excerpt)!r}"
    )

    status_frames = [frame for frame in run.frames if frame.get("type") == "status"]
    if status_frames:
        assert status_frames[-1].get("status") == "succeeded", (
            f"the stream's terminal frame reports {status_frames[-1]!r}"
        )
        assert status_frames[-1].get("to_sha") == repository.new_sha, (
            f"the stream's terminal frame carries to_sha {status_frames[-1].get('to_sha')!r}, "
            f"the row records {row['to_sha']!r}"
        )
    print(f"MEASURE deploy evidence of the git and restart steps: {source}, {len(text)} chars")


def test_rollback_returns_the_checkout_to_the_previous_commit(
    admin: Any, repository: Repository
) -> None:
    """A rollback is a new row naming the reverse move, and the next deploy proves where it left."""
    _land_on_head(admin, repository)
    deploy = _moving_deploy(admin, repository)
    assert deploy["to_sha"] == repository.new_sha, (
        f"the deployment to reverse lands {deploy['to_sha']!r}, not the branch head "
        f"{repository.new_sha!r}"
    )
    assert deploy["from_sha"] == repository.old_sha, (
        f"the deployment to reverse starts at {deploy['from_sha']!r}, not the trailing commit "
        f"{repository.old_sha!r}"
    )
    before = dict(deploy)

    rollback_id, frames, transport = _rollback(admin, repository.host_id, int(deploy["id"]))
    rolled = _wait_terminal(admin, repository.host_id, rollback_id)
    print(
        f"MEASURE rollback {rollback_id} of deploy {deploy['id']}: "
        f"{str(before['to_sha'])[:12]} -> {str(rolled['to_sha'])[:12]}, "
        f"status={rolled['status']!r}, {len(frames)} progress frame(s) over {transport}"
    )
    assert rolled["status"] == "succeeded", (
        f"the rollback ended {rolled['status']!r}: "
        f"{_excerpt(str(rolled.get('output_excerpt') or ''))!r}"
    )
    assert rolled["kind"] == "rollback", f"the row is of kind {rolled['kind']!r}"
    assert frames or "refused" in transport, (
        f"the rollback's progress transport ({transport}) delivered no frame at all"
    )
    assert rolled["from_sha"] == before["to_sha"], (
        f"the rollback started from {rolled['from_sha']!r}, not the commit the deploy left "
        f"({before['to_sha']!r})"
    )
    assert rolled["to_sha"] == before["from_sha"], (
        f"the rollback restored {rolled['to_sha']!r}, not the commit the deploy replaced "
        f"({before['from_sha']!r})"
    )
    assert rolled["finished_at"], "the succeeded rollback carries no finished_at"

    # The deployment the rollback reverses keeps its own record (plan 0.7.2).
    reversed_row = _deployment(admin, repository.host_id, int(deploy["id"]))
    assert reversed_row["status"] == "succeeded", (
        f"the reversed deployment now reads {reversed_row['status']!r}"
    )
    assert reversed_row["kind"] == before["kind"] == "deploy"
    assert reversed_row["to_sha"] == before["to_sha"]
    assert reversed_row["from_sha"] == before["from_sha"]

    # The checkout stands where the rollback put it: the next deploy starts from that commit.
    again_run, again = _deploy_and_settle(admin, repository.host_id, repository.target_id)
    print(
        f"MEASURE redeploy {again['id']}: {str(again['from_sha'])[:12]} -> "
        f"{str(again['to_sha'])[:12]} in {again_run.elapsed_seconds:.1f}s, "
        f"status={again['status']!r}"
    )
    assert again["status"] == "succeeded", (
        f"the deploy after the rollback ended {again['status']!r}: "
        f"{_excerpt(str(again.get('output_excerpt') or ''))!r}"
    )
    assert again["from_sha"] == rolled["to_sha"] == repository.old_sha, (
        f"after the rollback restored {rolled['to_sha']!r} the next deploy started from "
        f"{again['from_sha']!r}"
    )
    assert again["to_sha"] == repository.new_sha, (
        f"the deploy after the rollback landed on {again['to_sha']!r}, not the branch head "
        f"{repository.new_sha!r}"
    )
    print(
        f"MEASURE commits: trailing={repository.old_sha} head={repository.new_sha} "
        f"deploy_row={deploy['id']} rollback_row={rollback_id} redeploy_row={again['id']}"
    )


def test_deployment_progress_is_streamed(admin: Any, repository: Repository) -> None:
    """The progress socket reports a run, and always ends with the run's terminal status."""
    _land_on_head(admin, repository)
    run, row = _deploy_and_settle(admin, repository.host_id, repository.target_id)
    assert row["status"] == "succeeded", (
        f"the deploy ended {row['status']!r}: {_excerpt(str(row.get('output_excerpt') or ''))!r}"
    )
    print(
        f"MEASURE deployment {run.deployment_id} progress: {len(run.frames)} frame(s) over "
        f"{run.transport}; the row was still running when the first output frame arrived: "
        f"{run.observed_running}"
    )
    assert run.frames, (
        f"the progress transport {run.transport} delivered no frame for deployment "
        f"{run.deployment_id}"
    )
    status_frames = [frame for frame in run.frames if frame.get("type") == "status"]
    assert status_frames, (
        f"the progress transport {run.transport} delivered no status frame; the frame types "
        f"were {[frame.get('type') for frame in run.frames][:10]!r}"
    )
    assert status_frames[-1].get("status") == "succeeded", (
        f"the terminal status frame reports {status_frames[-1]!r}"
    )
    assert status_frames[-1].get("to_sha") == row["to_sha"] == repository.new_sha, (
        f"the terminal status frame carries to_sha {status_frames[-1].get('to_sha')!r}, the row "
        f"records {row['to_sha']!r}"
    )

    output_frames = [frame for frame in run.frames if frame.get("type") == "output"]
    if output_frames:
        streamed = _output_text(run.frames)
        assert RESTART_ARGV in streamed, (
            f"the streamed output does not show the restart step ({RESTART_ARGV!r}): "
            f"{_excerpt(streamed)!r}"
        )
        assert FIXTURE_SERVICE_NAME in _restart_output(streamed), (
            f"the streamed output carries no compose report on {FIXTURE_SERVICE_NAME!r} after "
            f"the restart command: {_excerpt(_restart_output(streamed))!r}"
        )
        if run.observed_running:
            print(
                f"NOTE live streaming observed: the socket delivered {len(output_frames)} output "
                f"frame(s) while the row was still running"
            )
        else:
            print(
                f"NOTE the socket replayed {len(output_frames)} output line(s) of a run that had "
                "already finished; live streaming was not observed for this run"
            )
        return

    excerpt = str(row.get("output_excerpt") or "")
    assert "git reset --hard" in excerpt and RESTART_ARGV in excerpt, (
        f"the socket delivered status frames only and the stored output_excerpt names neither "
        f"the reset nor the restart: {_excerpt(excerpt)!r}"
    )
    print(
        "NOTE the progress socket delivered status frames only; the run's output is evidenced "
        "by the row's output_excerpt"
    )


def test_a_ref_carrying_shell_text_is_refused_before_any_row(admin: Any) -> None:
    """A revision that is not a validated ref is refused with no deployment created."""
    host = _seeded_host(admin)
    host_id = str(host["id"])
    target = _target_for(admin, host_id, FIXTURE_REPO_PATH)
    if target is None:
        pytest.skip(
            f"{SEEDED_HOST_NAME} has no deployment target on {FIXTURE_REPO_PATH}; the seed job "
            "creates one for each simulated host"
        )
    before = {int(row["id"]) for row in _rows(admin, host_id)}
    exchange = _post_exchange(
        admin,
        "/deployments",
        payload={
            "host_id": host_id,
            "target_id": int(target["id"]),
            "ref": "main; rm -rf /",
            "request_id": new_request_id(),
        },
    )
    assert exchange.status in (400, 422), (
        f"a ref carrying shell text answered {exchange.status}: {exchange.body!r}"
    )
    assert exchange.error_code == "validation_error", (
        f"the refusal carries code {exchange.error_code!r}"
    )
    after = {int(row["id"]) for row in _rows(admin, host_id)}
    assert after == before, f"the refused request still created deployment(s) {after - before}"
    print(
        f"MEASURE ref refusal: {exchange.status} {exchange.error_code}, no deployment row created"
    )


def test_a_checkout_outside_the_configured_root_is_refused_before_git(
    admin: Any, repository: Repository
) -> None:
    """A target whose checkout the host may not deploy from ends failed with no commit recorded."""
    host_id = repository.host_id
    target = _target_for(admin, host_id, OUTSIDE_REPO_PATH, service_name=FIXTURE_SERVICE_NAME)
    payload = _target_payload(
        OUTSIDE_REPO_PATH,
        service_name=FIXTURE_SERVICE_NAME,
        compose_file=f"{OUTSIDE_REPO_PATH}/docker-compose.yml",
    )
    if target is None:
        created = admin.call("POST", f"/hosts/{host_id}/deployment-targets", payload=payload)
        if created.status >= 400:
            assert created.status in (400, 422), (
                f"POST /hosts/{host_id}/deployment-targets answered {created.status}: "
                f"{created.body!r}"
            )
            assert created.error_code == "validation_error", (
                f"the refusal carries code {created.error_code!r}"
            )
            print(
                f"NOTE the control plane refused the target on {OUTSIDE_REPO_PATH} itself: "
                f"{created.status} {created.error_code}"
            )
            return
        target = dict(created.body["target"])

    head_before = _current_head(admin, repository)
    run, failed, text, source = _deploy_on_a_known_target(admin, host_id, target, payload)
    print(
        f"MEASURE deploy {failed['id']} of the target on {OUTSIDE_REPO_PATH}: "
        f"status={failed['status']!r}, from_sha={failed['from_sha']!r}, "
        f"to_sha={failed['to_sha']!r}, {run.elapsed_seconds:.1f}s; output ({source}): "
        f"{_excerpt(text)!r}"
    )
    assert failed["status"] == "failed", (
        f"a deploy of a checkout at {OUTSIDE_REPO_PATH} ended {failed['status']!r}; the agent "
        "must refuse a checkout outside what it is configured to deploy from"
    )
    assert failed["to_sha"] is None, (
        f"the refused deploy recorded to_sha {failed['to_sha']!r}, so the git step ran"
    )
    assert failed["from_sha"] is None, (
        f"the refused deploy recorded from_sha {failed['from_sha']!r}, so the git step ran"
    )
    assert failed["finished_at"], "the failed deployment carries no finished_at"
    assert "git reset --hard" not in text, (
        f"the run's output ({source}) shows the reset step ran for a checkout outside the root: "
        f"{_excerpt(text)!r}"
    )
    assert _current_head(admin, repository) == head_before, (
        f"the refused deploy moved the fixture checkout off {head_before!r}"
    )

    # Nothing was recorded to roll back to, so the API refuses the rollback rather than
    # guessing a commit (plan 0.7.3): 409 conflict.
    refused = _post_exchange(
        admin,
        f"/deployments/{failed['id']}/rollback",
        payload={"request_id": new_request_id()},
    )
    assert refused.status == 409, (
        f"rolling back a deployment that recorded no commit answered {refused.status}: "
        f"{refused.body!r}"
    )
    assert refused.error_code == "conflict", f"the refusal carries code {refused.error_code!r}"
    print(f"MEASURE refusing a rollback of the failed row: {refused.status} {refused.error_code}")


def test_a_failing_restart_marks_the_deployment_failed_and_keeps_the_rollback_target(
    admin: Any, repository: Repository
) -> None:
    """A restart that cannot succeed fails the run and keeps the last good row the target."""
    host_id = repository.host_id
    _land_on_head(admin, repository)
    previous = _moving_deploy(admin, repository)
    assert previous["to_sha"] == repository.new_sha and previous["from_sha"] == repository.old_sha

    target = _target_for(admin, host_id, FIXTURE_REPO_PATH, service_name=MISSING_SERVICE_NAME)
    payload = _target_payload(
        FIXTURE_REPO_PATH,
        service_name=MISSING_SERVICE_NAME,
        compose_file=FIXTURE_COMPOSE_FILE,
    )
    if target is None:
        target = _create_target(admin, host_id, payload)

    pre_head = _current_head(admin, repository)
    run, failed, _text, _source = _deploy_on_a_known_target(admin, host_id, target, payload)
    print(
        f"MEASURE deploy {failed['id']} with a restart that cannot succeed: "
        f"{str(failed['from_sha'])[:12]} -> {str(failed['to_sha'])[:12]} in "
        f"{run.elapsed_seconds:.1f}s, status={failed['status']!r}"
    )
    assert failed["status"] == "failed", (
        f"a deploy whose service {MISSING_SERVICE_NAME!r} does not exist ended "
        f"{failed['status']!r}: {_excerpt(str(failed.get('output_excerpt') or ''))!r}"
    )
    assert failed["kind"] == "deploy", f"the row is of kind {failed['kind']!r}"
    assert failed["from_sha"] == pre_head, (
        f"the failing run recorded from_sha {failed['from_sha']!r}, where the checkout stood at "
        f"{pre_head!r}"
    )
    assert failed["to_sha"] == repository.new_sha, (
        f"the failing run recorded to_sha {failed['to_sha']!r}; the git step lands the branch "
        f"head ({repository.new_sha!r}) before the restart runs"
    )
    assert failed["finished_at"], "the failed deployment carries no finished_at"

    listed_failed = {int(row["id"]) for row in _rows(admin, host_id, status="failed")}
    assert int(failed["id"]) in listed_failed, (
        f"GET /deployments?status=failed does not list the failed row {failed['id']}"
    )

    # The last successful deployment is untouched and still names a rollback target.
    still = _deployment(admin, host_id, int(previous["id"]))
    assert still["status"] == "succeeded", (
        f"the last successful deployment now reads {still['status']!r}"
    )
    assert still["to_sha"] == previous["to_sha"] and still["from_sha"] == previous["from_sha"], (
        f"the last successful deployment's commits changed: {still['from_sha']!r} -> "
        f"{still['to_sha']!r}"
    )
    rollback_id, _frames, _transport = _rollback(admin, host_id, int(previous["id"]))
    rolled = _wait_terminal(admin, host_id, rollback_id)
    print(
        f"MEASURE rollback {rollback_id} of the last successful deploy {previous['id']} after "
        f"the failed run: {str(rolled['from_sha'])[:12]} -> {str(rolled['to_sha'])[:12]}, "
        f"status={rolled['status']!r}"
    )
    assert rolled["status"] == "succeeded", (
        f"the rollback of the last successful deployment ended {rolled['status']!r}: "
        f"{_excerpt(str(rolled.get('output_excerpt') or ''))!r}"
    )
    assert rolled["kind"] == "rollback", f"the row is of kind {rolled['kind']!r}"
    assert rolled["from_sha"] == previous["to_sha"] == repository.new_sha
    assert rolled["to_sha"] == previous["from_sha"] == repository.old_sha

    # A deploy of the seeded target leaves the fixture deployed at the branch head again.
    restore_run, restored = _deploy_and_settle(admin, host_id, repository.target_id)
    print(
        f"MEASURE restoring deploy {restored['id']}: {str(restored['from_sha'])[:12]} -> "
        f"{str(restored['to_sha'])[:12]} in {restore_run.elapsed_seconds:.1f}s, "
        f"status={restored['status']!r}"
    )
    assert restored["status"] == "succeeded", (
        f"the restoring deploy ended {restored['status']!r}: "
        f"{_excerpt(str(restored.get('output_excerpt') or ''))!r}"
    )
    assert restored["from_sha"] == rolled["to_sha"] == repository.old_sha
    assert restored["to_sha"] == repository.new_sha
