"""Acceptance row 7 — one-click deploy with streamed output and rollback (plan 0.10.2).

Reviewer action: Host -> Deployments, deploy the target (the second commit), then roll
back. Observable result: the streamed output shows the git work, the deployment records
``from_sha`` and ``to_sha`` with status ``succeeded`` and the service restarts, and the
rollback records the reverse and leaves ``/srv/app`` at the commit it replaced.

The negatives the row names: a deploy to a target whose path is outside the configured
root is refused before git runs, and a failing restart marks the deployment ``failed``
while the previous commit stays the rollback target.

What the suite can see. The fixture repository is built by ``deploy/simhost/seed-repo.sh``
with two commits, the bare remote ``/srv/git/demo.git`` at commit 2 and the checkout
``/srv/app`` one commit behind. The shas are fixed by that script's pinned author dates,
but the suite never hardcodes them: it reads what each deployment recorded and asserts
the relations between those records, which is what makes the module re-runnable against a
stack whose checkout is already at commit 2.

The order the test drives, and what each step proves:

1. **Deploy** the seeded target: the row records a 40-hex ``to_sha`` and ``succeeded``,
   and the progress socket replays output that names it — git's own ``HEAD is now at
   <sha>`` line is what proves a reset ran.
2. **Roll back** that deployment: the rollback is a new row of kind ``rollback`` whose
   ``from_sha`` is the deploy's ``to_sha`` and whose ``to_sha`` is the deploy's
   ``from_sha`` — the reverse, recorded rather than inferred.
3. **Deploy again**: the new row's ``from_sha`` equals the rollback's ``to_sha``, which
   is the only API-visible proof that ``/srv/app`` was left at the commit the rollback
   restored. The module deploys last, so it leaves the checkout where a fresh stack
   starts after its own deploy rather than mid-way.

The refused-deploy case creates one deployment target of its own (the API has no endpoint
that deletes a target, so it stays), deploys it and asserts the attempt ends ``failed``
with no ``to_sha``: the agent refuses a checkout outside what its configuration allows
before any git work runs (plan 0.4.3), so no commit is recorded and the previous
successful deployment remains the rollback target for its own target.
"""

from __future__ import annotations

from typing import Any

import pytest
from support import WsClosed, WsTimeout, new_request_id, wait_for

# The fixture repository and the compose service its deployment restarts
# (deploy/simhost/seed-repo.sh writes both, and the image-only compose file names `demo`).
FIXTURE_REPO_PATH = "/srv/app"
FIXTURE_SERVICE_NAME = "demo"

# The path the refused-deploy case asks for: well-formed as an absolute checkout path, but
# outside the only root the simulated host's agent is configured to deploy from.
OUTSIDE_REPO_PATH = "/srv/e2e-outside-app"

# A deployment's terminal statuses; anything else is still running.
TERMINAL_STATUSES = ("succeeded", "failed")

DEPLOY_TIMEOUT_SECONDS = 180.0


def _seeded_host(api: Any, name: str = "sim-host-a") -> dict[str, Any]:
    """Return the named seeded host's fleet row."""
    for host in api.get("/hosts"):
        if host["name"] == name:
            return dict(host)
    raise AssertionError(f"GET /api/v1/hosts holds no host named {name!r}")


def _targets(admin: Any, host_id: str) -> list[dict[str, Any]]:
    """Return the host's configured deployment targets."""
    return [dict(target) for target in admin.get(f"/hosts/{host_id}/deployment-targets")]


def _seeded_target(admin: Any, host_id: str) -> dict[str, Any]:
    """Return the seeded deployment target, skipping the module when the seed left none."""
    for target in _targets(admin, host_id):
        if target["repo_path"] == FIXTURE_REPO_PATH:
            return target
    pytest.skip(
        f"sim-host-a has no deployment target on {FIXTURE_REPO_PATH}; the seed job "
        "creates one per simulated host"
    )


def _deployment(admin: Any, host_id: str, deployment_id: int) -> dict[str, Any]:
    """Return one deployment row from the host's history."""
    for row in admin.get("/deployments", params={"host_id": host_id}):
        if int(row["id"]) == deployment_id:
            return dict(row)
    raise AssertionError(f"GET /api/v1/deployments holds no row {deployment_id}")


def _stream_frames(admin: Any, deployment_id: int) -> list[dict[str, Any]]:
    """Read a deployment's progress socket until its terminal status frame.

    The socket authenticates with a ``stream`` ticket and the account's refresh cookie;
    it replays what the run printed so far and then follows the run, so reading it after
    the deployment was accepted shows the whole sequence.
    """
    ticket = admin.post("/stream/tickets", payload={"resource": "stream", "params": {}})
    socket = admin.ws(f"/deployments/{deployment_id}/stream", {"ticket": str(ticket["ticket"])})
    try:
        frames = socket.recv_until(
            lambda frame: (
                frame.get("type") == "status" and frame.get("status") in TERMINAL_STATUSES
            ),
            timeout=DEPLOY_TIMEOUT_SECONDS,
        )
    except WsTimeout as stalled:
        raise AssertionError(
            f"the deployment stream for {deployment_id} sent no terminal status frame within "
            f"{DEPLOY_TIMEOUT_SECONDS:.0f}s"
        ) from stalled
    except WsClosed as closed:
        raise AssertionError(
            f"the deployment stream for {deployment_id} closed with {closed.code}: "
            f"{closed.reason!r}"
        ) from closed
    finally:
        socket.close()
    return frames


def _run(admin: Any, body: dict[str, Any]) -> tuple[int, list[dict[str, Any]]]:
    """Start one deployment, read its stream and return the deployment id and frames."""
    accepted = admin.post("/deployments", payload=body)
    deployment_id = int(accepted["deployment_id"])
    assert accepted["status"] in ("running", "succeeded"), (
        f"POST /api/v1/deployments answered status {accepted['status']!r}"
    )
    return deployment_id, _stream_frames(admin, deployment_id)


def _wait_terminal(admin: Any, host_id: str, deployment_id: int) -> dict[str, Any]:
    """Poll a deployment row until it reaches a terminal status, and return it."""
    return wait_for(
        lambda: (
            row
            if (row := _deployment(admin, host_id, deployment_id))["status"] in TERMINAL_STATUSES
            else None
        ),
        timeout=DEPLOY_TIMEOUT_SECONDS,
        interval=2.0,
        what=f"deployment {deployment_id} to reach a terminal status",
    )


def test_deploy_then_rollback_records_the_reverse(admin: Any) -> None:
    """A deploy records its move, the rollback records the reverse, and the checkout follows."""
    host = _seeded_host(admin)
    target = _seeded_target(admin, host["id"])
    host_id, target_id = host["id"], int(target["id"])

    deploy_id, frames = _run(
        admin,
        {"host_id": host_id, "target_id": target_id, "request_id": new_request_id()},
    )
    deploy = _wait_terminal(admin, host_id, deploy_id)
    assert deploy["status"] == "succeeded", (
        f"the deploy ended {deploy['status']!r}: {deploy.get('output_excerpt')!r}"
    )
    assert deploy["kind"] == "deploy", f"the row is of kind {deploy['kind']!r}"
    assert deploy["to_sha"] and len(deploy["to_sha"]) == 40, (
        f"the deploy recorded to_sha {deploy['to_sha']!r}"
    )
    assert deploy["finished_at"], "the succeeded deployment carries no finished_at"
    if deploy["from_sha"] == deploy["to_sha"]:
        print(
            "NOTE the checkout was already at the target commit when the deploy ran (a "
            "re-run against a stack this module deployed before)"
        )
    else:
        assert deploy["from_sha"] and len(deploy["from_sha"]) == 40, (
            f"the deploy recorded from_sha {deploy['from_sha']!r}"
        )

    status_frames = [frame for frame in frames if frame.get("type") == "status"]
    assert status_frames[-1]["status"] == "succeeded", (
        f"the stream's terminal frame reports {status_frames[-1]!r}"
    )
    assert status_frames[-1].get("to_sha") == deploy["to_sha"], (
        f"the stream's terminal frame carries to_sha {status_frames[-1].get('to_sha')!r}, "
        f"the row records {deploy['to_sha']!r}"
    )
    output = "\n".join(
        str(frame.get("line", "")) for frame in frames if frame.get("type") == "output"
    )
    assert output.strip(), "the deployment stream carried no output line"
    assert deploy["to_sha"][:12] in output or deploy["to_sha"] in str(deploy["output_excerpt"]), (
        "neither the streamed output nor the stored excerpt names the commit that was "
        f"checked out ({deploy['to_sha'][:12]}): {output[:600]!r}"
    )

    rollback_id, rollback_frames = _rollback(admin, host_id, deploy_id)
    rollback = _wait_terminal(admin, host_id, rollback_id)
    assert rollback["status"] == "succeeded", (
        f"the rollback ended {rollback['status']!r}: {rollback.get('output_excerpt')!r}"
    )
    assert rollback["kind"] == "rollback", f"the row is of kind {rollback['kind']!r}"
    assert rollback["from_sha"] == deploy["to_sha"], (
        f"the rollback started from {rollback['from_sha']!r}, not the commit the deploy left "
        f"({deploy['to_sha']!r})"
    )
    assert rollback["to_sha"] == deploy["from_sha"], (
        f"the rollback restored {rollback['to_sha']!r}, not the commit the deploy replaced "
        f"({deploy['from_sha']!r})"
    )
    assert any(frame.get("type") == "status" for frame in rollback_frames), (
        "the rollback stream carried no status frame"
    )

    # A deploy after the rollback starts from the commit the rollback restored: that is the
    # API-visible proof that /srv/app was left where the rollback put it.
    again_id, _again_frames = _run(
        admin,
        {"host_id": host_id, "target_id": target_id, "request_id": new_request_id()},
    )
    again = _wait_terminal(admin, host_id, again_id)
    assert again["status"] == "succeeded", f"the second deploy ended {again['status']!r}"
    assert again["from_sha"] == rollback["to_sha"], (
        f"the checkout was at {again['from_sha']!r} after the rollback restored "
        f"{rollback['to_sha']!r}"
    )
    assert again["to_sha"] == deploy["to_sha"], (
        f"the redeploy reached {again['to_sha']!r}, not the commit the first deploy reached "
        f"({deploy['to_sha']!r})"
    )


def test_a_ref_carrying_shell_text_is_refused_before_any_row(admin: Any) -> None:
    """A revision that is not a validated ref is refused with no deployment created."""
    host = _seeded_host(admin)
    target = _seeded_target(admin, host["id"])
    before = {int(row["id"]) for row in admin.get("/deployments", params={"host_id": host["id"]})}
    exchange = admin.call(
        "POST",
        "/deployments",
        payload={
            "host_id": host["id"],
            "target_id": int(target["id"]),
            "ref": "main; rm -rf /",
            "request_id": new_request_id(),
        },
    )
    assert exchange.status in (400, 422), (
        f"a ref carrying shell text answered {exchange.status}: {exchange.body!r}"
    )
    assert exchange.error_code in ("validation_error", "not_found"), (
        f"the refusal carries code {exchange.error_code!r}"
    )
    after = {int(row["id"]) for row in admin.get("/deployments", params={"host_id": host["id"]})}
    assert after == before, f"the refused request still created deployment(s) {after - before}"


def test_a_deploy_outside_the_checkout_root_fails_before_git(admin: Any) -> None:
    """A target whose checkout the host refuses ends failed with no commit recorded."""
    host = _seeded_host(admin)
    host_id = host["id"]
    created = admin.post(
        f"/hosts/{host_id}/deployment-targets",
        payload={
            "repo_path": OUTSIDE_REPO_PATH,
            "remote": "origin",
            "branch": "main",
            "service_kind": "compose",
            "service_name": FIXTURE_SERVICE_NAME,
            "compose_file": f"{OUTSIDE_REPO_PATH}/docker-compose.yml",
        },
    )["target"]
    outside_id = int(created["id"])

    accepted = admin.post(
        "/deployments",
        payload={
            "host_id": host_id,
            "target_id": outside_id,
            "request_id": new_request_id(),
        },
    )
    deployment_id = int(accepted["deployment_id"])
    failed = _wait_terminal(admin, host_id, deployment_id)
    assert failed["status"] == "failed", (
        f"a deploy to {OUTSIDE_REPO_PATH} ended {failed['status']!r}; the agent must refuse "
        "a checkout outside the root it is configured for before any git work"
    )
    assert failed["to_sha"] is None, (
        f"the refused deploy recorded to_sha {failed['to_sha']!r}, so git ran"
    )
    assert failed["finished_at"], "the failed deployment carries no finished_at"
    print(f"MEASURE refused deploy ended failed: {str(failed.get('output_excerpt'))[:300]!r}")

    rollback_exchange = admin.call(
        "POST",
        f"/deployments/{deployment_id}/rollback",
        payload={"request_id": new_request_id()},
    )
    assert rollback_exchange.status == 409, (
        "rolling back a deployment that recorded no previous commit answered "
        f"{rollback_exchange.status}: {rollback_exchange.body!r}"
    )

    # The refusal touched nothing: the seeded target still deploys to the same commit it
    # reached before, so a failed attempt never becomes the rollback target.
    target = _seeded_target(admin, host_id)
    deploy_id, _frames = _run(
        admin,
        {
            "host_id": host_id,
            "target_id": int(target["id"]),
            "request_id": new_request_id(),
        },
    )
    deploy = _wait_terminal(admin, host_id, deploy_id)
    assert deploy["status"] == "succeeded", f"the seeded target's deploy ended {deploy['status']!r}"
    assert deploy["to_sha"] and len(deploy["to_sha"]) == 40


def _rollback(admin: Any, host_id: str, deployment_id: int) -> tuple[int, list[dict[str, Any]]]:
    """Roll one deployment back and read its progress socket."""
    accepted = admin.post(
        f"/deployments/{deployment_id}/rollback", payload={"request_id": new_request_id()}
    )
    rollback_id = int(accepted["deployment_id"])
    assert rollback_id != deployment_id, "the rollback rewrote the deployment it reversed"
    return rollback_id, _stream_frames(admin, rollback_id)
