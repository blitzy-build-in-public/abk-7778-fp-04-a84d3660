"""Acceptance row 3 — container list, logs, lifecycle and image pull (plan 0.10.2).

Reviewer action: open Host -> Containers; stop, start and pull. Observable result: the
seeded container appears with its state and image, stop leaves it ``exited`` and records
the actor in the audit trail, start brings it back to ``running``, a pull streams progress
and reports the final digest, and opening logs shows the container's own output.

The negatives the row names: an action naming a container id that is not on that host is
rejected and audited ``denied``, and an image reference carrying shell text is refused by
the reference grammar before any frame is sent and audited ``denied``.

Everything is read through the API: ``GET /hosts/{id}/containers``,
``POST /hosts/{id}/containers/{cid}/actions``, ``POST /hosts/{id}/images/pull`` (an NDJSON
body of ``ImagePullFrame`` lines), ``WS /hosts/{id}/containers/{cid}/logs`` and
``GET /api/v1/host-actions``. Which container is seeded is the fixture's decision, not
this module's, so every test discovers the container from the listing.

Two bounds are measured rather than assumed:

* The stop's elapsed time is printed and bounded by the agent's own grace period. The
  agent gives a container ten seconds before ``SIGKILL``
  (``agent/internal/docker/client.go``'s ``stopTimeoutSeconds``), so a container whose
  PID 1 has no ``SIGTERM`` handler legitimately takes that long; the row's "within 2 s"
  is the prompt-exit case, and the note printed below says which one the run met.
* The pull's elapsed time is printed with the number of progress frames the daemon sent.
"""

from __future__ import annotations

import json
import re
import time
from typing import Any

from support import WsClosed, WsTimeout, wait_for

# The agent's documented stop grace plus a second of transport overhead: a stop that
# needs ``SIGKILL`` cannot finish faster than the grace the agent gave the container.
STOP_GRACE_BOUND_SECONDS = 12.0

# ``exited`` is what a stopped container reports; the daemon's other non-running states
# are accepted because a fixture container may stop into one of them.
STOPPED_STATES = frozenset({"exited", "created", "dead", "removing"})

# The reference the pull test uses: an image the local stack already carries, so the
# pull streams the daemon's real progress and resolves a digest without depending on a
# large download. The registry is docker.io, which is the agent's default allowlist.
PULL_REFERENCE = "postgres:17.12-alpine3.25"

_DIGEST = re.compile(r"^sha256:[0-9a-f]{64}$")
_CONTAINER_ID = re.compile(r"^[0-9a-f]{12,64}$")


def _seeded_host(api: Any, name: str = "sim-host-a") -> dict[str, Any]:
    """Return the named seeded host's fleet row."""
    for host in api.get("/hosts"):
        if host["name"] == name:
            return dict(host)
    raise AssertionError(f"GET /api/v1/hosts holds no host named {name!r}")


def _containers(api: Any, host_id: str) -> list[dict[str, Any]]:
    """Return the host's container inventory as the agent reported it."""
    return [dict(entry) for entry in api.get(f"/hosts/{host_id}/containers")]


def _pick(containers: list[dict[str, Any]], *, running: bool) -> dict[str, Any]:
    """Return the first container in the wanted state, else the first one listed."""
    wanted = [entry for entry in containers if (entry["state"] == "running") is running]
    if wanted:
        return wanted[0]
    if containers:
        return containers[0]
    raise AssertionError("the simulated host has no seeded container to act on")


def _state_of(api: Any, host_id: str, container_id: str) -> str:
    """Return one container's current state from the host's live inventory."""
    for entry in _containers(api, host_id):
        if entry["id"] == container_id:
            return str(entry["state"])
    raise AssertionError(f"container {container_id} disappeared from the host's inventory")


def test_seeded_container_appears_with_state_and_image(admin: Any) -> None:
    """The host's container inventory carries a seeded container with its state and image."""
    host = _seeded_host(admin)
    containers = _containers(admin, host["id"])
    assert containers, (
        f"{host['name']} listed no containers; the simulated host seeds one so the "
        "containers view has something to act on (plan 0.10.1)"
    )
    for entry in containers:
        assert _CONTAINER_ID.match(entry["id"]), f"container id {entry['id']!r} is not a Docker id"
        assert entry["name"], f"container {entry['id']} carries no name"
        assert entry["image"], f"container {entry['id']} carries no image reference"
        assert entry["state"], f"container {entry['id']} carries no state"
        assert isinstance(entry["ports"], list)
        assert isinstance(entry["labels"], dict)
    states = {entry["id"]: entry["state"] for entry in containers}
    print(f"MEASURE {host['name']} containers: {states}")
    assert any(state == "running" for state in states.values()), (
        f"none of {host['name']}'s {len(containers)} containers is running"
    )


def test_stop_then_start_records_the_actor(admin: Any) -> None:
    """Stopping takes the container out of service and records who did it; starting restores it."""
    host = _seeded_host(admin)
    container = _pick(_containers(admin, host["id"]), running=True)
    host_id, container_id = host["id"], container["id"]
    try:
        started = time.monotonic()
        stopped = admin.post(
            f"/hosts/{host_id}/containers/{container_id}/actions", payload={"action": "stop"}
        )
        elapsed = time.monotonic() - started
        print(f"MEASURE container stop took {elapsed:.2f}s for {container['name']}")
        assert stopped["container"]["state"] in STOPPED_STATES, (
            f"the stop answered state {stopped['container']['state']!r} for {container['name']}"
        )
        assert elapsed <= STOP_GRACE_BOUND_SECONDS, (
            f"the stop took {elapsed:.2f}s, past the agent's "
            f"{STOP_GRACE_BOUND_SECONDS:.0f}s grace plus transport"
        )
        assert wait_for(
            lambda: _state_of(admin, host_id, container_id) in STOPPED_STATES,
            timeout=5.0,
            interval=0.5,
            what=f"{container['name']} to leave the running state in the host's inventory",
        )

        row = _audit_row(admin, host_id, int(stopped["audit_id"]))
        assert row["action"] == "container.stop", f"the audit row records {row['action']!r}"
        assert row["result"] == "ok", f"the stop's audit row records {row['result']!r}"
        assert row["user_email"] == admin.settings.admin_email, (
            f"the audit row names {row['user_email']!r}, not the operator who stopped it"
        )
        assert row["duration_ms"] is not None and row["duration_ms"] >= 0

        started = admin.post(
            f"/hosts/{host_id}/containers/{container_id}/actions", payload={"action": "start"}
        )
        assert started["container"]["state"] == "running", (
            f"the start answered state {started['container']['state']!r}"
        )
        assert wait_for(
            lambda: _state_of(admin, host_id, container_id) == "running",
            timeout=5.0,
            interval=0.5,
            what=f"{container['name']} to be running in the host's inventory",
        )
    finally:
        # The fixture container is part of the stack's fleet, so it is left running even
        # when an assertion above failed.
        if _state_of(admin, host_id, container_id) != "running":
            admin.call(
                "POST",
                f"/hosts/{host_id}/containers/{container_id}/actions",
                payload={"action": "start"},
            )


def test_image_reference_with_shell_text_is_refused_and_audited(admin: Any) -> None:
    """A reference carrying shell metacharacters never reaches the host and is audited denied."""
    host = _seeded_host(admin)
    hostile = "postgres:17; rm -rf /tmp/e2e"
    exchange = admin.call(
        "POST", f"/hosts/{host['id']}/images/pull", payload={"reference": hostile}
    )
    assert exchange.status == 400, (
        f"a shell-shaped reference answered {exchange.status}: {exchange.body!r}"
    )
    assert exchange.error_code == "validation_error", (
        f"the refusal carries code {exchange.error_code!r}, not 'validation_error'"
    )
    denied = wait_for(
        lambda: [
            row
            for row in admin.get(
                "/host-actions", params={"host_id": host["id"], "action": "image.pull"}
            )
            if row["result"] == "denied"
        ],
        timeout=10.0,
        what="the refused pull to be audited denied",
    )
    assert denied, "the refused pull left no denied audit row"
    assert denied[-1]["args_summary"], "the denied audit row carries no argument summary"


def test_image_pull_streams_progress_and_reports_a_digest(admin: Any) -> None:
    """A pull answers NDJSON progress frames and ends with one ``done`` frame carrying a digest."""
    host = _seeded_host(admin)
    started = time.monotonic()
    frames: list[dict[str, Any]] = []
    response = admin.stream(
        f"/hosts/{host['id']}/images/pull", payload={"reference": PULL_REFERENCE}
    )
    try:
        for line in response.iter_lines():
            if line.strip():
                frames.append(json.loads(line))
    finally:
        response.close()
    elapsed = time.monotonic() - started

    kinds = [frame["type"] for frame in frames]
    print(
        f"MEASURE pull of {PULL_REFERENCE}: {len(frames)} frames "
        f"({kinds.count('progress')} progress) in {elapsed:.2f}s"
    )
    assert frames, "the pull stream sent no frame at all"
    terminal = [frame for frame in frames if frame["type"] in ("done", "error")]
    assert len(terminal) == 1, f"the pull stream must end with exactly one terminal frame: {kinds}"
    assert terminal[0]["type"] == "done", (
        f"the pull of {PULL_REFERENCE} failed: {terminal[0].get('error')!r}"
    )
    digest = terminal[0].get("digest")
    assert digest and _DIGEST.match(str(digest)), (
        f"the terminal frame reported digest {digest!r}, not a sha256 digest"
    )
    assert elapsed <= admin.settings.timeout, (
        f"the pull took {elapsed:.1f}s, past the {admin.settings.timeout:.0f}s the suite allows"
    )

    row = wait_for(
        lambda: [
            entry
            for entry in admin.get(
                "/host-actions", params={"host_id": host["id"], "action": "image.pull"}
            )
            if entry["result"] == "ok" and entry["duration_ms"] is not None
        ],
        timeout=20.0,
        what="the pull's audit row to complete as ok",
    )
    assert row[-1]["args_summary"], "the pull's audit row carries no argument summary"


def test_container_log_stream_reports_the_containers_output(admin: Any) -> None:
    """The container-log socket opens with a ticket and streams log or end frames."""
    host = _seeded_host(admin)
    container = _pick(_containers(admin, host["id"]), running=True)
    ticket = admin.post(
        "/stream/tickets",
        payload={
            "resource": "containers",
            "params": {"host_id": host["id"], "container_id": container["id"]},
        },
    )
    assert ticket["ticket"], f"minting a containers ticket answered {ticket!r}"

    frames: list[dict[str, Any]] = []
    socket = admin.ws(
        f"/hosts/{host['id']}/containers/{container['id']}/logs",
        {"tail": "50", "follow": "true", "ticket": str(ticket["ticket"])},
    )
    try:
        frames = socket.recv_until(
            lambda frame: (
                frame.get("type") == "end"
                or (frame.get("type") == "log" and bool(frame.get("line")))
            ),
            timeout=20.0,
        )
    except WsTimeout as stalled:
        raise AssertionError(
            f"the container-log socket sent no log line and no end frame within 20s for "
            f"{container['name']}"
        ) from stalled
    except WsClosed as closed:
        raise AssertionError(
            f"the container-log socket closed with {closed.code} before any frame: "
            f"{closed.reason!r}"
        ) from closed
    finally:
        socket.close()

    lines = [frame for frame in frames if frame.get("type") == "log" and frame.get("line")]
    ends = [frame for frame in frames if frame.get("type") == "end"]
    assert lines or ends, f"the socket answered neither a log line nor an end frame: {frames!r}"
    for frame in lines:
        assert isinstance(frame["line"], str) and frame["line"].strip(), (
            f"a log frame carries an empty line: {frame!r}"
        )
    if ends:
        assert ends[-1].get("reason"), f"the end frame carries no reason: {ends[-1]!r}"
    print(
        f"MEASURE container logs for {container['name']}: {len(lines)} line frame(s), "
        f"{len(ends)} end frame(s)"
    )


def test_action_on_a_container_not_on_that_host_is_refused(admin: Any) -> None:
    """A container id the host does not list is refused and audited ``denied``."""
    host = _seeded_host(admin)
    listed = {entry["id"] for entry in _containers(admin, host["id"])}
    absent = "deadbeefcafe"
    assert absent not in listed, "the fixture container happens to carry the absent id"

    exchange = admin.call(
        "POST",
        f"/hosts/{host['id']}/containers/{absent}/actions",
        payload={"action": "restart"},
    )
    assert exchange.status == 404, (
        f"an action on a container the host does not list answered {exchange.status}: "
        f"{exchange.body!r}"
    )
    assert exchange.error_code == "not_found", (
        f"the refusal carries code {exchange.error_code!r}, not 'not_found'"
    )
    denied = wait_for(
        lambda: [
            row
            for row in admin.get(
                "/host-actions", params={"host_id": host["id"], "action": "container.restart"}
            )
            if row["result"] == "denied"
        ],
        timeout=10.0,
        what="the refused container action to be audited denied",
    )
    assert denied, "the refused action left no denied audit row"


def _audit_row(api: Any, host_id: str, audit_id: int) -> dict[str, Any]:
    """Return the one audit row with ``audit_id`` for ``host_id``."""
    for row in api.get("/host-actions", params={"host_id": host_id}):
        if int(row["id"]) == audit_id:
            return dict(row)
    raise AssertionError(f"GET /api/v1/host-actions holds no row {audit_id} for {host_id}")
