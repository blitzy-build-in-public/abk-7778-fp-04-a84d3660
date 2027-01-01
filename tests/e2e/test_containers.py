"""Acceptance row 3 — container list, logs, lifecycle and image pull (plan 0.10.2).

Reviewer action: open Host -> Containers; stop, start and pull. Observable result: the
seeded container appears with its state and image, stop leaves it ``exited`` and records
the actor in the audit trail, start brings it back to ``running``, a restart leaves it
running and is audited as well, a pull streams progress and reports the final digest, and
opening logs shows the container's own output.

The negatives the row names: an action naming a container id that is not on that host is
rejected and audited ``denied`` — including the id of a container that sits on the same
shared daemon under another host's ``fleetview.host`` label, which is the isolation the
agent's label filter provides — and an image reference carrying shell text is refused by
the reference grammar before any frame is sent and audited ``denied``.

Everything is read through the API: ``GET /hosts/{id}/containers?all=true``,
``POST /hosts/{id}/containers/{cid}/actions``, ``POST /hosts/{id}/images/pull`` (an NDJSON
body of ``ImagePullFrame`` lines), ``WS /hosts/{id}/containers/{cid}/logs`` and
``GET /api/v1/host-actions``. The container is the one each simulated host seeds for
itself on the outer Docker daemon (``deploy/simhost/entrypoint.sh``): named
``fleetview-workload-<host>-<12 of the host id>``, labelled ``fleetview.host=<host>`` and
printing ``fleetview demo workload <host>`` once a second, so the log stream has the
container's own output to show. Every assertion is about the container the test picked,
so the sibling stacks that share the daemon and seed containers with the same labels do
not change what a test observes.

Two bounds are measured rather than assumed:

* The stop's elapsed time is printed and bounded by the agent's own grace period. The
  agent gives a container ten seconds before ``SIGKILL``
  (``agent/internal/docker/client.go``'s ``stopTimeoutSeconds``), so a container whose
  PID 1 has no ``SIGTERM`` handler legitimately takes that long; the seeded container
  exits on ``SIGTERM``, so the run prints whether it met the row's "within 2 s" claim or
  spent part of the grace.
* The pull's elapsed time is printed beside the number of progress frames the daemon
  sent, and the log stream prints the time to the first line the container wrote.
"""

from __future__ import annotations

import json
import re
import time
from typing import Any

from support import ApiResponse, WsClosed, WsTimeout, wait_for

# The name every simulated host gives the workload container it seeds for itself
# (``deploy/simhost/entrypoint.sh``), and the line that container prints once a second.
WORKLOAD_PREFIX = "fleetview-workload-"
WORKLOAD_GREETING = "fleetview demo workload"

# The seeded host this module acts on, and the second seeded host whose listing the
# cross-host refusal is checked against.
HOST_NAME = "sim-host-a"
OTHER_HOST_NAME = "sim-host-b"

# The agent's documented stop grace plus two seconds of transport overhead: a stop that
# needs ``SIGKILL`` cannot finish faster than the grace the agent gave the container.
STOP_GRACE_BOUND_SECONDS = 12.0

# The row's own claim for a container that exits on ``SIGTERM``. It is printed beside the
# measured elapsed time rather than asserted, because the assertion is the grace bound: a
# container that ignores ``SIGTERM`` is entitled to use the whole grace.
PROMPT_EXIT_BOUND_SECONDS = 2.0

# ``exited`` is what a stopped container reports; the daemon's other non-running states
# are accepted because a fixture container may stop into one of them.
STOPPED_STATES = frozenset({"exited", "created", "dead", "removing"})

# How long a container is given to reach the state an action put it in, and how long a
# restarted container's own status may say it has been up for the start to count as
# recent.
STATE_CHANGE_TIMEOUT_SECONDS = 20.0
RECENT_START_BOUND_SECONDS = 120.0

# The reference the pull test uses: an image the local stack already carries, so the pull
# streams the daemon's real progress and resolves a digest without a large download. The
# registry is docker.io, which is the agent's default allowlist.
PULL_REFERENCE = "postgres:17.12-alpine3.25"

# References outside the grammar plan 0.4.3 fixes: two carry shell text and one carries a
# malformed digest. The pull service refuses each at the API edge and audits it
# ``denied``, so no frame for any of them reaches the host.
HOSTILE_REFERENCES: tuple[str, ...] = (
    "postgres:17; rm -rf /tmp/e2e",
    "$(reboot)",
    "nginx:latest@sha256:zz",
)

# Fragments that appear in a hostile reference and cannot appear in a legal one. They are
# how a successful pull row is told apart from one another stack on the shared daemon
# caused, which is the only cross-stack noise this module has to tolerate.
HOSTILE_FRAGMENTS: tuple[str, ...] = ("rm -rf", "reboot", "sha256:zz")

# A 12-hex container id in Docker's own alphabet that no container carries: legal enough
# to pass the allowlist, absent from every host's listing.
ABSENT_CONTAINER_ID = "deadbeefcafe"

# The wait for an audit row the request wrote before answering; the pull's row is
# completed by a background task after the body is sent, so its window is wider.
AUDIT_VISIBLE_TIMEOUT_SECONDS = 10.0
PULL_AUDIT_TIMEOUT_SECONDS = 20.0

# The time allowed for the container's next line to arrive on the log socket. The seeded
# container prints once a second, so a socket that relays what the daemon sends answers in
# about a second.
LOG_FIRST_LINE_TIMEOUT_SECONDS = 20.0

# The close code the container-log socket ends with when the stream ends or the browser
# closes it (plan 0.7.3).
CLOSE_NORMAL = 1000

_DIGEST = re.compile(r"^sha256:[0-9a-f]{64}$")
_CONTAINER_ID = re.compile(r"^[0-9a-f]{12,64}$")
_IMAGE_REFERENCE = re.compile(r"^[a-z0-9][a-z0-9._/-]*(:[A-Za-z0-9._-]+)?(@sha256:[a-f0-9]{64})?$")
_SHA256_HEX = re.compile(r"^[0-9a-f]{64}$")
# Docker's human-readable uptime: "Up Less than a second", "Up 5 seconds", "Up About a
# minute", "Up 2 minutes", "Up About an hour", "Up 3 hours", "Up 2 days".
_UP_AGE = re.compile(r"(?:about )?(\d+|an?) (second|minute|hour|day)s?")
_UP_UNIT_SECONDS = {
    "second": 1.0,
    "minute": 60.0,
    "hour": 3600.0,
    "day": 86400.0,
}


# ---------------------------------------------------------------------------- helpers


def _seeded_host(api: Any, name: str = HOST_NAME) -> dict[str, Any]:
    """Return the named seeded host's fleet row."""
    for host in api.get("/hosts"):
        if host["name"] == name:
            return dict(host)
    raise AssertionError(f"GET /api/v1/hosts holds no host named {name!r}")


def _containers(api: Any, host_id: str) -> list[dict[str, Any]]:
    """Return one host's container inventory, running and stopped, as ``?all=true`` lists it."""
    return [
        dict(entry) for entry in api.get(f"/hosts/{host_id}/containers", params={"all": "true"})
    ]


def _relisted(api: Any, host_id: str, container_id: str) -> dict[str, Any]:
    """Return one container's entry in the host's live inventory."""
    for entry in _containers(api, host_id):
        if entry["id"] == container_id:
            return entry
    raise AssertionError(f"container {container_id} is not in {host_id}'s listing")


def _workload(host: dict[str, Any], containers: list[dict[str, Any]]) -> dict[str, Any]:
    """Return the workload container the simulated host seeded for itself."""
    for entry in containers:
        if str(entry["name"]).startswith(WORKLOAD_PREFIX):
            return entry
    raise AssertionError(
        f"{host['name']} lists no container named {WORKLOAD_PREFIX}*; the simulated host "
        f"seeds one when it starts (deploy/simhost/entrypoint.sh). What it lists: "
        f"{sorted(str(entry['name']) for entry in containers)}"
    )


def _ensure_running(api: Any, host: dict[str, Any], container: dict[str, Any]) -> None:
    """Start ``container`` through the API when it is not running, and wait for it."""
    if _relisted(api, host["id"], container["id"])["state"] == "running":
        return
    api.post(
        f"/hosts/{host['id']}/containers/{container['id']}/actions",
        payload={"action": "start"},
    )
    _wait_for_state(
        api,
        host["id"],
        container["id"],
        {"running"},
        what=f"{container['name']} to be running",
    )


def _running_workload(api: Any) -> tuple[dict[str, Any], dict[str, Any]]:
    """Return the seeded host and its workload container, running."""
    host = _seeded_host(api)
    container = _workload(host, _containers(api, host["id"]))
    _ensure_running(api, host, container)
    return host, _relisted(api, host["id"], container["id"])


def _wait_for_state(
    api: Any,
    host_id: str,
    container_id: str,
    wanted: frozenset[str] | set[str],
    *,
    what: str,
) -> dict[str, Any]:
    """Poll the host's listing until ``container_id`` reports a state in ``wanted``."""

    def probe() -> dict[str, Any] | None:
        for entry in _containers(api, host_id):
            if entry["id"] == container_id and entry["state"] in wanted:
                return entry
        return None

    return wait_for(
        probe,
        timeout=STATE_CHANGE_TIMEOUT_SECONDS,
        interval=1.0,
        what=what,
    )


def _audit_rows(api: Any, host_id: str, action: str) -> list[dict[str, Any]]:
    """Return the audit rows ``action`` recorded for ``host_id``, newest first."""
    return [
        dict(row) for row in api.get("/host-actions", params={"host_id": host_id, "action": action})
    ]


def _audit_ids(api: Any, host_id: str, action: str) -> set[int]:
    """Return the ids of the audit rows ``action`` already has for ``host_id``."""
    return {int(row["id"]) for row in _audit_rows(api, host_id, action)}


def _new_audit_rows(api: Any, host_id: str, action: str, before: set[int]) -> list[dict[str, Any]]:
    """Return the audit rows ``action`` added for ``host_id`` since ``before``."""
    return [row for row in _audit_rows(api, host_id, action) if int(row["id"]) not in before]


def _recorded_action(api: Any, host_id: str, action: str, before: set[int]) -> dict[str, Any]:
    """Return the one audit row ``action`` added for ``host_id`` since ``before``."""
    rows = wait_for(
        lambda: _new_audit_rows(api, host_id, action, before),
        timeout=AUDIT_VISIBLE_TIMEOUT_SECONDS,
        what=f"the {action} audit row to appear for host {host_id}",
    )
    assert len(rows) == 1, (
        f"{action} added {len(rows)} audit rows for host {host_id}, not the one the action "
        f"performed: {sorted(int(row['id']) for row in rows)}"
    )
    row = rows[0]
    assert row["result"] == "ok", f"the {action} audit row records result {row['result']!r}"
    assert row["duration_ms"] is not None and row["duration_ms"] > 0, (
        f"the {action} audit row carries duration_ms {row['duration_ms']!r}"
    )
    assert row["args_summary"], f"the {action} audit row carries no argument summary"
    return row


def _assert_names_container(row: dict[str, Any], container: dict[str, Any]) -> None:
    """Assert the audit row's summary names the container the request was aimed at."""
    summary = str(row["args_summary"])
    assert str(container["id"])[:12] in summary or str(container["name"]) in summary, (
        f"the {row['action']} audit row's summary {summary!r} names neither "
        f"{str(container['id'])[:12]} nor {container['name']}"
    )


def _assert_error(exchange: ApiResponse, *, status: int, code: str) -> None:
    """Assert the uniform error envelope carries ``code`` at ``status``."""
    assert exchange.status == status, (
        f"the request answered {exchange.status}, not {status}: {exchange.body!r}"
    )
    assert exchange.error_code == code, (
        f"the refusal carries code {exchange.error_code!r}, not {code!r}: {exchange.body!r}"
    )
    error = exchange.body.get("error") if isinstance(exchange.body, dict) else None
    assert isinstance(error, dict) and error.get("message"), (
        f"the refusal carries no uniform error envelope: {exchange.body!r}"
    )


def _up_seconds(status: str) -> float | None:
    """Return how long ``status`` says a running container has been up, or ``None``."""
    text = status.strip()
    if not text.lower().startswith("up "):
        return None
    rest = text[3:].strip().lower()
    if rest.startswith("less than a second"):
        return 0.0
    match = _UP_AGE.match(rest)
    if match is None:
        return None
    token, unit = match.group(1), match.group(2)
    count = 1.0 if token in ("a", "an") else float(token)
    return count * _UP_UNIT_SECONDS[unit]


def _wrote_greeting(frame: Any) -> bool:
    """Whether ``frame`` is a log frame carrying the seeded container's own output."""
    return (
        isinstance(frame, dict)
        and frame.get("type") == "log"
        and WORKLOAD_GREETING in str(frame.get("line") or "")
    )


def _read_close_code(socket: Any, *, timeout: float = 10.0) -> int | None:
    """Read frames until the socket closes and return the close code it ended with."""
    try:
        while True:
            socket.recv(timeout=timeout)
    except WsClosed as ended:
        return ended.code
    except WsTimeout:
        return None


# ------------------------------------------------------------------------------ tests


def test_inventory_lists_the_seeded_container_with_state_and_digest(admin: Any) -> None:
    """The host's ``?all=true`` inventory carries the seeded container, its state and image."""
    host = _seeded_host(admin)
    containers = _containers(admin, host["id"])
    assert containers, (
        f"{host['name']} listed no containers; the simulated host seeds one when it starts "
        "(deploy/simhost/entrypoint.sh, plan 0.10.1)"
    )
    for entry in containers:
        assert _CONTAINER_ID.match(str(entry["id"])), (
            f"container id {entry['id']!r} is not a Docker id"
        )
        assert entry["name"], f"container {entry['id']} carries no name"
        assert entry["image"], f"container {entry['id']} carries no image reference"
        assert entry["state"], f"container {entry['id']} carries no state"
        assert entry["status"], f"container {entry['id']} carries no status string"
        assert isinstance(entry["ports"], list), (
            f"container {entry['name']} lists ports as {type(entry['ports']).__name__}"
        )
        assert isinstance(entry["labels"], dict), (
            f"container {entry['name']} lists labels as {type(entry['labels']).__name__}"
        )

    workload = _workload(host, containers)
    assert workload["labels"].get("fleetview.host") == host["name"], (
        f"{workload['name']} carries labels {workload['labels']!r}, not "
        f"fleetview.host={host['name']}; the per-host label filter is what gives this "
        "container to this host alone"
    )
    image = str(workload["image"])
    assert _IMAGE_REFERENCE.match(image), (
        f"{workload['name']} reports image {image!r}, which is neither a reference nor a "
        "reference with a digest"
    )
    assert "@sha256:" in image, (
        f"{workload['name']} reports image {image!r} with no digest; the agent collects the "
        "image digest and plan 0.10.2 row 3 expects it in the inventory"
    )
    assert _DIGEST.match(image.split("@", 1)[1]), (
        f"{workload['name']} reports image {image!r} with a malformed digest"
    )

    if workload["state"] != "running":
        _ensure_running(admin, host, workload)
        workload = _relisted(admin, host["id"], workload["id"])
    assert workload["state"] == "running", (
        f"{workload['name']} reports state {workload['state']!r}, not 'running'"
    )
    print(
        f"MEASURE {host['name']} container {workload['name']}: id={str(workload['id'])[:12]} "
        f"state={workload['state']} status={workload['status']!r} image={image} "
        f"ports={len(workload['ports'])}"
    )


def test_stop_moves_container_to_exited_and_is_audited(admin: Any) -> None:
    """Stopping leaves the container stopped, still listed, and audited to the actor."""
    host, container = _running_workload(admin)
    host_id, container_id = host["id"], container["id"]
    before = _audit_ids(admin, host_id, "container.stop")
    try:
        started = time.monotonic()
        stopped = admin.post(
            f"/hosts/{host_id}/containers/{container_id}/actions", payload={"action": "stop"}
        )
        elapsed = time.monotonic() - started
        assert stopped["container"]["state"] in STOPPED_STATES, (
            f"the stop answered state {stopped['container']['state']!r} for {container['name']}"
        )
        assert elapsed <= STOP_GRACE_BOUND_SECONDS, (
            f"the stop took {elapsed:.2f}s, past the agent's "
            f"{STOP_GRACE_BOUND_SECONDS:.0f}s grace plus transport"
        )
        note = (
            f"inside the row's {PROMPT_EXIT_BOUND_SECONDS:.0f}s claim"
            if elapsed <= PROMPT_EXIT_BOUND_SECONDS
            else f"spent {elapsed:.1f}s of the agent's 10s grace"
        )
        print(f"MEASURE container stop took {elapsed:.2f}s for {container['name']}: {note}")

        listed = _wait_for_state(
            admin,
            host_id,
            container_id,
            STOPPED_STATES,
            what=f"{container['name']} to report a stopped state in the host's inventory",
        )
        print(
            f"MEASURE {container['name']} listed as {listed['state']!r} "
            f"{time.monotonic() - started:.2f}s after the stop request"
        )
        assert container_id in {entry["id"] for entry in _containers(admin, host_id)}, (
            "?all=true no longer lists the stopped container; the inventory view is where "
            "an operator finds what stopped"
        )

        row = _recorded_action(admin, host_id, "container.stop", before)
        assert row["host_id"] == host_id, (
            f"the stop's audit row names host {row['host_id']!r}, not {host_id!r}"
        )
        assert row["user_email"] == admin.settings.admin_email, (
            f"the stop's audit row names {row['user_email']!r}, not the operator who stopped it"
        )
        _assert_names_container(row, container)
    finally:
        # The seeded container is part of the stack's fleet, so it is left running even
        # when an assertion above failed.
        if _relisted(admin, host_id, container_id)["state"] != "running":
            admin.call(
                "POST",
                f"/hosts/{host_id}/containers/{container_id}/actions",
                payload={"action": "start"},
            )
            _wait_for_state(
                admin,
                host_id,
                container_id,
                {"running"},
                what=f"{container['name']} to be running again after the test",
            )


def test_start_moves_container_to_running_and_is_audited(admin: Any) -> None:
    """Starting a stopped container brings it back to ``running`` and is audited."""
    host, container = _running_workload(admin)
    host_id, container_id = host["id"], container["id"]
    if _relisted(admin, host_id, container_id)["state"] == "running":
        admin.post(
            f"/hosts/{host_id}/containers/{container_id}/actions", payload={"action": "stop"}
        )
        _wait_for_state(
            admin,
            host_id,
            container_id,
            STOPPED_STATES,
            what=f"{container['name']} to stop before the start is measured",
        )

    before = _audit_ids(admin, host_id, "container.start")
    started = time.monotonic()
    answer = admin.post(
        f"/hosts/{host_id}/containers/{container_id}/actions", payload={"action": "start"}
    )
    assert answer["container"]["state"] == "running", (
        f"the start answered state {answer['container']['state']!r}"
    )
    _wait_for_state(
        admin,
        host_id,
        container_id,
        {"running"},
        what=f"{container['name']} to report running in the host's inventory",
    )
    print(f"MEASURE container start took {time.monotonic() - started:.2f}s for {container['name']}")

    row = _recorded_action(admin, host_id, "container.start", before)
    assert row["user_email"] == admin.settings.admin_email, (
        f"the start's audit row names {row['user_email']!r}, not the operator who started it"
    )
    _assert_names_container(row, container)


def test_restart_keeps_container_running_and_is_audited(admin: Any) -> None:
    """A restart leaves the container running with a fresh start, and is audited."""
    host, container = _running_workload(admin)
    host_id, container_id = host["id"], container["id"]
    before_status = str(container["status"])
    before = _audit_ids(admin, host_id, "container.restart")

    started = time.monotonic()
    answer = admin.post(
        f"/hosts/{host_id}/containers/{container_id}/actions", payload={"action": "restart"}
    )
    elapsed = time.monotonic() - started
    assert answer["container"]["state"] == "running", (
        f"the restart answered state {answer['container']['state']!r}"
    )
    listed = _wait_for_state(
        admin,
        host_id,
        container_id,
        {"running"},
        what=f"{container['name']} to report running after the restart",
    )
    age = _up_seconds(str(listed["status"]))
    assert age is not None, (
        f"the restarted container reports status {listed['status']!r}, which does not read "
        "as an uptime"
    )
    assert age <= RECENT_START_BOUND_SECONDS, (
        f"the restarted container reports status {listed['status']!r} ({age:.0f}s up), "
        f"not a start within {RECENT_START_BOUND_SECONDS:.0f}s"
    )
    print(
        f"MEASURE container restart for {container['name']} took {elapsed:.2f}s; status "
        f"{before_status!r} -> {listed['status']!r}"
    )

    row = _recorded_action(admin, host_id, "container.restart", before)
    assert row["user_email"] == admin.settings.admin_email, (
        f"the restart's audit row names {row['user_email']!r}, not the operator who restarted it"
    )
    _assert_names_container(row, container)


def test_image_pull_streams_progress_and_reports_the_digest(admin: Any) -> None:
    """A pull streams ``progress`` frames, ends in one ``done`` frame with a digest,
    and is audited.
    """
    host = _seeded_host(admin)
    before = _audit_ids(admin, host["id"], "image.pull")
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
    progress = [frame for frame in frames if frame["type"] == "progress"]
    terminal = [frame for frame in frames if frame["type"] in ("done", "error")]
    assert progress, f"the pull of {PULL_REFERENCE} sent no progress frame: {kinds}"
    assert len(terminal) == 1, f"the pull stream must end with exactly one terminal frame: {kinds}"
    assert terminal[0]["type"] == "done", (
        f"the pull of {PULL_REFERENCE} failed: {terminal[0].get('error')!r}"
    )
    digest = str(terminal[0].get("digest") or "")
    assert _DIGEST.match(digest), (
        f"the terminal frame reported digest {digest!r}, not a sha256 digest"
    )
    assert elapsed <= admin.settings.timeout, (
        f"the pull took {elapsed:.1f}s, past the {admin.settings.timeout:.0f}s the suite allows"
    )
    print(
        f"MEASURE pull of {PULL_REFERENCE}: {len(progress)} progress frames then done in "
        f"{elapsed:.2f}s, digest {digest}"
    )

    rows = wait_for(
        lambda: [
            row
            for row in _new_audit_rows(admin, host["id"], "image.pull", before)
            if row["result"] == "ok" and row["duration_ms"] is not None
        ],
        timeout=PULL_AUDIT_TIMEOUT_SECONDS,
        what="the pull's audit row to complete as ok",
    )
    row = rows[0]
    assert row["duration_ms"] is not None and row["duration_ms"] > 0, (
        f"the pull's audit row carries duration_ms {row['duration_ms']!r}"
    )
    digest_field = str(row["args_digest"])
    assert _SHA256_HEX.match(digest_field), (
        f"the pull's audit row carries args_digest {digest_field!r}, not a SHA-256 digest of "
        "the arguments"
    )
    assert PULL_REFERENCE not in digest_field, (
        "the pull's audit row carries the image reference in cleartext in args_digest"
    )
    assert row["user_email"] == admin.settings.admin_email, (
        f"the pull's audit row names {row['user_email']!r}, not the operator who pulled"
    )
    assert digest in str(row["args_summary"]) or PULL_REFERENCE in str(row["args_summary"]), (
        f"the pull's audit row summary {row['args_summary']!r} names neither the reference "
        f"nor the digest it resolved to"
    )
    print(
        f"MEASURE pull audit row {row['id']}: result={row['result']} "
        f"duration_ms={row['duration_ms']} args_digest={digest_field[:12]}..."
    )


def test_container_log_stream_shows_the_containers_own_output(admin: Any) -> None:
    """The container-log socket streams the seeded container's own output and closes cleanly."""
    host, container = _running_workload(admin)
    ticket = admin.post(
        "/stream/tickets",
        payload={
            "resource": "containers",
            "params": {"host_id": host["id"], "container_id": container["id"]},
        },
    )
    assert ticket["ticket"], f"minting a containers ticket answered {ticket!r}"

    socket = admin.ws(
        f"/hosts/{host['id']}/containers/{container['id']}/logs",
        {"tail": "50", "follow": "true", "ticket": str(ticket["ticket"])},
    )
    try:
        started = time.monotonic()
        try:
            frames = socket.recv_until(_wrote_greeting, timeout=LOG_FIRST_LINE_TIMEOUT_SECONDS)
        except WsTimeout as stalled:
            raise AssertionError(
                f"the container-log socket sent no line containing {WORKLOAD_GREETING!r} "
                f"within {LOG_FIRST_LINE_TIMEOUT_SECONDS:.0f}s for {container['name']}"
            ) from stalled
        except WsClosed as closed:
            raise AssertionError(
                f"the container-log socket closed with {closed.code} before "
                f"{container['name']} wrote a line: {closed.reason!r}"
            ) from closed
        latency = time.monotonic() - started
        lines = [
            str(frame["line"])
            for frame in frames
            if isinstance(frame, dict) and frame.get("type") == "log" and frame.get("line")
        ]
        assert any(WORKLOAD_GREETING in line for line in lines), (
            f"the log frames carried no line containing {WORKLOAD_GREETING!r}: {lines!r}"
        )
        assert all(line.strip() for line in lines), f"a log frame carried an empty line: {lines!r}"
        print(
            f"MEASURE container logs for {container['name']}: {len(lines)} line frame(s), "
            f"first matching {WORKLOAD_GREETING!r} after {latency:.2f}s: {lines[-1]!r}"
        )

        socket.send({"type": "close"})
        close_code = _read_close_code(socket)
    finally:
        socket.close()
    assert close_code == CLOSE_NORMAL, (
        f"closing the container-log socket ended with close code {close_code!r}, not {CLOSE_NORMAL}"
    )


def test_action_on_a_container_not_on_that_host_is_rejected(admin: Any) -> None:
    """An id the host does not list — absent or another host's — is refused and audited."""
    host = _seeded_host(admin)
    host_id = host["id"]
    listed = {entry["id"] for entry in _containers(admin, host_id)}
    assert ABSENT_CONTAINER_ID not in listed, "a container happens to carry the absent id"

    before = _audit_ids(admin, host_id, "container.restart")
    absent = admin.call(
        "POST",
        f"/hosts/{host_id}/containers/{ABSENT_CONTAINER_ID}/actions",
        payload={"action": "restart"},
    )
    _assert_error(absent, status=404, code="not_found")
    print(
        f"MEASURE absent container action on {host['name']}: status={absent.status} "
        f"code={absent.error_code}"
    )
    denied = wait_for(
        lambda: [
            row
            for row in _new_audit_rows(admin, host_id, "container.restart", before)
            if row["result"] == "denied" and ABSENT_CONTAINER_ID[:12] in str(row["args_summary"])
        ],
        timeout=AUDIT_VISIBLE_TIMEOUT_SECONDS,
        what="the refused container action to be audited denied",
    )
    assert denied, "the refused action left no denied audit row"
    succeeded = [
        row
        for row in _new_audit_rows(admin, host_id, "container.restart", before)
        if row["result"] == "ok" and ABSENT_CONTAINER_ID[:12] in str(row["args_summary"])
    ]
    assert not succeeded, (
        f"an action naming {ABSENT_CONTAINER_ID} completed ok: {[row['id'] for row in succeeded]}"
    )

    # The same refusal for a container that exists on the shared daemon under another
    # host's label: this is the per-host label filter the simulated fleet stands on.
    owner, owned = _running_workload(admin)
    other = _seeded_host(admin, OTHER_HOST_NAME)
    assert owned["id"] not in {entry["id"] for entry in _containers(admin, other["id"])}, (
        f"{other['name']} lists {owned['name']} ({str(owned['id'])[:12]}), which is labelled "
        f"for {owner['name']}"
    )
    before_other = _audit_ids(admin, other["id"], "container.stop")
    cross = admin.call(
        "POST",
        f"/hosts/{other['id']}/containers/{owned['id']}/actions",
        payload={"action": "stop"},
    )
    _assert_error(cross, status=404, code="not_found")
    print(
        f"MEASURE cross-host container action ({owner['name']}'s container through "
        f"{other['name']}): status={cross.status} code={cross.error_code}"
    )
    cross_denied = wait_for(
        lambda: [
            row
            for row in _new_audit_rows(admin, other["id"], "container.stop", before_other)
            if row["result"] == "denied" and str(owned["id"])[:12] in str(row["args_summary"])
        ],
        timeout=AUDIT_VISIBLE_TIMEOUT_SECONDS,
        what="the refused cross-host action to be audited denied",
    )
    assert cross_denied, "the refused cross-host action left no denied audit row"
    assert owned["id"] in {entry["id"] for entry in _containers(admin, owner["id"])}, (
        f"{owned['name']} left {owner['name']}'s listing after a refused action on {other['name']}"
    )


def test_pull_with_a_shell_metacharacter_is_rejected_and_audited_denied(admin: Any) -> None:
    """A reference outside the grammar is refused at the API edge and audited denied."""
    host = _seeded_host(admin)
    host_id = host["id"]
    inventory_before = {entry["id"] for entry in _containers(admin, host_id)}
    pulls_before = _audit_ids(admin, host_id, "image.pull")

    refusals: list[str] = []
    for reference in HOSTILE_REFERENCES:
        exchange = admin.call(
            "POST", f"/hosts/{host_id}/images/pull", payload={"reference": reference}
        )
        _assert_error(exchange, status=400, code="validation_error")
        refusals.append(f"{exchange.status} {exchange.error_code}")
    print(
        f"MEASURE {len(refusals)} hostile image references refused before any frame: "
        f"{', '.join(refusals)}"
    )

    denied = wait_for(
        lambda: [
            row
            for row in _new_audit_rows(admin, host_id, "image.pull", pulls_before)
            if row["result"] == "denied"
        ],
        timeout=AUDIT_VISIBLE_TIMEOUT_SECONDS,
        what="each refused pull to be audited denied",
    )
    assert len(denied) >= len(HOSTILE_REFERENCES), (
        f"{len(denied)} denied image.pull rows for {len(HOSTILE_REFERENCES)} refused references"
    )
    for row in denied:
        assert row["result"] == "denied", (
            f"the refused pull's audit row records result {row['result']!r}"
        )
    succeeded = [
        row
        for row in _new_audit_rows(admin, host_id, "image.pull", pulls_before)
        if row["result"] == "ok"
        and any(fragment in str(row["args_summary"]) for fragment in HOSTILE_FRAGMENTS)
    ]
    assert not succeeded, (
        "a refused image reference produced a successful image.pull row: "
        f"{[row['id'] for row in succeeded]}"
    )
    assert {entry["id"] for entry in _containers(admin, host_id)} == inventory_before, (
        "the host's container inventory changed while only refused pulls were attempted"
    )
    print(
        f"MEASURE {host['name']} inventory unchanged after the refusals: "
        f"{len(inventory_before)} container(s)"
    )
