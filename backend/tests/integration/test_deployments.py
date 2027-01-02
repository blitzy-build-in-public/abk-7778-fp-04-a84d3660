"""Integration tests for deployment targets, deploys, rollbacks and the progress socket.

What is asserted here is the wire contract of the six deployment routes plan 0.7.3
publishes — ``GET``/``POST /api/v1/hosts/{id}/deployment-targets``,
``GET``/``POST /api/v1/deployments``, ``POST /api/v1/deployments/{id}/rollback`` and
``WS /api/v1/deployments/{id}/stream`` — over the real routers, the real
``app.services.deployments``, a real PostgreSQL 17 and the real control-channel frame
protocol (plan 0.4.3, 0.7.2, 0.10.2 row 7).

**The agent is faked at the channel boundary, nothing above it.** ``fake_registry`` from
``tests/conftest.py`` replaces ``app.agent_hub.registry.registry`` — a network peer, not
the code under test — and every frame the control plane puts on a host's channel lands in
its ``sent`` list, so "exactly one ``deploy.run`` frame naming this target and this
revision, and no second one" is an assertion about a list of frames it actually built.
The scripted ``stream.data`` frames it replays are what ``app.services.deployments``
reads off the stream handle, so the rows written below are the ones production writes from
an agent's answer, and the browser frames below are the ones production relays. Nothing
here runs ``git``, reaches a Docker daemon, an InfluxDB, an SMTP server or a Slack
receiver: a deploy runs exactly as far as the scripted stream.

What each group proves, and why it needs a database:

* **Targets.** A target is administrator configuration that reaches git only through the
  agent (plan 0.4.3): the list route answers the seven stored fields, the create route is
  admin-only, the checkout path's shape is validated by
  ``app.security.allowlist.validate_repo_path`` before the row exists, and the committed
  target is pushed to the host as one ``config.sync`` frame whose payload names it.
* **Deploy.** ``POST /api/v1/deployments`` answers ``202`` with a ``running`` row and puts
  exactly one ``deploy.run`` frame on the channel whose payload is a target id, a
  validated revision and a request id — no path, no unit, no shell text (plan 0.4.3's
  "arguments are validated values, not text", made executable). The run's terminal frame
  lands the 40-hex shas the agent reported, a bounded tail of the streamed output, and a
  ``deployment.status`` envelope on ``deploy:<deployment_id>``.
* **Idempotency.** A repeated ``request_id`` answers the deployment the first call created
  and sends no second frame, which is what makes a retried click unable to restart a
  service twice (plan 0.4.2); the mechanism is the ``job_runs`` row the service claims
  first, so the row is asserted to exist.
* **Failure and rollback.** A failing restart marks the run ``failed`` and leaves the
  previous commit as the rollback target; a rollback is a **new** ``kind='rollback'`` row
  with the shas reversed whose predecessor keeps every one of its columns unchanged
  (plan 0.7.2's "no row is ever rewritten").
* **Audit and history.** Every attempt — a deploy, a failed deploy, a refusal, a rollback
  — leaves one ``host_actions`` row with its actor, host, verb and duration, and the
  history answers its four filters newest first.

**Harness.** Everything comes from the fixture layer in ``tests/conftest.py``: the real
application with its lifespan (``client``), the real migrations' schema and the truncation
around each test, ``make_host`` / ``make_deployment_target`` / ``make_user``,
``admin_headers`` / ``operator_headers`` / ``viewer_headers``, ``fake_registry``,
``fake_websocket`` with ``run_ws_handler``, and ``clock``. Two properties of that layer
decide the shape of the helpers below:

1. *One shared session.* ``app_instance`` points the request dependency and
   ``session_scope()`` at the same ``AsyncSession``, so two coroutines must never use it at
   once — a background run writing its outcome while a request reads would raise
   ``InvalidRequestError``. Runs are therefore either awaited to completion
   (``settle_runs``) or held at a gate (``outcome_gate``) *before* they touch a session,
   and no test issues a request while a run is mid-write.
2. *Injected time.* ``app.services.deployments`` reads wall time through its ``_utc_now``
   seam "so a test that asserts on ``finished_at`` patches this instead of sleeping"; the
   autouse ``_injected_clock`` fixture points it at the test's ``clock``, which is what
   makes ``started_at`` and ``finished_at`` exact instants rather than neighbourhoods.

The fixture layer ships no bounded poll helper, so ``settle_runs`` and the ``pause``-based
waits below are this module's own. Both are bounded by an *attempt* count rather than by
elapsed time: the run's outcome is gathered (an ``await`` that lets the loop poll its
selector) and a poll that watches another coroutine's database round trip pauses a
millisecond so that round trip can finish. No assertion is about how long anything took.

No user rules govern this folder (plan 0.12 records that none were provided), and nothing
here touches what plan 0.9.2 puts out of scope: one host per deploy, one target per host,
no health-gated promotion, no blue/green.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import AsyncIterator, Iterator, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

import httpx
import pytest
from fastapi import FastAPI
from sqlalchemy import select
from starlette.datastructures import URL
from starlette.exceptions import WebSocketException
from starlette.websockets import WebSocketState

from app.agent_hub.protocol import Frame, FrameType
from app.api import routes_deployments
from app.api.deps import HOST_ACTION_LIMIT, rate_limit_key
from app.db import models
from app.db import session as db_session_module
from app.schemas.common import ErrorCode
from app.schemas.deployments import MAX_OUTPUT_EXCERPT_LENGTH
from app.security.jwt import REFRESH_COOKIE_NAME
from app.security.ratelimit import limiter
from app.security.tickets import Ticket, TicketResource
from app.security.tickets import tickets as ticket_store
from app.services import deployments, realtime
from tests.conftest import (
    TEST_USER_PASSWORD,
    Clock,
    FakeAgentRegistry,
    FakeWebSocket,
    login,
    refresh_cookie,
    run_ws_handler,
)

pytestmark = pytest.mark.integration

# The two commits the fixture checkout moves between (plan 0.10.1: the git fixture has
# exactly two commits, so deploy and rollback have exact expected shas) and one more for
# the cases that need a value nothing deployed.
COMMIT_ONE: str = "1" * 40
COMMIT_TWO: str = "2" * 40
COMMIT_THREE: str = "3" * 40

# Three idempotency keys, one per deploy attempt a test makes. Each is a 26-character
# ULID, the shape ``app.schemas.deployments`` accepts for a request id; they are distinct
# because a repeated key answers the deployment the first call created rather than
# starting a second run.
REQUEST_ONE: str = "01JQ8Z6T9K4M2X5V7B1C3D5E7H"
REQUEST_TWO: str = "01JQ8Z6T9K4M2X5V7B1C3D5E7J"
REQUEST_THREE: str = "01JQ8Z6T9K4M2X5V7B1C3D5E7K"

# The two service restart paths plan 0.4.3 configures, as a target's ``service_name``
# would spell them; the compose file is the simulated hosts' own (plan 0.10.1).
COMPOSE_FILE: str = "/srv/app/docker-compose.yml"

# Characters that would be shell-active if a frame payload ever reached a command line.
# None of them may appear in a deploy or rollback frame, and asserting on the rendered
# frame is what keeps plan 0.4.3's "arguments are validated values, not text" honest.
SHELL_CHARACTERS: tuple[str, ...] = (";", "$", "`", "|", "&&", ">", "<", "\n")

# Bounded polling: how many attempts a wait makes, and how long one attempt pauses. A
# run's outcome is awaited through ``asyncio.gather``, which is what lets the loop poll
# its selector; a poll that watches another coroutine's *database* round trip (a relayed
# socket frame, a published envelope) needs a pause with real duration, because
# ``asyncio.sleep(0)`` puts this coroutine back on the ready queue without the loop ever
# reaching the selector. The pause is a yield, never a wait for a duration: every state
# waited on is set within a round trip, and the attempt ceiling turns a genuine failure
# into a failed test rather than a hang.
_POLL_TURNS: int = 200
_POLL_PAUSE_SECONDS: float = 0.001
_RUN_TIMEOUT_SECONDS: float = 30.0


# ------------------------------------------------------------------------------- fixtures


@pytest.fixture
def now(clock: Clock) -> datetime:
    """The instant the service's clock reads in this test.

    ``tests/conftest.py``'s ``clock`` object carries it; this fixture names the value so a
    test can write ``now - timedelta(hours=1)`` for a deployment's ``started_at`` and have
    it agree with the ``started_at`` the service stamps.
    """
    return clock.now


@pytest.fixture(autouse=True)
def _injected_clock(clock: Clock, monkeypatch: pytest.MonkeyPatch) -> None:
    """Point the service's documented time seam at the test's ``clock``.

    ``app.services.deployments._utc_now`` exists so ``started_at`` and ``finished_at`` can
    be asserted without sleeping for them; the execution task is not handed a clock, so
    this seam is the only way to make the two instants exact.
    """
    monkeypatch.setattr(deployments, "_utc_now", lambda: clock.now)


@pytest.fixture(autouse=True)
async def _fresh_deployment_state(app_instance: FastAPI) -> AsyncIterator[None]:
    """Start and end every test with no run in flight, no broadcast left over and no log factory.

    ``app.services.deployments`` keeps its runs' tasks and per-deployment broadcasts in
    process memory, and ``db_clean`` truncates with ``RESTART IDENTITY``, so a deployment
    id is reused by the next test. A broadcast left behind would answer a later
    deployment's subscriber with a run that no longer exists, so the state is cleared
    around every test — ``tests/conftest.py``'s singleton reset does so too — and anything
    still in flight is cancelled through the module's own shutdown hook. ``app_instance``
    is requested so the session factory that hook opens is still the test's while the
    teardown runs.

    The log-record factory is put back for the same reason. Entering the lifespan installs
    ``app.settings.install_log_redaction``'s redacting factory process-wide, but that
    factory is acyclic by construction: each install builds a fresh factory around the
    delegate it found installed, so the chain only ever reaches older factories and cannot
    call itself. ``tests/conftest.py``'s ``lifespan`` fixture snapshots and restores the
    factory and its delegate as well, and ``reset_singletons`` puts the interpreter's own
    factory back around every test — so no later test can wrap the redacting factory
    around itself. Restoring what stood there before the lifespan ran keeps this module's
    effect on the process to its own tests.
    """
    factory = logging.getLogRecordFactory()
    deployments.reset_deployments_state()
    try:
        yield
    finally:
        if deployments.running_deployments():
            await deployments.cancel_all()
        deployments.reset_deployments_state()
        logging.setLogRecordFactory(factory)


@dataclass
class OutcomeGate:
    """A hold on the execution task's own outcome write.

    ``app.services.deployments`` records a run's terminal row, its ``job_runs`` finish and
    its audit duration through ``session_scope()`` from the task that drives the run. The
    gate replaces that one seam — ``app.services.deployments``'s own binding of it, not the
    route's — so the run stops *before* the write: the row stays ``running``, the request
    session is the only one in use, and the test decides when the outcome lands. That is
    what makes "a ``running`` row with no shas yet" and "a retry while the run is in
    flight" deterministic rather than a race against the event loop.
    """

    reached: asyncio.Event = field(default_factory=asyncio.Event)
    release: asyncio.Event = field(default_factory=asyncio.Event)

    async def wait_until_reached(self) -> None:
        """Block until the run's task has published its output and reached the write.

        The task gets there without awaiting anything real — the scripted stream hands its
        frames over synchronously and the publication is synchronous — so one pause is
        enough, and the attempt ceiling turns a run that never starts into a failure rather
        than a hang.
        """
        for _ in range(_POLL_TURNS):
            if self.reached.is_set():
                return
            await pause()
        raise AssertionError("the deployment run never reached its outcome write")

    def let_go(self) -> None:
        """Let the outcome write through."""
        self.release.set()


@pytest.fixture
def outcome_gate(monkeypatch: pytest.MonkeyPatch) -> Iterator[OutcomeGate]:
    """Hold every run's outcome write until the test releases it."""
    gate = OutcomeGate()
    original = deployments.session_scope

    @asynccontextmanager
    async def _gated() -> AsyncIterator[Any]:
        gate.reached.set()
        await gate.release.wait()
        async with original() as session:
            yield session

    monkeypatch.setattr(deployments, "session_scope", _gated)
    try:
        yield gate
    finally:
        gate.release.set()


# --------------------------------------------------------------------------------- helpers


async def pause() -> None:
    """Yield once so the event loop can complete another coroutine's database round trip.

    The pause a bounded poll in this module uses. It is a yield rather than a wait for a
    duration: ``asyncio.sleep(0)`` re-queues this coroutine without the loop ever reaching
    its selector, which is why a socket frame or a published envelope that another
    coroutine's asyncpg round trip produces cannot be waited on with a zero-second sleep.
    """
    await asyncio.sleep(_POLL_PAUSE_SECONDS)


async def settle_runs() -> None:
    """Await every run's task so the outcome it records has landed.

    ``app.services.deployments`` exposes the ids of the runs still in flight
    (``running_deployments``) and keeps the tasks themselves in its own table; the tasks
    are gathered here because ``asyncio.sleep(0)`` never lets the loop poll the selector,
    so a busy-wait could not complete the database round trip a run's outcome needs. The
    ceiling turns a task that never finishes into a failed test instead of a hung one.
    """
    for _ in range(_POLL_TURNS):
        pending = [task for task in deployments._tasks.values() if not task.done()]
        if not pending:
            return
        await asyncio.wait_for(
            asyncio.gather(*pending, return_exceptions=True), timeout=_RUN_TIMEOUT_SECONDS
        )
    raise AssertionError("a deployment run never finished")


async def deployment_row(deployment_id: int) -> models.Deployment:
    """Return one deployment row as PostgreSQL holds it, read through ``session_scope``.

    Read through the session factory rather than the request's own session so the values
    come from the table: ``populate_existing`` refreshes an object the session already
    holds, which is what a test needs after a run's task has written the row from its own
    use of the same factory.
    """
    async with db_session_module.session_scope() as session:
        row = await session.get(models.Deployment, deployment_id, populate_existing=True)
    assert row is not None, f"deployment {deployment_id} names no row"
    return row


async def wait_for_status(
    client: httpx.AsyncClient,
    deployment_id: int,
    status: str,
    *,
    headers: Mapping[str, str],
) -> dict[str, Any]:
    """Settle the run and return the history row the API reports for ``status``.

    The order matters: the run's task is awaited first (``settle_runs``), because reading
    the history while a task is still writing would put two coroutines on the shared test
    session; the API is then read through the caller's own credentials, so the status
    asserted is the one an operator sees rather than the one the row holds.
    """
    await settle_runs()
    for _ in range(_POLL_TURNS):
        listing = await client.get("/api/v1/deployments", headers=headers)
        assert listing.status_code == 200, listing.text
        for row in listing.json():
            if row["id"] == deployment_id:
                if row["status"] == status:
                    return dict(row)
                raise AssertionError(
                    f"deployment {deployment_id} is {row['status']!r}, not {status!r}"
                )
        await pause()
    raise AssertionError(f"deployment {deployment_id} is not in the history")


def frames_for(fake_registry: FakeAgentRegistry, host: Any) -> list[Frame]:
    """Return every frame the control plane put on ``host``'s channel, in order."""
    host_id = host if isinstance(host, str) else host.id
    return [frame for sent_host, frame in fake_registry.sent if sent_host == host_id]


def assert_error_envelope(
    response: httpx.Response, status_code: int, code: ErrorCode
) -> dict[str, Any]:
    """Assert ``response`` is the uniform error envelope for ``code`` at ``status_code``."""
    assert response.status_code == status_code, response.text
    body = response.json()
    assert set(body) == {"error"}, body
    error = body["error"]
    assert set(error) == {"code", "message", "details"}, error
    assert error["code"] == code.value, error
    assert isinstance(error["message"], str) and error["message"].strip(), error
    assert isinstance(error["details"], dict), error
    return error


def columns_of(row: models.Deployment) -> dict[str, Any]:
    """Return every column of one deployment row, keyed by attribute name.

    Used to prove plan 0.7.2's "no row is ever rewritten": the deployment a rollback
    reverses is compared column by column before and after the rollback.
    """
    return {column.name: getattr(row, column.name) for column in row.__table__.columns}


def success_frames(
    *, from_sha: str | None, to_sha: str | None, lines: Sequence[str] = ("fetching origin",)
) -> list[dict[str, Any]]:
    """Return the scripted ``stream.data`` payloads of a run that succeeded.

    One payload per output line, then the terminal frame carrying the two commits the
    agent resolved — the shape ``app.services.deployments`` reads a result out of.
    """
    frames: list[dict[str, Any]] = [{"line": line, "stream": "stdout"} for line in lines]
    terminal: dict[str, Any] = {"status": "succeeded"}
    if from_sha is not None:
        terminal["from_sha"] = from_sha
    if to_sha is not None:
        terminal["to_sha"] = to_sha
    frames.append(terminal)
    return frames


def session_cookie(client_response: httpx.Response) -> str:
    """Return the ``Cookie`` header value a signed-in browser presents.

    A browser socket authenticates its caller from the refresh cookie the login set
    (plan 0.4.5), so a test that drives a ticket-authenticated socket presents the same
    cookie value the login response carried.
    """
    value = refresh_cookie(client_response)
    assert value is not None, "the login answered no refresh cookie"
    return f"{REFRESH_COOKIE_NAME}={value}"


def stream_route_dependency() -> Any:
    """Return the ticket dependency the deployment progress socket declares.

    ``WS /api/v1/deployments/{id}/stream`` is authenticated by a single-use ``stream``
    ticket that also re-checks the operator role at the handshake, because the ticket
    enum of plan 0.7.3 has no deployment resource to bind a ticket to. The dependency is
    read off the route's own dependant, so what is asserted below is the gate the mounted
    route runs rather than a second copy of it.
    """
    for route in routes_deployments.router.routes:
        if getattr(route, "path", None) == "/deployments/{id}/stream":
            return route.dependant.dependencies[0].call
    raise AssertionError("the deployment progress socket is not registered")


async def mint_stream_ticket(user: Any) -> Ticket:
    """Mint one ``stream`` ticket the way the progress socket's dependency consumes it."""
    return await ticket_store.mint(user.id, TicketResource.stream, role=user.role)


# ------------------------------------------------------------------------- targets read


async def test_a_hosts_deployment_targets_are_listed_for_a_viewer(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    make_host: Any,
    make_deployment_target: Any,
) -> None:
    """``GET /hosts/{id}/deployment-targets`` answers one host's targets and only its own.

    A viewer reads them (plan 0.7.3 gives the list to viewer+), the rows come back in id
    order so the Deployments tab does not reshuffle between refreshes, and the two shapes
    a target can have are both there: a ``compose`` target carries its compose file, a
    ``systemd`` target carries none.
    """
    host, _token = await make_host()
    other, _other_token = await make_host()
    compose = await make_deployment_target(host)
    systemd = await make_deployment_target(
        host,
        repo_path="/srv/worker",
        service_kind="systemd",
        service_name="worker.service",
        compose_file=None,
    )
    await make_deployment_target(other)

    response = await client.get(
        f"/api/v1/hosts/{host.id}/deployment-targets", headers=viewer_headers
    )

    assert response.status_code == 200, response.text
    assert response.json() == [
        {
            "id": int(compose.id),
            "repo_path": "/srv/app",
            "remote": "origin",
            "branch": "main",
            "service_kind": "compose",
            "service_name": "demo",
            "compose_file": COMPOSE_FILE,
            "rejection_reason": None,
        },
        {
            "id": int(systemd.id),
            "repo_path": "/srv/worker",
            "remote": "origin",
            "branch": "main",
            "service_kind": "systemd",
            "service_name": "worker.service",
            "compose_file": None,
            "rejection_reason": None,
        },
    ]


async def test_targets_of_an_unknown_host_are_not_found(
    client: httpx.AsyncClient, viewer_headers: dict[str, str]
) -> None:
    """A host id that names no row is ``404 not_found``, not an empty list.

    Asking about a host that does not exist must not read like a host with nothing
    configured, or an operator looking at a deleted host would conclude its configuration
    had been cleared.
    """
    response = await client.get(
        "/api/v1/hosts/01JQ8Z6T9K4M2X5V7B1C3D5E7F/deployment-targets", headers=viewer_headers
    )

    error = assert_error_envelope(response, 404, ErrorCode.not_found)
    assert error["details"] == {"host_id": "01JQ8Z6T9K4M2X5V7B1C3D5E7F"}


# ------------------------------------------------------------------------ targets write

# The bodies that must be refused before any row exists. Each names the rule it breaks:
# a checkout path that is not absolute, a compose restart path with no compose file, a
# compose file on a systemd target, a unit name carrying shell characters, and a stored
# member carrying a NUL byte or a C0 control character.
INVALID_TARGET_BODIES: tuple[tuple[str, dict[str, Any], int], ...] = (
    (
        "relative-repo-path",
        {"repo_path": "srv/app", "service_name": "demo", "service_kind": "systemd"},
        400,
    ),
    (
        "traversal-repo-path",
        {"repo_path": "/srv/app/../../etc", "service_name": "demo", "service_kind": "systemd"},
        400,
    ),
    (
        "compose-without-compose-file",
        {"repo_path": "/srv/app", "service_name": "demo", "service_kind": "compose"},
        422,
    ),
    (
        "systemd-with-compose-file",
        {
            "repo_path": "/srv/app",
            "service_name": "demo.service",
            "service_kind": "systemd",
            "compose_file": COMPOSE_FILE,
        },
        422,
    ),
    (
        "unit-name-with-shell-characters",
        {"repo_path": "/srv/app", "service_name": "demo; rm -rf /", "service_kind": "systemd"},
        400,
    ),
    (
        "nul-byte-repo-path",
        {"repo_path": "/srv/app\x00", "service_name": "demo", "service_kind": "systemd"},
        422,
    ),
    (
        "control-character-repo-path",
        {"repo_path": "/srv/ap\x07p", "service_name": "demo", "service_kind": "systemd"},
        422,
    ),
    (
        "nul-byte-compose-file",
        {
            "repo_path": "/srv/app",
            "service_name": "demo",
            "service_kind": "compose",
            "compose_file": "/srv/app/docker-compose.yml\x00",
        },
        422,
    ),
    (
        "control-character-compose-file",
        {
            "repo_path": "/srv/app",
            "service_name": "demo",
            "service_kind": "compose",
            "compose_file": "/srv/app/docker-compose\x07.yml",
        },
        422,
    ),
    (
        "control-character-branch",
        {
            "repo_path": "/srv/app",
            "remote": "origin",
            "branch": "main\n",
            "service_name": "demo",
            "service_kind": "systemd",
        },
        422,
    ),
)


@pytest.mark.parametrize(
    ("body", "expected_status"),
    [case[1:] for case in INVALID_TARGET_BODIES],
    ids=[case[0] for case in INVALID_TARGET_BODIES],
)
async def test_an_invalid_target_is_refused_and_stores_nothing(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    make_host: Any,
    fake_registry: FakeAgentRegistry,
    body: dict[str, Any],
    expected_status: int,
) -> None:
    """The stored text, the path's shape, the compose-file pairing and the unit name.

    A NUL byte or other control character in any stored member — ``repo_path`` and
    ``compose_file`` included — is refused by the target stored-text rule as ``422
    validation_error`` naming the member.
    What ``app.security.allowlist`` still refuses it refuses as ``400 validation_error``
    carrying the rule's own wording and none of the rejected text: ``repo_path`` or
    ``compose_file`` that is relative or traversal-shaped, and a systemd unit name outside
    the unit alphabet. The compose-file pairing is ``DeploymentTargetCreate``'s model
    validator, whose ``ValueError`` pydantic turns into the API's ``422``. Either way no
    row is stored and no configuration is pushed to the host.
    """
    host, _token = await make_host()
    fake_registry.register(host.id)

    response = await client.post(
        f"/api/v1/hosts/{host.id}/deployment-targets", json=body, headers=admin_headers
    )

    assert_error_envelope(response, expected_status, ErrorCode.validation_error)
    assert frames_for(fake_registry, host) == []
    async with db_session_module.session_scope() as session:
        targets = (await session.execute(select(models.DeploymentTarget))).scalars().all()
    assert targets == []


async def test_a_target_member_carrying_a_control_character_is_refused_naming_the_member(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    make_host: Any,
    fake_registry: FakeAgentRegistry,
) -> None:
    """A control character in a stored member is refused under that member, and nothing lands.

    Every member of a target is written verbatim into ``deployment_targets`` and pushed to
    the agent in a ``config.sync`` frame, so a NUL byte the driver refuses — and any C0
    control (TAB and ESC included), DEL and surrogates PostgreSQL would store and the
    dashboard would render back — answer ``422 validation_error`` with ``details["fields"]``
    keyed by the member the body named — ``repo_path``, ``compose_file`` and a systemd or
    compose ``service_name`` alike, no row stored and no frame sent.
    """
    host, _token = await make_host()
    fake_registry.register(host.id)
    cases = (
        (
            "nul-in-the-repo-path",
            {
                "repo_path": "/srv/app\x00",
                "service_name": "demo",
                "service_kind": "systemd",
            },
            "repo_path",
        ),
        (
            "bell-in-the-repo-path",
            {
                "repo_path": "/srv/ap\x07p",
                "service_name": "demo",
                "service_kind": "systemd",
            },
            "repo_path",
        ),
        (
            "nul-in-the-compose-file",
            {
                "repo_path": "/srv/app",
                "service_name": "demo",
                "service_kind": "compose",
                "compose_file": "/srv/app/docker-compose.yml\x00",
            },
            "compose_file",
        ),
        (
            "bell-in-the-compose-file",
            {
                "repo_path": "/srv/app",
                "service_name": "demo",
                "service_kind": "compose",
                "compose_file": "/srv/app/docker-compose\x07.yml",
            },
            "compose_file",
        ),
        (
            "nul-in-the-remote",
            {
                "repo_path": "/srv/app",
                "remote": "ori\x00gin",
                "service_name": "demo",
                "service_kind": "systemd",
            },
            "remote",
        ),
        (
            "newline-in-the-branch",
            {
                "repo_path": "/srv/app",
                "branch": "main\n",
                "service_name": "demo",
                "service_kind": "systemd",
            },
            "branch",
        ),
        (
            "bell-in-a-compose-service-name",
            {
                "repo_path": "/srv/app",
                "service_name": "we\x07b",
                "service_kind": "compose",
                "compose_file": COMPOSE_FILE,
            },
            "service_name",
        ),
        (
            "nul-in-a-systemd-service-name",
            {
                "repo_path": "/srv/app",
                "service_name": "de\x00mo",
                "service_kind": "systemd",
            },
            "service_name",
        ),
        (
            "bell-in-a-systemd-service-name",
            {
                "repo_path": "/srv/app",
                "service_name": "de\x07mo",
                "service_kind": "systemd",
            },
            "service_name",
        ),
        (
            "tab-in-the-branch",
            {
                "repo_path": "/srv/app",
                "branch": "ma\tin",
                "service_name": "demo",
                "service_kind": "systemd",
            },
            "branch",
        ),
        (
            "escape-in-the-remote",
            {
                "repo_path": "/srv/app",
                "remote": "ori\x1bgin",
                "service_name": "demo",
                "service_kind": "systemd",
            },
            "remote",
        ),
        (
            "tab-in-a-compose-service-name",
            {
                "repo_path": "/srv/app",
                "service_name": "we\tb",
                "service_kind": "compose",
                "compose_file": COMPOSE_FILE,
            },
            "service_name",
        ),
    )
    for label, body, member in cases:
        response = await client.post(
            f"/api/v1/hosts/{host.id}/deployment-targets", json=body, headers=admin_headers
        )
        error = assert_error_envelope(response, 422, ErrorCode.validation_error)
        assert set(error["details"]["fields"]) == {member}, label
        assert "must not contain control characters" in error["details"]["fields"][member], label
        assert "\\u0007" not in response.text and "\\u0000" not in response.text, label
        assert "\\u001b" not in response.text and "\\t" not in response.text, label

    assert frames_for(fake_registry, host) == []
    async with db_session_module.session_scope() as session:
        targets = (await session.execute(select(models.DeploymentTarget))).scalars().all()
    assert targets == []


async def test_adding_a_target_stores_it_and_pushes_one_config_sync_frame(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    make_host: Any,
    fake_registry: FakeAgentRegistry,
) -> None:
    """``POST /hosts/{id}/deployment-targets`` answers ``201`` and syncs the host's config.

    The row is committed before the push (plan 0.4.2), and the push is one ``config.sync``
    frame carrying the host's whole effective configuration: the three lists the agent
    replaces wholesale, with the new target inside ``deployment_targets``. A created
    target is answered under ``target`` and reads back exactly as the next ``GET`` reports
    it.
    """
    host, _token = await make_host()
    fake_registry.register(host.id)
    fake_registry.expect("config.sync", {"ok": True})

    response = await client.post(
        f"/api/v1/hosts/{host.id}/deployment-targets",
        json={
            "repo_path": "/srv/app/",
            "remote": "origin",
            "branch": "release",
            "service_kind": "compose",
            "service_name": "demo",
            "compose_file": COMPOSE_FILE,
        },
        headers=admin_headers,
    )

    assert response.status_code == 201, response.text
    created = response.json()["target"]
    assert created["repo_path"] == "/srv/app"
    assert created["branch"] == "release"
    assert created["compose_file"] == COMPOSE_FILE

    pushed = frames_for(fake_registry, host)
    assert len(pushed) == 1
    assert pushed[0].type is FrameType.CONFIG_SYNC
    payload = pushed[0].payload
    assert set(payload) == {"log_sources", "deployment_targets", "service_checks"}
    # The agent's ``SyncPayload`` decodes ids as strings, so the pushed configuration
    # spells every id the way the Go struct does rather than as a JSON number.
    assert payload["deployment_targets"] == [
        {
            "id": str(created["id"]),
            "repo_path": "/srv/app",
            "remote": "origin",
            "branch": "release",
            "service_kind": "compose",
            "service_name": "demo",
            "compose_file": COMPOSE_FILE,
        }
    ]

    async with db_session_module.session_scope() as session:
        stored = await session.get(models.DeploymentTarget, created["id"])
    assert stored is not None
    assert stored.host_id == host.id
    assert stored.repo_path == "/srv/app"

    listed = await client.get(f"/api/v1/hosts/{host.id}/deployment-targets", headers=admin_headers)
    assert listed.json() == [created]


async def test_a_target_added_to_an_offline_host_is_still_stored(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    make_host: Any,
    fake_registry: FakeAgentRegistry,
) -> None:
    """An offline agent cannot block the write: the row is stored and the sync is retried.

    ``agent_offline`` is the ordinary case for a host with no control channel right now.
    The push is answered ``False``, the stored target stands and the request still answers
    ``201`` — a stored configuration change is never reported as a failed write, and the
    agent picks the configuration up when it next connects (plan 0.4.2).
    """
    host, _token = await make_host()
    fake_registry.expect_offline(host.id)

    response = await client.post(
        f"/api/v1/hosts/{host.id}/deployment-targets",
        json={
            "repo_path": "/srv/app",
            "service_kind": "compose",
            "service_name": "demo",
            "compose_file": COMPOSE_FILE,
        },
        headers=admin_headers,
    )

    assert response.status_code == 201, response.text
    created = response.json()["target"]
    async with db_session_module.session_scope() as session:
        stored = await session.get(models.DeploymentTarget, created["id"])
    assert stored is not None
    assert stored.host_id == host.id
    attempted = frames_for(fake_registry, host)
    assert [frame.type for frame in attempted] == [FrameType.CONFIG_SYNC]


@pytest.mark.parametrize("role", ["operator", "viewer"])
async def test_only_an_admin_may_add_a_deployment_target(
    client: httpx.AsyncClient,
    auth_headers: Any,
    make_host: Any,
    fake_registry: FakeAgentRegistry,
    role: str,
) -> None:
    """Adding a target is administrator configuration: ``operator`` and ``viewer`` get 403.

    The role is enforced by the route's dependency (``app.api.deps``), before the body is
    read into a row, so no target exists afterwards and nothing was pushed to the host.
    """
    headers = await auth_headers(role)
    host, _token = await make_host()
    fake_registry.register(host.id)

    response = await client.post(
        f"/api/v1/hosts/{host.id}/deployment-targets",
        json={
            "repo_path": "/srv/app",
            "service_kind": "compose",
            "service_name": "demo",
            "compose_file": COMPOSE_FILE,
        },
        headers=headers,
    )

    assert_error_envelope(response, 403, ErrorCode.forbidden)
    assert frames_for(fake_registry, host) == []
    async with db_session_module.session_scope() as session:
        assert (await session.execute(select(models.DeploymentTarget))).scalars().all() == []


# ---------------------------------------------------------------------------- audit read


async def audit_rows(host: Any) -> list[models.HostAction]:
    """Return ``host``'s ``host_actions`` rows, oldest first."""
    host_id = host if isinstance(host, str) else host.id
    async with db_session_module.session_scope() as session:
        result = await session.execute(
            select(models.HostAction)
            .where(models.HostAction.host_id == host_id)
            .order_by(models.HostAction.id)
        )
    return list(result.scalars())


async def job_run(request_id: str) -> models.JobRun | None:
    """Return the idempotency record ``request_id`` claims, or ``None``."""
    async with db_session_module.session_scope() as session:
        result = await session.execute(
            select(models.JobRun).where(
                models.JobRun.job == deployments.JOB_NAME, models.JobRun.run_key == request_id
            )
        )
    return result.scalar_one_or_none()


async def deployment_count() -> int:
    """Return how many deployment rows the table holds."""
    async with db_session_module.session_scope() as session:
        rows = (await session.execute(select(models.Deployment.id))).scalars().all()
    return len(rows)


def assert_run_frame(frame: Frame, *, op: str, target: Any, revision: str, request_id: str) -> None:
    """Assert one channel frame names a target, a revision and a request id — and nothing else.

    This is plan 0.4.3's "arguments are validated values, not text" as an assertion: the
    payload holds exactly the four keys the service builds, the ids are the numbers and
    strings the request named, and neither the checkout path, the service name nor any
    shell-active character appears anywhere in the frame.
    """
    assert frame.type is FrameType.STREAM_OPEN, frame
    payload = dict(frame.payload)
    assert payload == {
        "op": op,
        "target_id": int(target.id),
        "revision": revision,
        "request_id": request_id,
    }
    rendered = json.dumps(payload, sort_keys=True)
    forbidden = [target.repo_path, target.service_name, *SHELL_CHARACTERS]
    if target.compose_file is not None:
        forbidden.append(target.compose_file)
    for value in forbidden:
        assert value not in rendered, f"{value!r} reached the frame payload: {rendered}"


# ------------------------------------------------------------------------------- deploy


async def test_deploy_answers_202_with_a_running_row_and_one_deploy_run_frame(
    client: httpx.AsyncClient,
    operator_headers: dict[str, str],
    users: Any,
    make_host: Any,
    make_deployment_target: Any,
    fake_registry: FakeAgentRegistry,
    outcome_gate: OutcomeGate,
    clock: Clock,
    now: datetime,
) -> None:
    """A deploy answers ``202``, opens one ``deploy.run`` frame and leaves the row running.

    The run's outcome is held at the gate while the mid-run state is asserted, so what is
    read here is the row the request committed: ``kind='deploy'``, ``started_at`` the
    instant the injected clock reported, no ``finished_at``, and no shas — ``from_sha`` is
    unknown until the agent reads the checkout and ``to_sha`` until it lands on a commit.
    The frame is the whole of what reaches the host: a target id, the validated revision
    and the request id.
    """
    operator = await users.operator()
    host, _token = await make_host()
    target = await make_deployment_target(host)
    fake_registry.register(host.id)
    fake_registry.script_stream(
        "deploy.run", success_frames(from_sha=COMMIT_ONE, to_sha=COMMIT_TWO)
    )

    response = await client.post(
        "/api/v1/deployments",
        json={
            "host_id": host.id,
            "target_id": int(target.id),
            "ref": COMMIT_TWO,
            "request_id": REQUEST_ONE,
        },
        headers=operator_headers,
    )

    assert response.status_code == 202, response.text
    accepted = response.json()
    assert accepted == {"deployment_id": accepted["deployment_id"], "status": "running"}
    deployment_id = int(accepted["deployment_id"])

    await outcome_gate.wait_until_reached()

    row = await deployment_row(deployment_id)
    assert row.kind == models.DeploymentKind.deploy.value
    assert row.host_id == host.id
    assert row.target_id == int(target.id)
    assert row.requested_by == operator.id
    assert row.status == models.DeploymentStatus.running.value
    assert row.started_at == now
    assert row.finished_at is None
    assert row.from_sha is None
    assert row.to_sha is None
    assert row.output_excerpt is None

    sent = frames_for(fake_registry, host)
    assert len(sent) == 1
    assert_run_frame(
        sent[0], op="deploy.run", target=target, revision=COMMIT_TWO, request_id=REQUEST_ONE
    )

    # The idempotency key is claimed first and carries the deployment id it created, which
    # is what makes a retry answer this same row (plan 0.4.2).
    run = await job_run(REQUEST_ONE)
    assert run is not None
    assert run.result == str(deployment_id)
    assert run.finished_at is None

    # The audit row is opened when the host accepts the work and completed when the run
    # ends, so its duration is still unrecorded while the run is in flight.
    actions = await audit_rows(host)
    assert [(row.action, row.result, row.duration_ms) for row in actions] == [
        ("deploy.run", "ok", None)
    ]

    clock.advance(5)
    outcome_gate.let_go()
    finished = await wait_for_status(client, deployment_id, "succeeded", headers=operator_headers)
    assert finished["finished_at"] is not None
    assert finished["from_sha"] == COMMIT_ONE
    assert finished["to_sha"] == COMMIT_TWO


async def test_a_finished_deploy_records_the_reported_shas_and_the_output_tail(
    client: httpx.AsyncClient,
    operator_headers: dict[str, str],
    make_host: Any,
    make_deployment_target: Any,
    fake_registry: FakeAgentRegistry,
    clock: Clock,
    now: datetime,
) -> None:
    """The terminal frame lands the two commits, the output tail and a bounded excerpt.

    A chatty run prints more than the row keeps, so the excerpt is the *tail* of the
    output — the line that explains a failure is the last one — and it never exceeds
    ``MAX_OUTPUT_EXCERPT_LENGTH``. ``finished_at`` is the instant the injected clock
    reported when the outcome was written, which is after ``started_at``.
    """
    host, _token = await make_host()
    target = await make_deployment_target(host)
    fake_registry.register(host.id)
    lines = ("fetching origin", "resetting to " + COMMIT_TWO, "restarting demo", "restarted demo")
    fake_registry.script_stream(
        "deploy.run", success_frames(from_sha=COMMIT_ONE, to_sha=COMMIT_TWO, lines=lines)
    )

    response = await client.post(
        "/api/v1/deployments",
        json={
            "host_id": host.id,
            "target_id": int(target.id),
            "request_id": REQUEST_ONE,
        },
        headers=operator_headers,
    )
    assert response.status_code == 202, response.text
    deployment_id = int(response.json()["deployment_id"])

    clock.advance(12)
    row = await wait_for_status(client, deployment_id, "succeeded", headers=operator_headers)

    assert row["kind"] == "deploy"
    assert row["from_sha"] == COMMIT_ONE
    assert row["to_sha"] == COMMIT_TWO
    assert row["started_at"] == "2026-05-04T10:15:30Z"
    assert row["finished_at"] == "2026-05-04T10:15:42Z"
    excerpt = row["output_excerpt"]
    assert excerpt == "\n".join(lines)
    assert len(excerpt) <= MAX_OUTPUT_EXCERPT_LENGTH

    stored = await deployment_row(deployment_id)
    assert stored.status == models.DeploymentStatus.succeeded.value
    assert stored.finished_at is not None
    assert stored.finished_at > stored.started_at


async def test_the_deploy_topic_publishes_the_terminal_deployment_status(
    client: httpx.AsyncClient,
    operator_headers: dict[str, str],
    users: Any,
    make_host: Any,
    make_deployment_target: Any,
    fake_registry: FakeAgentRegistry,
    outcome_gate: OutcomeGate,
) -> None:
    """The run's terminal transition reaches the dashboard stream on ``deploy:<id>``.

    A subscribed browser is told the deployment finished without polling (plan 0.4.5):
    one ``deployment.status`` envelope naming the deployment, the host, the status and the
    commit that landed. Output lines are deliberately *not* published to the hub — they
    belong to the progress socket, and the hub carries only the eight envelope types plan
    0.4.5 fixes.
    """
    operator = await users.operator()
    host, _token = await make_host()
    target = await make_deployment_target(host)
    fake_registry.register(host.id)
    fake_registry.script_stream(
        "deploy.run",
        success_frames(from_sha=COMMIT_ONE, to_sha=COMMIT_TWO, lines=("fetching origin",)),
    )

    response = await client.post(
        "/api/v1/deployments",
        json={
            "host_id": host.id,
            "target_id": int(target.id),
            "ref": COMMIT_TWO,
            "request_id": REQUEST_ONE,
        },
        headers=operator_headers,
    )
    assert response.status_code == 202, response.text
    deployment_id = int(response.json()["deployment_id"])
    await outcome_gate.wait_until_reached()

    subscriber = realtime.hub.register(object(), operator.id, "operator")
    assert await realtime.hub.subscribe(subscriber, [f"deploy:{deployment_id}"]) == [
        f"deploy:{deployment_id}"
    ]

    outcome_gate.let_go()
    envelope = await wait_for_envelope(subscriber, "deployment.status")

    assert envelope.topic == f"deploy:{deployment_id}"
    assert envelope.data == {
        "deployment_id": deployment_id,
        "status": "succeeded",
        "host_id": host.id,
        "to_sha": COMMIT_TWO,
    }
    assert subscriber.drain() == []


async def wait_for_envelope(subscriber: Any, type_: str) -> Any:
    """Await the next envelope of ``type_`` on one hub subscription.

    The publish is synchronous and happens inside the run's task, so this waits for the
    task to finish writing its outcome and then reads what the subscriber was sent.
    """
    await settle_runs()
    for _ in range(_POLL_TURNS):
        for envelope in subscriber.drain():
            if envelope.type == type_:
                return envelope
        await pause()
    raise AssertionError(f"no {type_} envelope was published")


# --------------------------------------------------------------- progress socket frames


async def test_the_progress_socket_replays_a_finished_deployment_and_ends(
    client: httpx.AsyncClient,
    operator_headers: dict[str, str],
    users: Any,
    make_host: Any,
    make_deployment_target: Any,
    fake_registry: FakeAgentRegistry,
    fake_websocket: Any,
) -> None:
    """A subscriber that arrives after the run ended is replayed the record and then closed.

    The stored excerpt is the authoritative record of a finished run (plan 0.7.2), so the
    socket yields one ``output`` frame per stored line and then the terminal ``status``
    frame, and closes ``1000``. Nothing is invented between them and no heartbeat is sent:
    the published frame union is ``output`` and ``status``.
    """
    operator = await users.operator()
    host, _token = await make_host()
    target = await make_deployment_target(host)
    fake_registry.register(host.id)
    lines = ("fetching origin", "restarting demo")
    fake_registry.script_stream(
        "deploy.run", success_frames(from_sha=COMMIT_ONE, to_sha=COMMIT_TWO, lines=lines)
    )
    response = await client.post(
        "/api/v1/deployments",
        json={
            "host_id": host.id,
            "target_id": int(target.id),
            "request_id": REQUEST_ONE,
        },
        headers=operator_headers,
    )
    deployment_id = int(response.json()["deployment_id"])
    await wait_for_status(client, deployment_id, "succeeded", headers=operator_headers)

    websocket = fake_websocket(path=f"/api/v1/deployments/{deployment_id}/stream")
    ticket = await mint_stream_ticket(operator)
    await run_ws_handler(
        routes_deployments.stream_deployment, websocket, id=deployment_id, _ticket=ticket
    )

    assert websocket.accepted is True
    assert websocket.sent == [
        {"type": "output", "line": lines[0], "stream": "stdout"},
        {"type": "output", "line": lines[1], "stream": "stdout"},
        {"type": "status", "status": "succeeded", "to_sha": COMMIT_TWO},
    ]
    assert websocket.close_code == 1000


async def test_the_progress_socket_relays_a_live_run_until_the_status_frame(
    client: httpx.AsyncClient,
    operator_headers: dict[str, str],
    users: Any,
    make_host: Any,
    make_deployment_target: Any,
    fake_registry: FakeAgentRegistry,
    fake_websocket: Any,
    outcome_gate: OutcomeGate,
) -> None:
    """A socket attached to a run in flight is replayed what it missed and then relayed live.

    With the outcome held, the run's output lines are already published and the row still
    ``running`` when the reader attaches, which is the subscriber a real operator opens on
    a deploy in progress. The subscription is taken before the replay is yielded, so once
    the replayed lines have reached the browser the reader is on the broadcast queue and
    the run is let go: the terminal ``status`` frame arrives live and the socket closes
    ``1000``.
    """
    operator = await users.operator()
    host, _token = await make_host()
    target = await make_deployment_target(host)
    fake_registry.register(host.id)
    lines = ("fetching origin", "restarting demo")
    fake_registry.script_stream(
        "deploy.run", success_frames(from_sha=COMMIT_ONE, to_sha=COMMIT_TWO, lines=lines)
    )
    response = await client.post(
        "/api/v1/deployments",
        json={
            "host_id": host.id,
            "target_id": int(target.id),
            "request_id": REQUEST_ONE,
        },
        headers=operator_headers,
    )
    deployment_id = int(response.json()["deployment_id"])
    await outcome_gate.wait_until_reached()
    assert deployments.running_deployments() == [deployment_id]

    websocket = fake_websocket(path=f"/api/v1/deployments/{deployment_id}/stream")
    ticket = await mint_stream_ticket(operator)
    relay = asyncio.create_task(
        run_ws_handler(
            routes_deployments.stream_deployment, websocket, id=deployment_id, _ticket=ticket
        )
    )
    await wait_for_sent(websocket, len(lines))

    outcome_gate.let_go()
    await settle_runs()
    await asyncio.wait_for(relay, timeout=_RUN_TIMEOUT_SECONDS)

    assert websocket.accepted is True
    assert websocket.sent == [
        {"type": "output", "line": lines[0], "stream": "stdout"},
        {"type": "output", "line": lines[1], "stream": "stdout"},
        {"type": "status", "status": "succeeded", "to_sha": COMMIT_TWO},
    ]
    assert websocket.close_code == 1000


async def test_the_progress_socket_refuses_a_viewers_stream_ticket(
    client: httpx.AsyncClient,
    app_instance: FastAPI,
    users: Any,
    viewer_headers: dict[str, str],
    mint_ticket: Any,
    fake_websocket: Any,
) -> None:
    """The socket re-checks the ``operator`` role at the handshake, before the accept.

    Plan 0.7.3 publishes ``WS /api/v1/deployments/{id}/stream`` for operators only, while
    its ticket enum has no deployment resource — a ticket cannot carry a deployment id.
    The role is therefore re-checked where the socket is opened, and a ``viewer`` holding
    a perfectly valid ``stream`` ticket of their own is refused ``4403``.
    """
    viewer = await users.viewer()
    cookie = session_cookie(await login(client, viewer.email, TEST_USER_PASSWORD))
    ticket = await mint_ticket("stream", headers=viewer_headers)
    websocket = fake_websocket(
        query={"ticket": ticket},
        headers={"cookie": cookie},
        path="/api/v1/deployments/1/stream",
    )
    websocket.cookies = {REFRESH_COOKIE_NAME: cookie.split("=", 1)[1]}
    websocket.client_state = WebSocketState.CONNECTING
    websocket.url = URL("ws://test/api/v1/deployments/1/stream")

    with pytest.raises(WebSocketException) as refused:
        await run_ws_handler(stream_route_dependency(), websocket)

    assert refused.value.code == 4403
    assert websocket.accepted is True


async def wait_for_sent(websocket: FakeWebSocket, frames: int) -> None:
    """Yield to the event loop until the socket has sent ``frames`` frames.

    The reader sends its replay before it waits on the broadcast queue, so a socket that
    has sent the replayed lines is subscribed and cannot miss the terminal frame that
    follows.
    """
    for _ in range(_POLL_TURNS):
        if len(websocket.sent) >= frames:
            return
        await pause()
    raise AssertionError(f"the socket sent {len(websocket.sent)} frames, expected {frames}")


# --------------------------------------------------------------------- roles and limits


async def test_a_viewer_may_not_deploy_and_an_anonymous_caller_is_unauthorized(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    make_host: Any,
    make_deployment_target: Any,
    fake_registry: FakeAgentRegistry,
) -> None:
    """Deploying needs ``operator``: a viewer is refused ``403`` and no caller ``401``.

    Both refusals are the route's dependencies, so no deployment row is created and
    nothing reaches the host's channel.
    """
    host, _token = await make_host()
    target = await make_deployment_target(host)
    fake_registry.register(host.id)
    body = {"host_id": host.id, "target_id": int(target.id), "request_id": REQUEST_ONE}

    forbidden = await client.post("/api/v1/deployments", json=body, headers=viewer_headers)
    anonymous = await client.post("/api/v1/deployments", json=body)

    assert_error_envelope(forbidden, 403, ErrorCode.forbidden)
    assert_error_envelope(anonymous, 401, ErrorCode.unauthorized)
    assert frames_for(fake_registry, host) == []
    assert await deployment_count() == 0


async def test_the_thirty_first_deploy_in_a_minute_is_rate_limited(
    client: httpx.AsyncClient,
    operator_headers: dict[str, str],
    users: Any,
    make_host: Any,
    make_deployment_target: Any,
    fake_registry: FakeAgentRegistry,
) -> None:
    """The published host-action ceiling answers ``429`` with ``Retry-After``.

    A real deploy spends one unit of the operator's 30-per-minute host-action budget, so
    after that call the budget stands at 29. Spending the rest through the same limiter and
    key the dependency uses leaves the next deploy refused ``429 rate_limited`` with the
    wait in the ``Retry-After`` header — before any row is written and before any frame
    reaches the host.
    """
    operator = await users.operator()
    host, _token = await make_host()
    target = await make_deployment_target(host)
    fake_registry.register(host.id)
    fake_registry.script_stream(
        "deploy.run", success_frames(from_sha=COMMIT_ONE, to_sha=COMMIT_TWO)
    )
    body = {"host_id": host.id, "target_id": int(target.id), "request_id": REQUEST_ONE}

    first = await client.post("/api/v1/deployments", json=body, headers=operator_headers)
    assert first.status_code == 202, first.text
    await wait_for_status(
        client, int(first.json()["deployment_id"]), "succeeded", headers=operator_headers
    )

    limit, window = HOST_ACTION_LIMIT
    key = rate_limit_key("user", operator.id, limit, window)
    for _ in range(limit - 1):
        limiter.check(key, limit, window)

    refused = await client.post(
        "/api/v1/deployments",
        json={"host_id": host.id, "target_id": int(target.id), "request_id": REQUEST_TWO},
        headers=operator_headers,
    )

    error = assert_error_envelope(refused, 429, ErrorCode.rate_limited)
    assert refused.headers["Retry-After"] == str(error["details"]["retry_after"])
    assert error["details"]["retry_after"] >= 1
    assert await deployment_count() == 1
    assert len(frames_for(fake_registry, host)) == 1


# ------------------------------------------------------- idempotency, failure, rollback


async def test_a_repeated_request_id_returns_the_same_deployment_and_sends_no_second_frame(
    client: httpx.AsyncClient,
    operator_headers: dict[str, str],
    make_host: Any,
    make_deployment_target: Any,
    fake_registry: FakeAgentRegistry,
    outcome_gate: OutcomeGate,
) -> None:
    """A retried ``request_id`` answers the first call's deployment and restarts nothing.

    The property the idempotency key exists for (plan 0.4.2): a double-clicked or retried
    request cannot restart a service twice. The second call is made while the first run is
    still in flight and again after it finished; both answer the same ``deployment_id``,
    the row count stays at one and the host's channel carries one ``deploy.run`` frame.
    """
    host, _token = await make_host()
    target = await make_deployment_target(host)
    fake_registry.register(host.id)
    fake_registry.script_stream(
        "deploy.run", success_frames(from_sha=COMMIT_ONE, to_sha=COMMIT_TWO)
    )
    body = {"host_id": host.id, "target_id": int(target.id), "request_id": REQUEST_ONE}

    first = await client.post("/api/v1/deployments", json=body, headers=operator_headers)
    assert first.status_code == 202, first.text
    deployment_id = int(first.json()["deployment_id"])
    await outcome_gate.wait_until_reached()

    while_running = await client.post("/api/v1/deployments", json=body, headers=operator_headers)
    assert while_running.status_code == 202, while_running.text
    assert while_running.json() == {"deployment_id": deployment_id, "status": "running"}
    assert len(frames_for(fake_registry, host)) == 1
    assert await deployment_count() == 1

    outcome_gate.let_go()
    await wait_for_status(client, deployment_id, "succeeded", headers=operator_headers)

    after_finishing = await client.post("/api/v1/deployments", json=body, headers=operator_headers)
    assert after_finishing.status_code == 202, after_finishing.text
    assert after_finishing.json() == {"deployment_id": deployment_id, "status": "succeeded"}
    assert len(frames_for(fake_registry, host)) == 1
    assert await deployment_count() == 1


async def test_a_failed_restart_keeps_the_previous_commit_as_the_rollback_target(
    client: httpx.AsyncClient,
    operator_headers: dict[str, str],
    make_host: Any,
    make_deployment_target: Any,
    fake_registry: FakeAgentRegistry,
    clock: Clock,
) -> None:
    """A failing restart fails the run, records the error and leaves the last good commit.

    Plan 0.4.8: a failed deployment leaves the previous commit as the rollback target. The
    successful run before it keeps its own shas untouched, the failed run records the error
    in its excerpt so an operator can read why, and ``rollback_target`` — the answer the
    next deploy and any rollback rely on — still names the commit the last successful run
    landed on rather than the failed run's ``from_sha``.
    """
    host, _token = await make_host()
    target = await make_deployment_target(host)
    fake_registry.register(host.id)
    fake_registry.script_stream(
        "deploy.run", success_frames(from_sha=COMMIT_ONE, to_sha=COMMIT_TWO)
    )
    good = await client.post(
        "/api/v1/deployments",
        json={"host_id": host.id, "target_id": int(target.id), "request_id": REQUEST_ONE},
        headers=operator_headers,
    )
    good_id = int(good.json()["deployment_id"])
    await wait_for_status(client, good_id, "succeeded", headers=operator_headers)

    fake_registry.script_stream(
        "deploy.run",
        [
            {"line": "resetting to " + COMMIT_THREE, "stream": "stdout"},
            {
                "status": "failed",
                "from_sha": COMMIT_TWO,
                "error": "docker compose up -d --no-deps demo exited 1",
            },
        ],
    )
    clock.advance(20)
    bad = await client.post(
        "/api/v1/deployments",
        json={"host_id": host.id, "target_id": int(target.id), "request_id": REQUEST_TWO},
        headers=operator_headers,
    )
    bad_id = int(bad.json()["deployment_id"])
    failed = await wait_for_status(client, bad_id, "failed", headers=operator_headers)

    assert failed["from_sha"] == COMMIT_TWO
    assert failed["to_sha"] is None
    assert failed["output_excerpt"].splitlines()[-1] == (
        "docker compose up -d --no-deps demo exited 1"
    )
    assert failed["finished_at"] is not None

    async with db_session_module.session_scope() as session:
        assert await deployments.rollback_target(session, host.id, int(target.id)) == COMMIT_TWO

    previous = await deployment_row(good_id)
    assert previous.status == models.DeploymentStatus.succeeded.value
    assert (previous.from_sha, previous.to_sha) == (COMMIT_ONE, COMMIT_TWO)


async def test_a_rollback_is_a_new_row_and_leaves_the_deployment_it_reverses_unchanged(
    client: httpx.AsyncClient,
    operator_headers: dict[str, str],
    users: Any,
    make_host: Any,
    make_deployment_target: Any,
    fake_registry: FakeAgentRegistry,
) -> None:
    """A rollback is a new ``kind='rollback'`` row with the shas reversed — nothing rewritten.

    The record of what ran where stays append-only (plan 0.7.2): the deployment the
    rollback reverses is compared column by column before and after and is byte-identical,
    so the pair of rows is what proves the order. The new row's ``from_sha`` is the
    reversed deployment's ``to_sha``, its ``to_sha`` that deployment's ``from_sha``, and its
    derived idempotency key is ``rollback:<deployment_id>`` because plan 0.7.3 publishes the
    endpoint with no body to carry a key.
    """
    operator = await users.operator()
    host, _token = await make_host()
    target = await make_deployment_target(host)
    fake_registry.register(host.id)
    fake_registry.script_stream(
        "deploy.run", success_frames(from_sha=COMMIT_ONE, to_sha=COMMIT_TWO)
    )
    deploy = await client.post(
        "/api/v1/deployments",
        json={
            "host_id": host.id,
            "target_id": int(target.id),
            "ref": COMMIT_TWO,
            "request_id": REQUEST_ONE,
        },
        headers=operator_headers,
    )
    deployment_id = int(deploy.json()["deployment_id"])
    await wait_for_status(client, deployment_id, "succeeded", headers=operator_headers)
    before = columns_of(await deployment_row(deployment_id))

    fake_registry.script_stream(
        "deploy.rollback", success_frames(from_sha=COMMIT_TWO, to_sha=COMMIT_ONE)
    )
    response = await client.post(
        f"/api/v1/deployments/{deployment_id}/rollback", headers=operator_headers
    )

    assert response.status_code == 202, response.text
    rollback_id = int(response.json()["deployment_id"])
    assert rollback_id != deployment_id
    row = await wait_for_status(client, rollback_id, "succeeded", headers=operator_headers)

    assert row["kind"] == "rollback"
    assert row["host_id"] == host.id
    assert row["target_id"] == int(target.id)
    assert row["requested_by"] == operator.id
    assert (row["from_sha"], row["to_sha"]) == (COMMIT_TWO, COMMIT_ONE)

    assert columns_of(await deployment_row(deployment_id)) == before

    frames = frames_for(fake_registry, host)
    assert [frame.payload["op"] for frame in frames] == ["deploy.run", "deploy.rollback"]
    assert_run_frame(
        frames[1],
        op="deploy.rollback",
        target=target,
        revision=COMMIT_ONE,
        request_id=deployments.rollback_request_id(deployment_id),
    )
    run = await job_run(deployments.rollback_request_id(deployment_id))
    assert run is not None
    assert run.result == str(rollback_id)


async def test_a_rollback_is_idempotent_on_its_derived_key(
    client: httpx.AsyncClient,
    operator_headers: dict[str, str],
    make_host: Any,
    make_deployment_target: Any,
    fake_registry: FakeAgentRegistry,
) -> None:
    """Two bodyless rollback clicks on one deployment produce one rollback and one frame.

    The endpoint has no request body (plan 0.7.3), so the handler supplies the derived key
    ``rollback:<deployment_id>``; that is what makes the second click answer the rollback
    the first created instead of restarting the service again.
    """
    host, _token = await make_host()
    target = await make_deployment_target(host)
    fake_registry.register(host.id)
    fake_registry.script_stream(
        "deploy.run", success_frames(from_sha=COMMIT_ONE, to_sha=COMMIT_TWO)
    )
    deploy = await client.post(
        "/api/v1/deployments",
        json={"host_id": host.id, "target_id": int(target.id), "request_id": REQUEST_ONE},
        headers=operator_headers,
    )
    deployment_id = int(deploy.json()["deployment_id"])
    await wait_for_status(client, deployment_id, "succeeded", headers=operator_headers)

    fake_registry.script_stream(
        "deploy.rollback", success_frames(from_sha=COMMIT_TWO, to_sha=COMMIT_ONE)
    )
    first = await client.post(
        f"/api/v1/deployments/{deployment_id}/rollback", headers=operator_headers
    )
    assert first.status_code == 202, first.text
    rollback_id = int(first.json()["deployment_id"])
    await wait_for_status(client, rollback_id, "succeeded", headers=operator_headers)

    repeated = await client.post(
        f"/api/v1/deployments/{deployment_id}/rollback", headers=operator_headers
    )

    assert repeated.status_code == 202, repeated.text
    assert repeated.json() == {"deployment_id": rollback_id}
    assert await deployment_count() == 2
    assert [frame.payload["op"] for frame in frames_for(fake_registry, host)] == [
        "deploy.run",
        "deploy.rollback",
    ]


async def test_a_rollback_with_no_recorded_previous_revision_is_a_conflict(
    client: httpx.AsyncClient,
    operator_headers: dict[str, str],
    users: Any,
    make_host: Any,
    make_deployment_target: Any,
    fake_registry: FakeAgentRegistry,
    now: datetime,
) -> None:
    """Nothing to roll back to is ``409 conflict``, not a guess and not a 500.

    ``from_sha`` is unknown for a run whose agent never reported one, so a rollback of that
    run has no commit to land on. The refusal is the service's own, recorded as ``denied``
    in the audit trail, and no rollback row exists afterwards.
    """
    operator = await users.operator()
    host, _token = await make_host()
    target = await make_deployment_target(host)
    fake_registry.register(host.id)
    async with db_session_module.session_scope() as session:
        row = models.Deployment(
            host_id=host.id,
            target_id=int(target.id),
            requested_by=operator.id,
            kind=models.DeploymentKind.deploy.value,
            from_sha=None,
            to_sha=COMMIT_TWO,
            status=models.DeploymentStatus.succeeded.value,
            started_at=now - timedelta(minutes=5),
            finished_at=now - timedelta(minutes=4),
        )
        session.add(row)
        await session.flush()
        deployment_id = int(row.id)

    response = await client.post(
        f"/api/v1/deployments/{deployment_id}/rollback", headers=operator_headers
    )

    error = assert_error_envelope(response, 409, ErrorCode.conflict)
    assert error["details"] == {"deployment_id": deployment_id}
    assert frames_for(fake_registry, host) == []
    assert await deployment_count() == 1
    assert [(row.action, row.result) for row in await audit_rows(host)] == [
        ("deploy.rollback", "denied")
    ]


# ------------------------------------------------------------------- refusals before a frame

# Revisions the allowlist refuses: a shell command, a mistyped object id, a ref with a
# space, a git option, a traversal and a name that is nothing but hex of the wrong length.
INVALID_REVISIONS: tuple[str, ...] = (
    "HEAD; rm -rf /",
    "1" * 39,
    "main branch",
    "--upload-pack=evil",
    "refs/heads/../../etc",
    "0" * 41,
)


@pytest.mark.parametrize("ref", INVALID_REVISIONS)
async def test_a_revision_outside_the_allowlist_is_refused_before_any_frame(
    client: httpx.AsyncClient,
    operator_headers: dict[str, str],
    make_host: Any,
    make_deployment_target: Any,
    fake_registry: FakeAgentRegistry,
    ref: str,
) -> None:
    """An option-shaped or traversal-shaped ref never reaches the host.

    ``app.security.allowlist.validate_revision`` is the one definition of a legal
    revision, and the request contract runs it before the handler: the refusal is
    ``400 validation_error`` carrying the rule's wording and none of the rejected text, no
    deployment row exists and the host's channel is empty.
    """
    host, _token = await make_host()
    target = await make_deployment_target(host)
    fake_registry.register(host.id)

    response = await client.post(
        "/api/v1/deployments",
        json={
            "host_id": host.id,
            "target_id": int(target.id),
            "ref": ref,
            "request_id": REQUEST_ONE,
        },
        headers=operator_headers,
    )

    error = assert_error_envelope(response, 400, ErrorCode.validation_error)
    assert ref not in error["message"]
    assert frames_for(fake_registry, host) == []
    assert await deployment_count() == 0


async def test_a_target_of_another_host_is_refused_before_any_frame(
    client: httpx.AsyncClient,
    operator_headers: dict[str, str],
    make_host: Any,
    make_deployment_target: Any,
    fake_registry: FakeAgentRegistry,
) -> None:
    """A target that belongs to another host is a privilege refusal, audited as denied.

    Deploying host A's target through host B would send a frame naming a checkout the host
    was never configured with, so the service refuses ``404`` before a frame exists and
    records the attempt as ``denied`` against the host the request named.
    """
    host, _token = await make_host()
    other, _other_token = await make_host()
    target = await make_deployment_target(other)
    fake_registry.register(host.id)
    fake_registry.register(other.id)

    response = await client.post(
        "/api/v1/deployments",
        json={"host_id": host.id, "target_id": int(target.id), "request_id": REQUEST_ONE},
        headers=operator_headers,
    )

    error = assert_error_envelope(response, 404, ErrorCode.not_found)
    assert error["message"] == "deployment target does not belong to this host"
    assert error["details"] == {"target_id": int(target.id)}
    assert frames_for(fake_registry, host) == []
    assert frames_for(fake_registry, other) == []
    assert await deployment_count() == 0
    assert [(row.action, row.result) for row in await audit_rows(host)] == [
        ("deploy.run", "denied")
    ]
    assert await audit_rows(other) == []


async def test_a_deploy_to_an_offline_agent_is_recorded_as_failed_and_refused(
    client: httpx.AsyncClient,
    operator_headers: dict[str, str],
    make_host: Any,
    make_deployment_target: Any,
    fake_registry: FakeAgentRegistry,
) -> None:
    """An offline agent answers ``503 agent_offline`` and leaves no run stuck in ``running``.

    The operator sees why nothing ran — the refusal and a ``failed`` row whose excerpt says
    ``agent offline`` — rather than a request that looked accepted. No idempotency key is
    claimed (the run never started, so a retry after the agent reconnects is free to start
    a real one) and no frame was put on any channel.
    """
    host, _token = await make_host()
    target = await make_deployment_target(host)
    fake_registry.expect_offline(host.id)

    response = await client.post(
        "/api/v1/deployments",
        json={"host_id": host.id, "target_id": int(target.id), "request_id": REQUEST_ONE},
        headers=operator_headers,
    )

    error = assert_error_envelope(response, 503, ErrorCode.agent_offline)
    assert error["details"] == {"host_id": host.id, "target_id": int(target.id)}
    assert frames_for(fake_registry, host) == []
    assert await job_run(REQUEST_ONE) is None

    async with db_session_module.session_scope() as session:
        rows = (await session.execute(select(models.Deployment))).scalars().all()
    assert [row.status for row in rows] == [models.DeploymentStatus.failed.value]
    assert rows[0].output_excerpt == "agent offline"
    assert rows[0].finished_at is not None
    assert [(row.action, row.result) for row in await audit_rows(host)] == [
        ("deploy.run", "denied")
    ]


# ------------------------------------------------------------------- audit and history


async def test_every_attempt_leaves_exactly_one_audit_row(
    client: httpx.AsyncClient,
    operator_headers: dict[str, str],
    users: Any,
    make_host: Any,
    make_deployment_target: Any,
    fake_registry: FakeAgentRegistry,
    clock: Clock,
) -> None:
    """Each attempt — a deploy, a failed deploy, a rollback and a refusal — is audited once.

    Plan 0.4.3: every host action is recorded with the acting user, the host, the verb, a
    digest of its arguments, the outcome and the duration. A refusal is a row too — it is
    the evidence the gate held — and it carries a zero duration because nothing ran. The
    row never holds the request payload: only the digest and a bounded rendering.
    """
    operator = await users.operator()
    host, _token = await make_host()
    other, _other_token = await make_host()
    target = await make_deployment_target(host)
    foreign = await make_deployment_target(other)
    fake_registry.register(host.id)
    fake_registry.register(other.id)

    fake_registry.script_stream(
        "deploy.run", success_frames(from_sha=COMMIT_ONE, to_sha=COMMIT_TWO)
    )
    good = await client.post(
        "/api/v1/deployments",
        json={"host_id": host.id, "target_id": int(target.id), "request_id": REQUEST_ONE},
        headers=operator_headers,
    )
    good_id = int(good.json()["deployment_id"])
    await wait_for_status(client, good_id, "succeeded", headers=operator_headers)

    fake_registry.script_stream(
        "deploy.run",
        [{"status": "failed", "from_sha": COMMIT_TWO, "error": "restart exited 1"}],
    )
    clock.advance(10)
    bad = await client.post(
        "/api/v1/deployments",
        json={"host_id": host.id, "target_id": int(target.id), "request_id": REQUEST_TWO},
        headers=operator_headers,
    )
    await wait_for_status(
        client, int(bad.json()["deployment_id"]), "failed", headers=operator_headers
    )

    fake_registry.script_stream(
        "deploy.rollback", success_frames(from_sha=COMMIT_TWO, to_sha=COMMIT_ONE)
    )
    rollback = await client.post(
        f"/api/v1/deployments/{good_id}/rollback", headers=operator_headers
    )
    await wait_for_status(
        client, int(rollback.json()["deployment_id"]), "succeeded", headers=operator_headers
    )

    refused = await client.post(
        "/api/v1/deployments",
        json={"host_id": host.id, "target_id": int(foreign.id), "request_id": REQUEST_THREE},
        headers=operator_headers,
    )
    assert refused.status_code == 404, refused.text

    rows = await audit_rows(host)
    assert [(row.action, row.result) for row in rows] == [
        ("deploy.run", "ok"),
        ("deploy.run", "error"),
        ("deploy.rollback", "ok"),
        ("deploy.run", "denied"),
    ]
    for row in rows:
        assert row.user_id == operator.id
        assert row.host_id == host.id
        assert row.duration_ms is not None
        assert len(row.args_digest) == 64
        assert "target_id=" in row.args_summary
    assert [row.duration_ms for row in rows if row.result == "denied"] == [0]
    assert rows[1].error == "restart exited 1"
    assert rows[0].error is None
    assert rows[0].duration_ms >= 0


async def test_the_history_is_newest_first_and_honours_its_filters(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    users: Any,
    make_host: Any,
    make_deployment_target: Any,
    now: datetime,
) -> None:
    """``GET /deployments`` orders newest first and narrows by host, status and window.

    The four filters plan 0.7.3 publishes are the ones an operator needs to answer "what
    was deployed to this host, and did it work": the host, the lifecycle status and a
    ``from``/``to`` window on ``started_at``. Ordering is ``started_at DESC, id DESC``, so
    the newest run is first and two runs in the same second still read in creation order.
    """
    operator = await users.operator()
    host, _token = await make_host()
    other, _other_token = await make_host()
    target = await make_deployment_target(host)
    other_target = await make_deployment_target(other)
    plan = (
        ("oldest", host.id, int(target.id), "failed", now - timedelta(hours=3)),
        ("middle", host.id, int(target.id), "succeeded", now - timedelta(hours=2)),
        ("newest", host.id, int(target.id), "running", now - timedelta(hours=1)),
        ("other-host", other.id, int(other_target.id), "succeeded", now - timedelta(minutes=30)),
    )
    ids: dict[str, int] = {}
    async with db_session_module.session_scope() as session:
        for label, host_id, target_id, status, started_at in plan:
            row = models.Deployment(
                host_id=host_id,
                target_id=target_id,
                requested_by=operator.id,
                kind=models.DeploymentKind.deploy.value,
                from_sha=COMMIT_ONE,
                to_sha=COMMIT_TWO if status == "succeeded" else None,
                status=status,
                started_at=started_at,
                finished_at=None if status == "running" else started_at + timedelta(seconds=30),
            )
            session.add(row)
            await session.flush()
            ids[label] = int(row.id)

    def listed(response: httpx.Response) -> list[int]:
        assert response.status_code == 200, response.text
        return [row["id"] for row in response.json()]

    everything = await client.get("/api/v1/deployments", headers=viewer_headers)
    by_host = await client.get(
        "/api/v1/deployments", params={"host_id": host.id}, headers=viewer_headers
    )
    by_status = await client.get(
        "/api/v1/deployments", params={"status": "succeeded"}, headers=viewer_headers
    )
    by_window = await client.get(
        "/api/v1/deployments",
        params={
            "from": (now - timedelta(minutes=90)).isoformat(),
            "to": (now - timedelta(minutes=45)).isoformat(),
        },
        headers=viewer_headers,
    )
    combined = await client.get(
        "/api/v1/deployments",
        params={"host_id": host.id, "status": "succeeded"},
        headers=viewer_headers,
    )

    assert listed(everything) == [
        ids["other-host"],
        ids["newest"],
        ids["middle"],
        ids["oldest"],
    ]
    assert listed(by_host) == [ids["newest"], ids["middle"], ids["oldest"]]
    assert listed(by_status) == [ids["other-host"], ids["middle"]]
    assert listed(by_window) == [ids["newest"]]
    assert listed(combined) == [ids["middle"]]


async def test_the_history_exposes_bounded_shas_and_an_excerpt_without_the_targets_configuration(
    client: httpx.AsyncClient,
    operator_headers: dict[str, str],
    viewer_headers: dict[str, str],
    make_host: Any,
    make_deployment_target: Any,
    fake_registry: FakeAgentRegistry,
) -> None:
    """A history row carries the record of the run, not the host's configuration.

    The row's shas are 40-hex or null and its excerpt is bounded; the checkout path, the
    compose file and the service name stay on the target row and reach the host only in a
    ``config.sync`` frame, so none of them appears in the response an operator's browser
    reads.
    """
    host, _token = await make_host()
    target = await make_deployment_target(host)
    fake_registry.register(host.id)
    lines = ("fetching origin", "resetting to " + COMMIT_TWO, "restart succeeded")
    fake_registry.script_stream(
        "deploy.run", success_frames(from_sha=COMMIT_ONE, to_sha=COMMIT_TWO, lines=lines)
    )
    deploy = await client.post(
        "/api/v1/deployments",
        json={
            "host_id": host.id,
            "target_id": int(target.id),
            "ref": COMMIT_TWO,
            "request_id": REQUEST_ONE,
        },
        headers=operator_headers,
    )
    deployment_id = int(deploy.json()["deployment_id"])
    await wait_for_status(client, deployment_id, "succeeded", headers=operator_headers)

    response = await client.get(
        "/api/v1/deployments", params={"host_id": host.id}, headers=viewer_headers
    )

    assert response.status_code == 200, response.text
    [row] = response.json()
    assert set(row) == {
        "id",
        "host_id",
        "target_id",
        "requested_by",
        "kind",
        "from_sha",
        "to_sha",
        "status",
        "started_at",
        "finished_at",
        "output_excerpt",
    }
    assert len(row["from_sha"]) == 40
    assert len(row["to_sha"]) == 40
    assert row["output_excerpt"] == "\n".join(lines)
    assert len(row["output_excerpt"]) <= MAX_OUTPUT_EXCERPT_LENGTH
    rendered = response.text
    for configuration in (target.repo_path, target.compose_file, target.service_name):
        assert configuration is not None
        assert configuration not in rendered


async def test_a_run_that_prints_more_than_the_bound_keeps_the_tail_of_its_output(
    client: httpx.AsyncClient,
    operator_headers: dict[str, str],
    make_host: Any,
    make_deployment_target: Any,
    fake_registry: FakeAgentRegistry,
) -> None:
    """A chatty run stores a bounded *tail*, never the whole stream and never the head.

    The deployments table is read on every history page, so the run's output is kept to
    ``MAX_OUTPUT_EXCERPT_LENGTH`` characters: the last line — the one that explains a
    failure — is always there, the earliest output is dropped, and the column cannot grow
    past the bound however much a build printed.
    """
    host, _token = await make_host()
    target = await make_deployment_target(host)
    fake_registry.register(host.id)
    lines = [
        *(f"building step {step} " + "0" * 4000 for step in (1, 2, 3)),
        "restart succeeded",
    ]
    fake_registry.script_stream(
        "deploy.run", success_frames(from_sha=COMMIT_ONE, to_sha=COMMIT_TWO, lines=lines)
    )

    response = await client.post(
        "/api/v1/deployments",
        json={"host_id": host.id, "target_id": int(target.id), "request_id": REQUEST_ONE},
        headers=operator_headers,
    )
    deployment_id = int(response.json()["deployment_id"])
    row = await wait_for_status(client, deployment_id, "succeeded", headers=operator_headers)

    excerpt = row["output_excerpt"]
    assert len(excerpt) <= MAX_OUTPUT_EXCERPT_LENGTH
    assert excerpt.endswith("restart succeeded")
    assert excerpt.startswith("building step 2")
    assert "building step 1" not in excerpt
