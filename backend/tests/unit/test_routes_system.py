"""Unit tests for ``app.api.routes_system``: health, channel status, tickets and the stream.

The router publishes the four endpoints plan 0.7.3 homes in ``routes_system.py``:
``GET /api/v1/system/health`` (viewer+), ``GET /api/v1/settings/channels`` (admin+),
``POST /api/v1/stream/tickets`` and ``WS /api/v1/stream``. This suite drives the real
router, the real ``app.api.deps`` authentication, role and ticket dependencies and the real
ticket store and realtime hub over ASGI, replacing only what a request would reach a store
or the disk for: the PostgreSQL session is a fake, the health probes are replaced with
prepared answers, the dashboard directory points at ``tmp_path`` and the signing key comes
from a settings stub.

What the suite pins, and why each pin matters:

* **The five health components.** ``database``, ``influx``, ``agent_channels``, ``workers``
  and ``static_bundle`` are always present, each in its documented shape; a failing worker
  job turns ``workers.ok`` false and names the job in ``detail``, and the ``notifications``
  dispatcher job is published after the scheduled loops; a failed ``agent_channels`` channel
  sweep turns ``agent_channels.ok`` false with the fixed ``channel sweep failed`` detail
  beside the connected count, without echoing the job's error text; an influx store whose
  ping fails or whose bootstrap could not complete reports ``ok=False`` with
  ``detail="storage_unavailable"``; a database probe that reports the store unreachable is
  reported as ``database.ok = False`` in the ``200`` body of an authenticated caller, since
  this route is a report and not the readiness gate — an outage that stopped the caller's
  user row from being read fails earlier, in authentication; and no detail ever carries a
  DSN or a URL, even when the store's exception does.
* **Channel status carries no secret.** The body is exactly
  ``{email: {enabled, from}, slack: {enabled}}``; the SMTP host, username, password and the
  Slack webhook URL never appear in the raw response text.
* **The mint checks the role of the surface.** A viewer mints a ``stream`` ticket and is
  refused ``403`` for ``logs`` and ``containers``; an operator mints both parameterised
  surfaces; a parameter set the resource does not accept is ``422`` with the uniform
  envelope and mints nothing; the minted value never reaches a log record or a header.
* **The mint is limited per user.** Sixty mints a minute pass for one authenticated user,
  the sixty-first is ``429 rate_limited`` with ``Retry-After`` and adds no ticket to the
  table, a second user's mint is answered ``201``, and the limit's bucket is its own: an
  exhausted log-search allowance of the same user leaves the mint at full allowance.
* **The stream socket.** A subscribe followed by a publish delivers the hub's envelope
  unchanged (``v=1``, ``type``, ``topic``, ``seq=1``, ``data``); an inbound ``ping``
  produces no frame; malformed JSON and a message ``SubscribeMessage`` refuses leave the
  socket open and are logged as fixed text that echoes nothing the client sent; a refused
  subscribe (unknown topic, unknown host, the 50-topic cap) leaves the socket open with
  nothing applied; a missing ticket closes ``4401`` and a ticket minted for another user or
  another surface closes ``4403``; and a disconnect unregisters the subscriber.
* **A host topic is resolved against the hosts table.** The hub's known-host cache is
  memory only, so a ``host:<id>`` it has not been told about is looked up in the table
  before ``subscribe`` decides: a row found makes the topic accepted and its publishes
  reach the socket, a second subscribe naming the same host runs no second lookup, and a
  store failure during the lookup leaves the hub's ``unknown host`` refusal, the redacted
  log line and the open socket exactly as they were.

The socket is driven over the ASGI websocket protocol in the test's own event loop rather
than through ``starlette.testclient``: driving the protocol directly is the deterministic
option, because the route's tasks, the hub and the publish then share one event loop and
need no cross-thread hand-off.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import AsyncIterator, Callable, Iterator, Sequence
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

import app.settings as settings_module
from app.agent_hub import registry as hub_registry
from app.api import deps, routes_system
from app.api.deps import SEARCH_LIMIT, get_settings_dep, rate_limit_key
from app.db import session as db_session
from app.db.session import get_session
from app.influx import client as influx_client
from app.schemas.common import AppError, ErrorCode, ErrorDetail, ErrorEnvelope, new_ulid
from app.schemas.system import WorkerStatus
from app.security import jwt as jwt_module
from app.security.jwt import REFRESH_COOKIE_NAME, create_access_token, format_refresh_cookie
from app.security.passwords import hash_password
from app.security.ratelimit import TICKETS_PER_USER, Limiter
from app.security.tickets import TicketResource, params_digest, reset_tickets, tickets
from app.services import health as health_module
from app.services import ingest, realtime
from app.services import notifications as notifications_module
from app.services.notifications import NotificationHealth
from app.workers import scheduler
from app.workers.scheduler import JOB_NOTIFICATIONS, Job, Scheduler

# The dashboard user every token is minted for and the second account a ticket is minted
# for when the suite checks the "another user" refusal.
USER_ID = 7
OTHER_USER_ID = 8
SESSION_ID = 1

# One canonical 26-character ULID for `hosts.id`, one that names no known host, one log
# source id and one lower-case hex container id.
HOST_ID = "01ARZ3NDEKTSV4RRFFQ69G5FAV"
UNKNOWN_HOST_ID = "01BX5ZZKBKACTAV9WEVGEMMVRZ"
SOURCE_ID = "1"
CONTAINER_ID = "a" * 12

# Assembled at run time so no credential-shaped literal sits in this file; this is a test
# signing key, never a deployed secret.
SECRET = "unit-system" + "-secret" * 8

# The channel configuration the status route reports: the sender it echoes and the two
# credentials it must never echo.
SENDER = "alerts@fleetview.local"
SMTP_HOST = "smtp.internal"
SMTP_USERNAME = "mailer"
SMTP_PASSWORD = "unit-mailer-credential"
WEBHOOK_URL = "https://hooks.slack.invalid/services/T000/B000/unit-webhook-credential"

# The refresh secret the socket's handshake carries inside its cookie.
REFRESH_SECRET = "unit-socket" + "-secret" * 4
REFRESH_HASH = hash_password(REFRESH_SECRET)
REFRESH_COOKIE = format_refresh_cookie(SESSION_ID, REFRESH_SECRET)
LIVE_EXPIRY = datetime.now(UTC) + timedelta(days=1)

# The ticket lifetime plan 0.4.5 fixes, and the slack the suite allows around it for the
# wall clock between the request and the assertion.
TICKET_SECONDS = 60
TICKET_SLACK = timedelta(seconds=5)

# How many event-loop turns any wait in this module may take before a test fails. Every
# state these tests wait for is produced in this process, so turns of the loop — not
# seconds of the host's clock — are what a wait is bounded by: a descheduled process can
# spend an arbitrary amount of wall-clock time inside one turn while the application is
# behaving, so a bound on the clock would fail there while the application was correct. A
# turn bound still fails rather than hangs, because every turn hands control back to the
# loop: a state that can never be reached is reported after _WAIT_TURNS turns instead of
# spinning forever.
_WAIT_TURNS = 10_000

# The turns spent on a bare yield before each turn of a wait costs real time instead. The
# first turns are the common case: state produced on this loop — a subscription applied, a
# log record written, an envelope queued — is there within a turn or two, so a bare yield
# reaches it at no cost. The handshake is the exception: its dependency hashes the refresh
# secret with argon2id on a worker thread, so the accept message arrives when that thread
# finishes, however many turns the loop takes meanwhile. From _SPIN_TURNS on, each turn
# waits _TURN_DELAY, which gives such a thread up to (_WAIT_TURNS - _SPIN_TURNS) *
# _TURN_DELAY seconds of real time to answer while leaving the bound on turns.
_SPIN_TURNS = 32
_TURN_DELAY = 0.005


# --- Doubles for the session, the settings and the health probes -------------------


class _Result:
    """The result of one fake statement: ``first()`` answers the row a test prepared."""

    def __init__(self, row: object | None) -> None:
        self._row = row

    def first(self) -> object | None:
        return self._row


class _Scalars:
    """The result of one fake scalar read: ``all()`` answers the ids a test prepared."""

    def __init__(self, values: list[str]) -> None:
        self._values = values

    def all(self) -> list[str]:
        return list(self._values)


class FakeSession:
    """The request-scoped session as the routes and their dependencies use it.

    ``get`` answers the user row ``get_current_user`` loads by primary key — carrying the id
    the token asked for and the configured role — ``execute`` answers the ``(session, user)``
    join ``_socket_user`` runs for a browser socket, and
    ``scalars`` answers the ``SELECT hosts.id`` lookup the stream route runs for a
    ``host:<id>`` topic the hub's known-host cache has not been told about: the ids it
    returns are ``host_ids``, which defaults to none so a lookup finds no host row unless
    a test names one.
    """

    def __init__(
        self,
        *,
        role: str = "viewer",
        row: tuple[object, object] | None = None,
        host_ids: Sequence[str] = (),
    ) -> None:
        self.role = role
        self.row = row
        self.host_ids = list(host_ids)
        self.statements: list[object] = []
        self.lookups: list[object] = []

    async def get(self, _entity: object, ident: object) -> object:
        return SimpleNamespace(id=ident, role=self.role, is_active=True)

    async def execute(self, statement: object) -> _Result:
        self.statements.append(statement)
        return _Result(self.row)

    async def scalars(self, statement: object) -> _Scalars:
        self.lookups.append(statement)
        return _Scalars(self.host_ids)


def _socket_row(*, role: str = "viewer") -> tuple[SimpleNamespace, SimpleNamespace]:
    """Return the ``(session, user)`` row ``_socket_user`` loads for a live session."""
    return (
        SimpleNamespace(
            id=SESSION_ID,
            revoked_at=None,
            expires_at=LIVE_EXPIRY,
            refresh_hash=REFRESH_HASH,
        ),
        SimpleNamespace(id=USER_ID, role=role, is_active=True),
    )


def _settings_stub(
    *,
    email: bool = True,
    slack: bool = True,
    sender: str | None = SENDER,
) -> SimpleNamespace:
    """Return the configuration the channel route reads, carrying secrets it must not echo."""
    return SimpleNamespace(
        jwt_secret=SECRET,
        email_channel_enabled=email,
        slack_channel_enabled=slack,
        smtp_from=sender,
        smtp_host=SMTP_HOST if email else None,
        smtp_username=SMTP_USERNAME if email else None,
        smtp_password=SMTP_PASSWORD if email else None,
        slack_webhook_url=WEBHOOK_URL if slack else None,
    )


class _FakeInflux:
    """The time-series store as the health probe reaches it: ``ping`` and ``bootstrap_error``."""

    def __init__(
        self,
        *,
        reachable: bool = True,
        bootstrap_error: str | None = None,
        error: Exception | None = None,
    ) -> None:
        self.reachable = reachable
        self.bootstrap_error = bootstrap_error
        self.error = error
        self.pings = 0

    async def ping(self) -> bool:
        self.pings += 1
        if self.error is not None:
            raise self.error
        return self.reachable


class _Probes:
    """The probes ``GET /api/v1/system/health`` reads, and what each one answers."""

    def __init__(self) -> None:
        self.database_ok = True
        self.influx = _FakeInflux()
        self.connected = 3
        self.jobs: list[WorkerStatus] = [
            WorkerStatus(job="topology"),
            WorkerStatus(job="agent_channels"),
            WorkerStatus(job="influx_tasks"),
        ]
        self.notifications = NotificationHealth(
            ok=True,
            detail="email notification dispatcher running",
            last_failure_at=None,
            last_error=None,
            channels={},
        )

    def install(self, monkeypatch: pytest.MonkeyPatch, static_dir: Path) -> None:
        """Replace every probe the route reads, so no test touches a store or the disk.

        The process scheduler is replaced rather than ``scheduler.status`` itself, so
        the route still runs the module-level composition that appends the two ingest
        stages and the ``notifications`` job from the dispatcher's report.
        """

        async def _check_database() -> bool:
            return self.database_ok

        monkeypatch.setattr(db_session, "check_database", _check_database)
        monkeypatch.setattr(influx_client, "get_influx", lambda: self.influx)
        monkeypatch.setattr(hub_registry, "stats", lambda: {"connected": self.connected})
        monkeypatch.setattr(scheduler, "scheduler", _scheduler_reporting(self.jobs))
        monkeypatch.setattr(notifications_module, "health", lambda: self.notifications)
        # Healthy ingest stages, so the composed jobs list is the same whatever ran before.
        ingest.reset_ingest_state()
        # The bundle search is replaced wholesale rather than the first candidate alone,
        # so the report is deterministic whether or not the checkout holds a
        # ``frontend/dist`` build. The search lives in ``app.services.health``, the one
        # composition the route and ``GET /healthz`` share.
        monkeypatch.setattr(health_module, "bundle_candidates", lambda: (static_dir,))


def _scheduler_reporting(jobs: list[WorkerStatus]) -> Scheduler:
    """Return a process scheduler whose registered jobs report ``jobs`` verbatim."""
    return Scheduler(
        [
            Job(
                name=status.job,
                interval_seconds=30.0,
                tick=_noop_tick,
                last_run_at=status.last_run_at,
                last_error=status.last_error,
            )
            for status in jobs
        ]
    )


async def _noop_tick() -> None:
    """A tick the health route never runs: the probe reads the job records alone."""
    return None


# --- The application under test --------------------------------------------------


async def _app_error_response(_request: Request, error: AppError) -> JSONResponse:
    """Render an ``AppError`` as the uniform envelope, headers included, as ``app.main`` does."""
    rendered = error.http_response()
    return JSONResponse(
        status_code=rendered.status_code,
        content=rendered.body,
        headers=rendered.headers,
    )


async def _validation_error_response(
    _request: Request, _error: RequestValidationError
) -> JSONResponse:
    """Render a request validation failure as the uniform envelope, as ``app.main`` does."""
    return JSONResponse(
        status_code=422,
        content=ErrorEnvelope(
            error=ErrorDetail(
                code=ErrorCode.validation_error,
                message="the request failed validation",
                details={"fields": {}},
            )
        ).model_dump(mode="json"),
    )


# The fake session the current test built its app with, for the autouse ``_handshake_scope``
# fixture to yield from ``app.api.deps.session_scope``: the ticket dependency opens its own
# short session for the handshake lookup and releases it before the socket outlives it, so
# the seam it reads is the module-level ``session_scope`` and no longer the request-scoped
# ``get_session`` dependency the HTTP routes still resolve.
_handshake_session: FakeSession | None = None


def _build_app(session: FakeSession, settings: SimpleNamespace | None = None) -> FastAPI:
    """Build a FastAPI app carrying the router, both error handlers and both overrides."""
    global _handshake_session
    _handshake_session = session
    app = FastAPI()
    app.include_router(routes_system.router, prefix="/api/v1")
    app.add_exception_handler(AppError, _app_error_response)
    app.add_exception_handler(RequestValidationError, _validation_error_response)
    stub = _settings_stub() if settings is None else settings
    app.dependency_overrides[get_session] = lambda: session
    app.dependency_overrides[get_settings_dep] = lambda: stub
    return app


async def _request(
    app: FastAPI,
    method: str,
    path: str,
    *,
    payload: dict[str, object] | None = None,
    headers: dict[str, str] | None = None,
) -> httpx.Response:
    """Issue one request against the test app over ASGI, opening no socket."""
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        return await client.request(method, path, json=payload, headers=headers)


def _bearer(role: str = "viewer", *, user_id: int = USER_ID) -> dict[str, str]:
    """Return the ``Authorization`` header carrying a live access token for ``role``."""
    token, _expires_in = create_access_token(user_id=user_id, role=role)
    return {"Authorization": f"Bearer {token}"}


# --- Fixtures --------------------------------------------------------------------


@pytest.fixture(autouse=True)
def _process_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    """Bind the configuration the access-token helpers read to a stub, never the environment."""
    stub = _settings_stub()
    monkeypatch.setattr(settings_module, "get_settings", lambda: stub)
    monkeypatch.setattr(jwt_module, "get_settings", lambda: stub)


@pytest.fixture(autouse=True)
def _empty_process_state() -> Iterator[None]:
    """Empty the process-wide ticket store and realtime hub around every test."""
    reset_tickets()
    realtime.reset_hub()
    yield
    reset_tickets()
    realtime.reset_hub()


@pytest.fixture(autouse=True)
def _handshake_scope(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Point ``session_scope`` at the fake session the test built its app with.

    Two seams open a session of their own for a browser socket, because a dashboard socket
    outlives any request (plan 0.4.5): ``app.api.deps`` for the handshake lookup, released
    as soon as that lookup returns, and ``app.api.routes_system`` for the host ids lookup
    a ``host:<id>`` subscribe runs. The fake scope commits nothing and closes nothing, so
    every assertion still describes exactly what those reads saw.
    """

    global _handshake_session

    @asynccontextmanager
    async def scope() -> AsyncIterator[FakeSession]:
        assert _handshake_session is not None, "_build_app was not called for this test"
        yield _handshake_session

    monkeypatch.setattr(deps, "session_scope", scope)
    monkeypatch.setattr(routes_system, "session_scope", scope)
    yield
    _handshake_session = None


# --- OpenAPI ---------------------------------------------------------------------


def test_openapi_publishes_the_three_http_paths() -> None:
    """The router's HTTP paths appear under ``/api/v1`` in the generated schema."""
    paths = _build_app(FakeSession()).openapi()["paths"]

    assert "/api/v1/system/health" in paths
    assert "/api/v1/settings/channels" in paths
    assert "/api/v1/stream/tickets" in paths


# --- GET /api/v1/system/health ---------------------------------------------------


async def test_health_reports_every_component_for_a_viewer(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A healthy backend answers 200 with all five components in their documented shape."""
    probes = _Probes()
    probes.install(monkeypatch, tmp_path)
    app = _build_app(FakeSession())

    response = await _request(app, "GET", "/api/v1/system/health", headers=_bearer("viewer"))

    assert response.status_code == 200
    body = response.json()
    assert set(body) == {"database", "influx", "agent_channels", "workers", "static_bundle"}
    assert body["database"] == {"ok": True, "detail": None}
    assert body["influx"] == {"ok": True, "detail": None}
    assert body["agent_channels"] == {"ok": True, "detail": "3 connected"}
    assert set(body["workers"]) == {"ok", "detail", "jobs"}
    assert body["workers"]["ok"] is True
    assert body["workers"]["detail"] is None
    assert [job["job"] for job in body["workers"]["jobs"]] == [
        "topology",
        "agent_channels",
        "influx_tasks",
        ingest.JOB_INGEST_EVALUATION,
        ingest.JOB_INGEST_DISCOVERY,
        JOB_NOTIFICATIONS,
    ]
    assert body["workers"]["jobs"][-1] == {
        "job": JOB_NOTIFICATIONS,
        "last_run_at": None,
        "last_error": None,
    }
    assert body["static_bundle"] == {"ok": True, "detail": None}
    assert probes.influx.pings == 1


async def test_health_reports_the_missing_bundle_and_database_outage_without_503(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """An authenticated caller reads the probe results in the 200 body, not as a 503.

    The caller's user row was read from PostgreSQL to authenticate the request, so the
    store answered; the database probe reporting itself unreachable is a component state
    in the body and never a status code on this route.
    """
    probes = _Probes()
    probes.database_ok = False
    probes.install(monkeypatch, tmp_path / "absent")
    app = _build_app(FakeSession())

    response = await _request(app, "GET", "/api/v1/system/health", headers=_bearer("admin"))

    assert response.status_code == 200
    body = response.json()
    assert body["database"] == {"ok": False, "detail": "database unreachable"}
    assert body["static_bundle"] == {"ok": False, "detail": "dashboard bundle not found"}


async def test_health_names_the_failing_workers_and_reports_ok_false(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A job with a ``last_error`` turns the workers component false and names the job."""
    probes = _Probes()
    probes.jobs = [
        WorkerStatus(job="topology", last_run_at=None, last_error=None),
        WorkerStatus(job="retention", last_run_at=None, last_error="delete failed"),
    ]
    probes.install(monkeypatch, tmp_path)
    app = _build_app(FakeSession())

    response = await _request(app, "GET", "/api/v1/system/health", headers=_bearer("viewer"))

    assert response.status_code == 200
    workers = response.json()["workers"]
    assert workers["ok"] is False
    assert workers["detail"] == "failing jobs: retention"
    assert [job["job"] for job in workers["jobs"]] == [
        "topology",
        "retention",
        ingest.JOB_INGEST_EVALUATION,
        ingest.JOB_INGEST_DISCOVERY,
        JOB_NOTIFICATIONS,
    ]
    assert workers["jobs"][1]["last_error"] == "delete failed"


async def test_health_names_a_failing_notifications_dispatcher_in_the_workers_component(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A degraded dispatcher report turns ``workers.ok`` false and carries its sentence."""
    failed_at = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
    detail = "email dispatcher is not running; slack circuit breaker is open"
    probes = _Probes()
    probes.notifications = NotificationHealth(
        ok=False,
        detail=detail,
        last_failure_at=failed_at,
        last_error="relay refused",
        channels={},
    )
    probes.install(monkeypatch, tmp_path)
    app = _build_app(FakeSession())

    response = await _request(app, "GET", "/api/v1/system/health", headers=_bearer("viewer"))

    assert response.status_code == 200
    workers = response.json()["workers"]
    assert workers["ok"] is False
    assert workers["detail"] == f"failing jobs: {JOB_NOTIFICATIONS}"
    job = workers["jobs"][-1]
    assert job["job"] == JOB_NOTIFICATIONS
    assert job["last_error"] == detail
    assert datetime.fromisoformat(job["last_run_at"].replace("Z", "+00:00")) == failed_at


async def test_health_names_a_failing_ingest_stage_in_the_workers_component(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A savepoint failure swallowed by ingest turns ``workers.ok`` false and names the stage."""
    failed_at = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
    probes = _Probes()
    probes.install(monkeypatch, tmp_path)
    monkeypatch.setattr(
        ingest,
        "failure_report",
        lambda *, now=None: (
            ingest.StageFailure(
                job=ingest.JOB_INGEST_EVALUATION,
                last_run_at=failed_at,
                last_error="RuntimeError: rule engine exploded",
            ),
            ingest.StageFailure(job=ingest.JOB_INGEST_DISCOVERY, last_run_at=None, last_error=None),
        ),
    )
    app = _build_app(FakeSession())

    response = await _request(app, "GET", "/api/v1/system/health", headers=_bearer("viewer"))

    assert response.status_code == 200
    workers = response.json()["workers"]
    assert workers["ok"] is False
    assert workers["detail"] == f"failing jobs: {ingest.JOB_INGEST_EVALUATION}"
    jobs = {job["job"]: job for job in workers["jobs"]}
    assert jobs[ingest.JOB_INGEST_EVALUATION]["last_error"] == "RuntimeError: rule engine exploded"
    assert (
        datetime.fromisoformat(
            jobs[ingest.JOB_INGEST_EVALUATION]["last_run_at"].replace("Z", "+00:00")
        )
        == failed_at
    )
    assert jobs[ingest.JOB_INGEST_DISCOVERY]["last_error"] is None
    assert workers["jobs"][-1]["job"] == JOB_NOTIFICATIONS


async def test_health_reports_a_failed_channel_sweep_in_the_agent_channels_component(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A failed channel sweep turns ``agent_channels.ok`` false with the fixed detail.

    The component derives ``ok`` from the ``agent_channels`` scheduler job's last outcome —
    the registry's dead-channel sweep — so it can report a fault instead of standing
    permanently green. ``detail`` keeps the connected count the component publishes, adds
    the fixed sweep-failed suffix, and never echoes the job's own error text; ``workers``
    names the same failing job beside it.
    """
    probes = _Probes()
    probes.jobs = [
        WorkerStatus(job="topology", last_run_at=None, last_error=None),
        WorkerStatus(
            job=scheduler.JOB_AGENT_CHANNELS,
            last_run_at=None,
            last_error="RuntimeError: registry sweep failed",
        ),
    ]
    probes.install(monkeypatch, tmp_path)
    app = _build_app(FakeSession())

    response = await _request(app, "GET", "/api/v1/system/health", headers=_bearer("viewer"))

    assert response.status_code == 200
    body = response.json()
    assert body["agent_channels"] == {
        "ok": False,
        "detail": f"{probes.connected} connected; channel sweep failed",
    }
    assert body["workers"]["ok"] is False
    assert body["workers"]["detail"] == f"failing jobs: {scheduler.JOB_AGENT_CHANNELS}"
    assert body["workers"]["jobs"][1]["last_error"] == "RuntimeError: registry sweep failed"


@pytest.mark.parametrize(
    "influx",
    [
        pytest.param(_FakeInflux(reachable=False), id="ping-false"),
        pytest.param(
            _FakeInflux(reachable=True, bootstrap_error="rollup task creation failed"),
            id="bootstrap-incomplete",
        ),
        pytest.param(
            _FakeInflux(error=RuntimeError("cannot reach http://influx:s3cret@127.0.0.1:8086")),
            id="ping-raises",
        ),
    ],
)
async def test_health_reports_storage_degraded_without_leaking_the_target(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
    influx: _FakeInflux,
) -> None:
    """A store that is unreachable, degraded or raising is ``storage_unavailable`` and no DSN."""
    probes = _Probes()
    probes.influx = influx
    probes.install(monkeypatch, tmp_path)
    app = _build_app(FakeSession())

    with caplog.at_level(logging.WARNING, logger="app.services.health"):
        response = await _request(app, "GET", "/api/v1/system/health", headers=_bearer("viewer"))

    assert response.status_code == 200
    assert response.json()["influx"] == {"ok": False, "detail": "storage_unavailable"}
    assert response.json()["database"] == {"ok": True, "detail": None}
    assert "s3cret" not in response.text
    assert "http://influx" not in response.text
    for record in caplog.records:
        assert "s3cret" not in record.getMessage()


async def test_health_requires_a_bearer_token(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """No token is 401 in the uniform envelope, and no probe is reached."""
    probes = _Probes()
    probes.install(monkeypatch, tmp_path)
    app = _build_app(FakeSession())

    response = await _request(app, "GET", "/api/v1/system/health")

    assert response.status_code == 401
    assert response.json()["error"]["code"] == "unauthorized"
    assert probes.influx.pings == 0


# --- GET /api/v1/settings/channels -----------------------------------------------


async def test_channel_status_echoes_the_sender_and_no_credential() -> None:
    """An admin reads the two flags and the sender, and nothing else in the raw body."""
    app = _build_app(FakeSession(role="admin"))

    response = await _request(app, "GET", "/api/v1/settings/channels", headers=_bearer("admin"))

    assert response.status_code == 200
    body = response.json()
    assert set(body) == {"email", "slack"}
    assert set(body["email"]) == {"enabled", "from"}
    assert set(body["slack"]) == {"enabled"}
    assert body["email"] == {"enabled": True, "from": SENDER}
    assert body["slack"] == {"enabled": True}
    assert SMTP_PASSWORD not in response.text
    assert WEBHOOK_URL not in response.text
    assert SMTP_HOST not in response.text
    assert SMTP_USERNAME not in response.text


async def test_channel_status_reports_a_disabled_channel_without_a_sender() -> None:
    """A disabled channel still reports both members, with a null sender."""
    app = _build_app(
        FakeSession(role="admin"),
        settings=_settings_stub(email=False, slack=False, sender=None),
    )

    response = await _request(app, "GET", "/api/v1/settings/channels", headers=_bearer("admin"))

    assert response.status_code == 200
    assert response.json() == {
        "email": {"enabled": False, "from": None},
        "slack": {"enabled": False},
    }


async def test_channel_status_refuses_a_viewer_and_an_unauthenticated_caller() -> None:
    """The route is admin-only, and no token is 401."""
    app = _build_app(FakeSession(role="viewer"))

    viewer = await _request(app, "GET", "/api/v1/settings/channels", headers=_bearer("viewer"))
    anonymous = await _request(app, "GET", "/api/v1/settings/channels")

    assert viewer.status_code == 403
    assert viewer.json()["error"]["code"] == "forbidden"
    assert anonymous.status_code == 401
    assert anonymous.json()["error"]["code"] == "unauthorized"


# --- POST /api/v1/stream/tickets -------------------------------------------------


async def test_viewer_mints_a_single_use_stream_ticket_and_logs_no_value(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A viewer mints a 60-second stream ticket; the value stays out of headers and logs."""
    app = _build_app(FakeSession())
    before = datetime.now(UTC)

    with caplog.at_level(logging.DEBUG, logger="app.api.routes_system"):
        response = await _request(
            app,
            "POST",
            "/api/v1/stream/tickets",
            payload={"resource": "stream"},
            headers=_bearer("viewer"),
        )

    assert response.status_code == 201
    body = response.json()
    assert set(body) == {"ticket", "expires_at"}
    expires_at = datetime.fromisoformat(body["expires_at"])
    assert expires_at.tzinfo is not None
    assert before + timedelta(seconds=TICKET_SECONDS) - TICKET_SLACK <= expires_at
    assert expires_at <= datetime.now(UTC) + timedelta(seconds=TICKET_SECONDS) + TICKET_SLACK
    assert len(tickets) == 1
    assert all(body["ticket"] not in value for value in response.headers.values())
    assert body["ticket"] not in caplog.text
    assert any(
        "stream ticket minted: resource=stream user_id=7" in record.getMessage()
        for record in caplog.records
    )


@pytest.mark.parametrize(
    ("role", "payload", "expected_status"),
    [
        pytest.param(
            "viewer",
            {"resource": "logs", "params": {"host_id": HOST_ID, "source_id": SOURCE_ID}},
            403,
            id="viewer-logs-refused",
        ),
        pytest.param(
            "viewer",
            {
                "resource": "containers",
                "params": {"host_id": HOST_ID, "container_id": CONTAINER_ID},
            },
            403,
            id="viewer-containers-refused",
        ),
        pytest.param(
            "operator",
            {"resource": "logs", "params": {"host_id": HOST_ID, "source_id": SOURCE_ID}},
            201,
            id="operator-logs",
        ),
        pytest.param(
            "operator",
            {
                "resource": "containers",
                "params": {"host_id": HOST_ID, "container_id": CONTAINER_ID},
            },
            201,
            id="operator-containers",
        ),
    ],
)
async def test_the_mint_checks_the_role_of_the_target_surface(
    role: str, payload: dict[str, object], expected_status: int
) -> None:
    """``logs`` and ``containers`` need ``operator+``: the check is on the surface."""
    app = _build_app(FakeSession(role=role))

    response = await _request(
        app,
        "POST",
        "/api/v1/stream/tickets",
        payload=payload,
        headers=_bearer(role),
    )

    assert response.status_code == expected_status
    if expected_status == 403:
        assert response.json()["error"]["code"] == "forbidden"
        assert len(tickets) == 0
    else:
        body = response.json()
        assert set(body) == {"ticket", "expires_at"}
        assert len(tickets) == 1


async def test_an_operator_ticket_is_bound_to_the_surface_and_its_parameters() -> None:
    """An operator's logs ticket carries the canonical parameter digest the socket checks."""
    app = _build_app(FakeSession(role="operator"))

    response = await _request(
        app,
        "POST",
        "/api/v1/stream/tickets",
        payload={"resource": "logs", "params": {"host_id": HOST_ID, "source_id": "007"}},
        headers=_bearer("operator"),
    )

    assert response.status_code == 201
    consumed = await tickets.consume(
        response.json()["ticket"],
        user_id=USER_ID,
        resource=TicketResource.logs,
        params={"host_id": HOST_ID, "source_id": "7"},
    )
    assert consumed.params_digest == params_digest({"host_id": HOST_ID, "source_id": "7"})


@pytest.mark.parametrize(
    "payload",
    [
        pytest.param(
            {"resource": "stream", "params": {"host_id": HOST_ID}},
            id="stream-with-params",
        ),
        pytest.param(
            {"resource": "logs", "params": {"host_id": HOST_ID}},
            id="logs-missing-source-id",
        ),
        pytest.param(
            {"resource": "logs", "params": {"host_id": "not-a-ulid", "source_id": SOURCE_ID}},
            id="logs-malformed-host-id",
        ),
        pytest.param(
            {"resource": "containers", "params": {"host_id": HOST_ID, "container_id": "XYZ"}},
            id="containers-malformed-container-id",
        ),
        pytest.param({"resource": "terminals"}, id="unknown-resource"),
    ],
)
async def test_an_unusable_ticket_body_answers_422_and_mints_nothing(
    payload: dict[str, object],
) -> None:
    """A parameter set the resource does not accept is a 422 envelope and mints no ticket."""
    app = _build_app(FakeSession(role="operator"))

    response = await _request(
        app,
        "POST",
        "/api/v1/stream/tickets",
        payload=payload,
        headers=_bearer("operator"),
    )

    assert response.status_code == 422
    assert set(response.json()) == {"error"}
    assert response.json()["error"]["code"] == "validation_error"
    assert len(tickets) == 0


async def test_the_mint_requires_a_bearer_token() -> None:
    """No token is 401 and mints nothing."""
    app = _build_app(FakeSession())

    response = await _request(
        app,
        "POST",
        "/api/v1/stream/tickets",
        payload={"resource": "stream"},
    )

    assert response.status_code == 401
    assert response.json()["error"]["code"] == "unauthorized"
    assert len(tickets) == 0


def _frozen_clock() -> float:
    """Return one constant instant, so no bucket refills while a test runs."""
    return 1_000.0


async def _mint(app: FastAPI, headers: dict[str, str]) -> httpx.Response:
    """Post one ``stream``-resource ticket request to ``app``."""
    return await _request(
        app,
        "POST",
        "/api/v1/stream/tickets",
        payload={"resource": "stream"},
        headers=headers,
    )


def test_the_openapi_operation_documents_the_ticket_mint_limit() -> None:
    """The 429 the mint answers is in the operation, with its ``Retry-After`` header."""
    operation = _build_app(FakeSession()).openapi()["paths"]["/api/v1/stream/tickets"]["post"]

    documented = operation["responses"]["429"]
    assert documented["headers"]["Retry-After"]["schema"] == {"type": "integer"}
    assert "60 ticket mints per 60 seconds per user" in documented["description"]
    assert "Retry-After" in documented["description"]


async def test_the_sixty_first_ticket_mint_in_a_minute_is_rate_limited(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Sixty mints a minute pass per user; the sixty-first is ``429`` with ``Retry-After``.

    The dependency's limiter is replaced with one on a pinned clock — the same seam the
    search and terminal suites use on their own routers — so only the count decides the
    answer. The refused call adds no ticket to the table, and the bucket is the caller's
    own: a second user's mint is still answered ``201``.
    """
    monkeypatch.setattr(routes_system, "limiter", Limiter(clock=_frozen_clock))
    app = _build_app(FakeSession())
    allowed, window = TICKETS_PER_USER
    assert (allowed, window) == (60, timedelta(minutes=1)), "the published ticket-mint limit"

    for _ in range(allowed):
        accepted = await _mint(app, _bearer("viewer"))
        assert accepted.status_code == 201, accepted.text
    assert len(tickets) == allowed

    refused = await _mint(app, _bearer("viewer"))

    assert refused.status_code == 429
    assert refused.json()["error"]["code"] == "rate_limited"
    assert 1 <= int(refused.headers["Retry-After"]) <= int(window.total_seconds())
    assert len(tickets) == allowed, "the refused mint added a ticket"

    other = await _mint(app, _bearer("viewer", user_id=OTHER_USER_ID))
    assert other.status_code == 201, "another user's allowance is untouched"

    # The role gate runs before the limiter, so a surface the caller may not open is still
    # answered 403 on an exhausted bucket rather than being masked by the 429.
    refused_surface = await _request(
        app,
        "POST",
        "/api/v1/stream/tickets",
        payload={"resource": "logs", "params": {"host_id": HOST_ID, "source_id": SOURCE_ID}},
        headers=_bearer("viewer"),
    )
    assert refused_surface.status_code == 403


async def test_an_exhausted_search_allowance_does_not_refuse_a_ticket_mint(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The ticket-mint bucket is the caller's own, not the one log search spends.

    Both published limits are 60 a minute for one user, so the bucket's key is what keeps
    them apart: sixty searches spend the search allowance and leave the mint untouched.
    """
    limiter = Limiter(clock=_frozen_clock)
    monkeypatch.setattr(routes_system, "limiter", limiter)
    search_key = rate_limit_key("user", USER_ID, *SEARCH_LIMIT)
    for _ in range(SEARCH_LIMIT[0]):
        limiter.check(search_key, *SEARCH_LIMIT)
    with pytest.raises(AppError):
        limiter.check(search_key, *SEARCH_LIMIT)
    app = _build_app(FakeSession())

    response = await _mint(app, _bearer("viewer"))

    assert response.status_code == 201, response.text
    assert len(tickets) == 1


async def test_an_exhausted_ticket_mint_allowance_leaves_the_search_allowance_untouched(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The separation holds the other way: spent mints do not spend a search token."""
    limiter = Limiter(clock=_frozen_clock)
    monkeypatch.setattr(routes_system, "limiter", limiter)
    app = _build_app(FakeSession())

    for _ in range(TICKETS_PER_USER[0]):
        assert (await _mint(app, _bearer("viewer"))).status_code == 201
    assert (await _mint(app, _bearer("viewer"))).status_code == 429

    # The search allowance is still whole: a shared bucket would have refused the first of
    # these sixty with the limiter's ``AppError``.
    search_key = rate_limit_key("user", USER_ID, *SEARCH_LIMIT)
    for _ in range(SEARCH_LIMIT[0]):
        limiter.check(search_key, *SEARCH_LIMIT)


# --- WS /api/v1/stream, driven over the ASGI protocol ----------------------------


async def _turns_until(predicate: Callable[[], bool], *, what: str) -> None:
    """Yield event-loop turns until ``predicate`` holds, failing past the turn bound.

    The bound is turns of the event loop rather than seconds of the host's clock, because
    everything these waits observe is produced by this process: a loaded or descheduled
    host can stretch the wall clock between two turns without the application doing
    anything wrong, and a wait that gave up on the clock would fail there. Yielding a turn
    is also what lets the application's own worker threads answer — the handshake's argon2id
    verify is the one such hop these tests make — so from :data:`_SPIN_TURNS` on each turn
    waits :data:`_TURN_DELAY`. A predicate that can never hold still fails instead of
    hanging, because each turn hands control back to the loop and the turns are counted.
    """
    for turn in range(_WAIT_TURNS):
        if predicate():
            return
        await asyncio.sleep(0 if turn < _SPIN_TURNS else _TURN_DELAY)
    raise AssertionError(f"{what} was not reached within {_WAIT_TURNS} event-loop turns")


def _scope(path: str, query: str, cookie: str | None) -> dict[str, Any]:
    """Return the ASGI websocket scope one browser handshake arrives in."""
    headers = [
        (b"host", b"testserver"),
        (b"connection", b"upgrade"),
        (b"sec-websocket-version", b"13"),
    ]
    if cookie is not None:
        headers.append((b"cookie", f"{REFRESH_COOKIE_NAME}={cookie}".encode()))
    return {
        "type": "websocket",
        "asgi": {"version": "3.0", "spec_version": "2.4"},
        "http_version": "1.1",
        "scheme": "ws",
        "path": path,
        "raw_path": path.encode("ascii"),
        "root_path": "",
        "query_string": query.encode("ascii"),
        "headers": headers,
        "client": ("127.0.0.1", 50000),
        "server": ("testserver", 80),
        "subprotocols": [],
        "state": {},
        "extensions": {},
    }


class _Socket:
    """One browser socket driven over ASGI messages in the test's own event loop."""

    def __init__(
        self,
        app: FastAPI,
        *,
        query: str = "",
        cookie: str | None = REFRESH_COOKIE,
    ) -> None:
        self._app = app
        self._query = query
        self._cookie = cookie
        self._inbox: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self._outbox: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self.sent: list[dict[str, Any]] = []
        self.task: asyncio.Task[None] | None = None

    async def _receive(self) -> dict[str, Any]:
        return await self._inbox.get()

    async def _send(self, message: dict[str, Any]) -> None:
        self.sent.append(message)
        self._outbox.put_nowait(message)

    async def open(self) -> None:
        """Start the app on this socket's ASGI messages and begin the handshake."""
        self.task = asyncio.create_task(
            self._app(
                _scope("/api/v1/stream", self._query, self._cookie), self._receive, self._send
            )
        )
        self._inbox.put_nowait({"type": "websocket.connect"})

    async def next_message(self) -> dict[str, Any]:
        """Return the next ASGI message the application sent, failing if none arrives."""
        await _turns_until(
            lambda: not self._outbox.empty(), what="an ASGI message from the application"
        )
        return self._outbox.get_nowait()

    async def next_frame(self) -> dict[str, Any]:
        """Return the next JSON frame the application sent; a close frame fails the test."""
        while True:
            message = await self.next_message()
            if message["type"] == "websocket.send":
                return json.loads(message["text"])
            if message["type"] == "websocket.close":
                raise AssertionError(f"the stream closed with code {message.get('code')}")

    async def send_json(self, payload: dict[str, object]) -> None:
        """Deliver one browser frame to the application."""
        self._inbox.put_nowait({"type": "websocket.receive", "text": json.dumps(payload)})

    async def send_text(self, text: str) -> None:
        """Deliver one raw text frame to the application."""
        self._inbox.put_nowait({"type": "websocket.receive", "text": text})

    async def send_binary(self, payload: bytes) -> None:
        """Deliver one binary frame to the application, as a websocket client may."""
        self._inbox.put_nowait({"type": "websocket.receive", "bytes": payload})

    async def disconnect(self) -> None:
        """Close the browser side and wait for the handler to finish."""
        task = self.task
        if task is None:
            return
        if not task.done():
            self._inbox.put_nowait({"type": "websocket.disconnect", "code": 1000})
        await _turns_until(task.done, what="the stream handler to finish")
        # Reading the outcome raises a handler failure, as awaiting the task did, so a
        # broken handler still fails the test that drove it.
        task.result()


@asynccontextmanager
async def _connected(
    app: FastAPI,
    *,
    query: str,
    cookie: str | None = REFRESH_COOKIE,
) -> AsyncIterator[_Socket]:
    """Open one stream socket, complete the handshake and close it on exit."""
    socket = _Socket(app, query=query, cookie=cookie)
    await socket.open()
    accept = await socket.next_message()
    assert accept["type"] == "websocket.accept"
    try:
        yield socket
    finally:
        await socket.disconnect()


async def _wait_until(predicate: Callable[[], bool]) -> None:
    """Yield to the event loop until the stream state ``predicate`` names holds."""
    await _turns_until(predicate, what="the expected stream state")


async def _refusal(app: FastAPI, *, query: str, cookie: str | None = REFRESH_COOKIE) -> int:
    """Handshake once, assert the accept-then-close sequence and return the close code."""
    socket = _Socket(app, query=query, cookie=cookie)
    await socket.open()
    first = await socket.next_message()
    second = await socket.next_message()
    await socket.disconnect()

    assert [first["type"], second["type"]] == ["websocket.accept", "websocket.close"]
    assert not any(message["type"] == "websocket.send" for message in socket.sent)
    return int(second["code"])


async def _stream_ticket(
    *,
    user_id: int = USER_ID,
    role: str = "viewer",
    resource: TicketResource = TicketResource.stream,
) -> str:
    """Mint one ticket from the module-level store the socket dependency consumes."""
    ticket = await tickets.mint(user_id, resource, role=role)
    return ticket.value


def _logged(caplog: pytest.LogCaptureFixture, text: str) -> bool:
    """Whether any captured record's message contains ``text``."""
    return any(text in record.getMessage() for record in caplog.records)


async def test_stream_socket_delivers_the_hubs_envelope_after_a_subscribe() -> None:
    """A subscribe to ``fleet`` followed by a publish delivers the hub's envelope unchanged."""
    app = _build_app(FakeSession(row=_socket_row()))
    value = await _stream_ticket()
    payload = {"host_id": HOST_ID, "status": "up"}

    async with _connected(app, query=f"ticket={value}") as socket:
        await socket.send_json({"action": "subscribe", "topics": ["fleet"]})
        await _wait_until(lambda: realtime.hub.stats()["topics_total"] == 1)
        assert realtime.publish("fleet", "host.status", payload) == 1

        frame = await socket.next_frame()

    assert set(frame) == {"v", "type", "topic", "ts", "seq", "data"}
    assert frame["v"] == 1
    assert frame["type"] == "host.status"
    assert frame["topic"] == "fleet"
    assert frame["seq"] == 1
    assert frame["data"] == payload
    assert datetime.fromisoformat(frame["ts"]).tzinfo is not None
    assert realtime.hub.stats()["connections"] == 0


async def test_stream_socket_consumes_ping_and_drops_invalid_messages(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A ping sends nothing, a malformed message is logged as fixed text, and the socket lives."""
    app = _build_app(FakeSession(row=_socket_row()))
    value = await _stream_ticket()

    with caplog.at_level(logging.WARNING, logger="app.api.routes_system"):
        async with _connected(app, query=f"ticket={value}") as socket:
            await socket.send_json({"action": "subscribe", "topics": ["fleet"]})
            await _wait_until(lambda: realtime.hub.stats()["topics_total"] == 1)
            assert realtime.publish("fleet", "host.status", {"status": "up"}) == 1
            assert (await socket.next_frame())["seq"] == 1

            # The ping is consumed with no reply: the next frame on this socket is the
            # envelope published after it, carrying sequence number 2.
            await socket.send_json({"action": "ping"})
            await socket.send_json({"action": "subscribe", "topics": ["alerts"]})
            await _wait_until(lambda: realtime.hub.stats()["topics_total"] == 2)
            assert realtime.publish("fleet", "host.status", {"status": "down"}) == 1
            second = await socket.next_frame()
            assert second["seq"] == 2
            assert second["data"] == {"status": "down"}

            # Malformed JSON, an unknown action and a ping carrying topics are all refused
            # without closing the socket; the host subscribe that follows is the sync point.
            await socket.send_text("{not json")
            await socket.send_text(json.dumps({"action": "shout", "topics": ["fleet"]}))
            await socket.send_json({"action": "ping", "topics": ["fleet"]})
            realtime.hub.mark_host_known(HOST_ID)
            await socket.send_json({"action": "subscribe", "topics": [f"host:{HOST_ID}"]})
            await _wait_until(lambda: realtime.hub.stats()["topics_total"] == 3)
            assert realtime.publish("fleet", "host.status", {"status": "up"}) == 1
            third = await socket.next_frame()

            assert third["seq"] == 3
            assert socket.task is not None and not socket.task.done()

    rejected = [
        record.getMessage()
        for record in caplog.records
        if record.getMessage() == "stream message rejected: not a valid subscription message"
    ]
    assert len(rejected) == 3
    assert "{not json" not in caplog.text
    assert "shout" not in caplog.text


async def test_stream_socket_drops_a_binary_frame_and_keeps_serving(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A binary client frame is dropped like a malformed message and the socket stays open.

    ``WebSocket.receive_text`` indexes ``message["text"]``, which a binary frame does not
    carry, so reading a text frame directly would raise ``KeyError`` out of the reader task
    and close the socket with no documented close frame. The reader takes the ASGI frame
    itself and drops anything that is not text instead.
    """
    app = _build_app(FakeSession(row=_socket_row()))
    value = await _stream_ticket()

    with caplog.at_level(logging.WARNING, logger="app.api.routes_system"):
        async with _connected(app, query=f"ticket={value}") as socket:
            await socket.send_json({"action": "subscribe", "topics": ["fleet"]})
            await _wait_until(lambda: realtime.hub.stats()["topics_total"] == 1)

            await socket.send_binary(b"\x00\x01not-text")
            await _wait_until(lambda: _logged(caplog, "stream message rejected: not a text frame"))
            assert realtime.publish("fleet", "host.status", {"status": "up"}) == 1
            frame = await socket.next_frame()

            assert socket.task is not None and not socket.task.done()
            assert realtime.hub.stats()["connections"] == 1

    assert frame["seq"] == 1
    assert frame["data"] == {"status": "up"}
    assert "not-text" not in caplog.text


@pytest.mark.parametrize(
    ("topics", "expected"),
    [
        pytest.param(["not-a-topic"], "code=not_found message=unknown topic", id="unknown-topic"),
        pytest.param(
            [f"host:{UNKNOWN_HOST_ID}"],
            "code=not_found message=unknown host",
            id="unknown-host",
        ),
    ],
)
async def test_stream_socket_stays_open_when_a_subscribe_is_refused(
    caplog: pytest.LogCaptureFixture, topics: list[str], expected: str
) -> None:
    """A refused subscribe applies nothing, logs the hub's fixed wording and keeps the socket."""
    app = _build_app(FakeSession(row=_socket_row()))
    value = await _stream_ticket()

    with caplog.at_level(logging.WARNING, logger="app.api.routes_system"):
        async with _connected(app, query=f"ticket={value}") as socket:
            await socket.send_json({"action": "subscribe", "topics": topics})
            await _wait_until(lambda: _logged(caplog, f"stream subscribe refused: {expected}"))
            await socket.send_json({"action": "subscribe", "topics": ["fleet"]})
            await _wait_until(lambda: realtime.hub.stats()["topics_total"] == 1)
            assert realtime.publish("fleet", "host.status", {"status": "up"}) == 1
            frame = await socket.next_frame()

            assert socket.task is not None and not socket.task.done()

    assert frame["topic"] == "fleet"
    assert frame["seq"] == 1


@asynccontextmanager
async def _unreachable_scope() -> AsyncIterator[FakeSession]:
    """A ``session_scope`` whose store cannot be reached: entering it raises."""
    raise RuntimeError(f"connection refused for {WEBHOOK_URL}")
    yield  # pragma: no cover - unreachable: the raise above is the whole scope


async def test_stream_socket_accepts_a_host_topic_the_hosts_table_holds() -> None:
    """A host row makes ``host:<id>`` subscribable before the hub's cache has heard of it.

    The hub's known-host cache is memory only, so a host that exists in the table but has
    not reported since the process started would be refused; the stream route resolves the
    missing id against the table first and marks what it finds.
    """
    session = FakeSession(row=_socket_row(), host_ids=[HOST_ID])
    app = _build_app(session)
    value = await _stream_ticket()
    topic = f"host:{HOST_ID}"

    assert realtime.hub.unknown_host_ids([topic]) == [HOST_ID]
    async with _connected(app, query=f"ticket={value}") as socket:
        await socket.send_json({"action": "subscribe", "topics": [topic]})
        await _wait_until(lambda: realtime.hub.stats()["topics_total"] == 1)
        # The cache now answers for the host, so a message naming it again runs no second
        # lookup; the fleet topic is the sync point for the second message.
        await socket.send_json({"action": "subscribe", "topics": [topic, "fleet"]})
        await _wait_until(lambda: realtime.hub.stats()["topics_total"] == 2)
        assert realtime.publish(topic, "host.status", {"host_id": HOST_ID, "status": "up"}) == 1
        frame = await socket.next_frame()

    assert frame["topic"] == topic
    assert frame["type"] == "host.status"
    assert frame["seq"] == 1
    assert frame["data"] == {"host_id": HOST_ID, "status": "up"}
    assert len(session.lookups) == 1
    assert realtime.hub.unknown_host_ids([topic]) == []


async def test_stream_socket_refuses_a_host_topic_when_the_host_lookup_fails(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A store failure leaves the hub's refusal, the open socket and the redacted log."""
    app = _build_app(FakeSession(row=_socket_row(), host_ids=[HOST_ID]))
    monkeypatch.setattr(routes_system, "session_scope", _unreachable_scope)
    value = await _stream_ticket()
    topic = f"host:{HOST_ID}"

    with caplog.at_level(logging.WARNING, logger="app.api.routes_system"):
        async with _connected(app, query=f"ticket={value}") as socket:
            await socket.send_json({"action": "subscribe", "topics": [topic]})
            await _wait_until(
                lambda: _logged(
                    caplog, "stream subscribe refused: code=not_found message=unknown host"
                )
            )
            await socket.send_json({"action": "subscribe", "topics": ["fleet"]})
            await _wait_until(lambda: realtime.hub.stats()["topics_total"] == 1)
            assert realtime.publish("fleet", "host.status", {"status": "up"}) == 1
            frame = await socket.next_frame()

            assert socket.task is not None and not socket.task.done()

    assert frame["topic"] == "fleet"
    assert frame["seq"] == 1
    assert "stream host lookup failed: connection refused for ***" in caplog.text
    assert "unit-webhook-credential" not in caplog.text


async def test_stream_socket_refuses_a_subscribe_frame_past_the_topic_bound(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A frame naming more topics than ``MAX_TOPICS`` fails validation before any host lookup.

    ``SubscribeMessage`` bounds ``topics`` at the 50-topic connection cap, so an oversized
    frame is refused at parse time: no session is opened, no host is marked, the hub never
    walks the list and the socket stays open for the next message.
    """
    host_ids = [new_ulid() for _ in range(realtime.MAX_TOPICS + 1)]
    session = FakeSession(row=_socket_row(), host_ids=host_ids)
    app = _build_app(session)
    value = await _stream_ticket()

    with caplog.at_level(logging.WARNING, logger="app.api.routes_system"):
        async with _connected(app, query=f"ticket={value}") as socket:
            await socket.send_json(
                {"action": "subscribe", "topics": [f"host:{host_id}" for host_id in host_ids]}
            )
            await _wait_until(
                lambda: _logged(caplog, "stream message rejected: not a valid subscription message")
            )
            assert realtime.hub.stats()["topics_total"] == 0
            assert socket.task is not None and not socket.task.done()

            await socket.send_json({"action": "subscribe", "topics": ["fleet"]})
            await _wait_until(lambda: realtime.hub.stats()["topics_total"] == 1)
            assert realtime.hub.stats()["topics_total"] == 1

            assert socket.task is not None and not socket.task.done()

    assert session.lookups == []
    assert realtime.hub.stats()["topics_total"] == 0
    assert "stream subscribe refused: code=not_found message=unknown host" not in caplog.text
    for host_id in host_ids:
        assert host_id not in caplog.text


async def test_stream_socket_refuses_a_subscribe_past_the_topic_cap(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The 51st topic is refused with the hub's cap error and the held topics stay usable."""
    app = _build_app(FakeSession(role="operator", row=_socket_row(role="operator")))
    value = await _stream_ticket(role="operator")
    held = ["fleet", "alerts", *[f"deploy:{index}" for index in range(1, 49)]]

    with caplog.at_level(logging.WARNING, logger="app.api.routes_system"):
        async with _connected(app, query=f"ticket={value}") as socket:
            await socket.send_json({"action": "subscribe", "topics": held})
            await _wait_until(lambda: realtime.hub.stats()["topics_total"] == 50)

            await socket.send_json({"action": "subscribe", "topics": ["deploy:49"]})
            await _wait_until(
                lambda: _logged(
                    caplog,
                    "stream subscribe refused: code=validation_error message=topic cap exceeded",
                )
            )
            assert realtime.publish("deploy:49", "deployment.status", {"deployment_id": 49}) == 0
            assert realtime.publish("alerts", "alert.state", {"alert_id": 1}) == 1
            frame = await socket.next_frame()

    assert frame["topic"] == "alerts"
    assert frame["seq"] == 1


async def test_stream_socket_unsubscribe_stops_delivery() -> None:
    """A topic dropped with ``unsubscribe`` receives nothing more while the socket lives."""
    app = _build_app(FakeSession(row=_socket_row()))
    value = await _stream_ticket()

    async with _connected(app, query=f"ticket={value}") as socket:
        await socket.send_json({"action": "subscribe", "topics": ["fleet"]})
        await _wait_until(lambda: realtime.hub.stats()["topics_total"] == 1)
        await socket.send_json({"action": "unsubscribe", "topics": ["fleet"]})
        await _wait_until(lambda: realtime.hub.stats()["topics_total"] == 0)
        await socket.send_json({"action": "subscribe", "topics": ["alerts"]})
        await _wait_until(lambda: realtime.hub.stats()["topics_total"] == 1)

        assert realtime.publish("fleet", "host.status", {"status": "up"}) == 0
        assert realtime.publish("alerts", "alert.state", {"alert_id": 1}) == 1
        frame = await socket.next_frame()

    assert frame["topic"] == "alerts"
    assert frame["seq"] == 1


async def test_stream_socket_receives_the_hubs_logout_close() -> None:
    """A server-side close from the hub reaches the socket with its code and ends the handler."""
    app = _build_app(FakeSession(row=_socket_row()))
    value = await _stream_ticket()

    socket = _Socket(app, query=f"ticket={value}")
    await socket.open()
    assert (await socket.next_message())["type"] == "websocket.accept"
    await socket.send_json({"action": "subscribe", "topics": ["fleet"]})
    await _wait_until(lambda: realtime.hub.stats()["topics_total"] == 1)

    assert await realtime.hub.close_user(USER_ID) == 1
    close = await socket.next_message()
    await socket.disconnect()

    assert close["type"] == "websocket.close"
    assert close["code"] == realtime.CLOSE_NORMAL
    assert close["reason"] == "logout"
    assert realtime.hub.stats()["connections"] == 0


async def test_stream_socket_refuses_a_missing_ticket_with_4401() -> None:
    """A handshake without ``?ticket=`` is accepted and then closed with 4401."""
    app = _build_app(FakeSession(row=_socket_row()))

    code = await _refusal(app, query="")

    assert code == 4401


@pytest.mark.parametrize("case", ["other-user", "other-surface"])
async def test_stream_socket_refuses_a_foreign_ticket_with_4403(case: str) -> None:
    """A ticket minted for another user or another surface is closed with 4403."""
    app = _build_app(FakeSession(row=_socket_row()))
    if case == "other-user":
        value = await _stream_ticket(user_id=OTHER_USER_ID)
    else:
        ticket = await tickets.mint(
            USER_ID,
            TicketResource.logs,
            role="operator",
            params={"host_id": HOST_ID, "source_id": SOURCE_ID},
        )
        value = ticket.value

    code = await _refusal(app, query=f"ticket={value}")

    assert code == 4403


async def test_stream_socket_refuses_a_handshake_without_the_session_cookie() -> None:
    """A valid ticket with no refresh cookie is refused 4401 before the ticket is read."""
    session = FakeSession(row=_socket_row())
    app = _build_app(session)
    value = await _stream_ticket()

    code = await _refusal(app, query=f"ticket={value}", cookie=None)

    assert code == 4401
    assert session.statements == []
