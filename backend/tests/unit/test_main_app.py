"""Unit tests for ``app.main``: the app factory, handlers, middleware, health and SPA.

The application is driven over ``httpx.ASGITransport`` — no socket is opened and no
server is started — and the stores are stubbed at the module boundary, so nothing
here touches PostgreSQL, InfluxDB or the agent registry. What is asserted is what the
findings ask of the assembled app: every route module in ``app.api`` mounted under
``/api/v1``, the uniform error envelope for ``AppError``, a 429's ``Retry-After``
header, 422 validation details the login form can read, a driver ``DataError`` as a 422
that echoes nothing, 404/405 and 500 in the same envelope, ``/healthz`` answering 503
only when PostgreSQL is down, the security headers on every response with
``Cache-Control: no-store`` on the API JSON, the admin-gated schema and the absent docs
page, the SPA fallback that never shadows an API path, and the lifespan that starts and
stops everything even when a store is unavailable.
"""

from __future__ import annotations

import asyncio
import importlib
import logging
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
from _pytest.logging import LogCaptureFixture
from fastapi import FastAPI, Request
from sqlalchemy import inspect as sa_inspect
from sqlalchemy.exc import DataError
from sqlalchemy.orm import make_transient_to_detached
from sqlalchemy.orm.exc import DetachedInstanceError

from app import main as main_module
from app import static_bundle
from app.db import session as db_session
from app.db.models import User
from app.influx import client as influx_client
from app.main import (
    API_CACHE_CONTROL,
    API_PREFIX,
    APP_TITLE,
    APP_VERSION,
    DOCUMENT_CACHE_CONTROL,
    HEALTHZ_PATH,
    INDEX_DOCUMENT,
    OPENAPI_URL,
    SECURITY_HEADERS,
    create_app,
)
from app.schemas.common import AppError, ErrorCode
from app.security.ratelimit import reset_limiter
from app.services import health as health_module
from app.services import ingest, notifications, uptime
from app.services.notifications import NotificationHealth
from app.settings import Settings
from app.workers import scheduler as scheduler_module
from app.workers.scheduler import JOB_NOTIFICATIONS, Job, Scheduler

# Assembled from parts so no credential-shaped literal sits in this file; these are
# unit-test values, never deployed secrets.
_JWT_PADDING = "-unit-test-padding" * 2
_PEPPER_PADDING = "-unit-test-pepper" * 2


# ------------------------------------------------------------------------------- helpers


def _settings(**overrides: object) -> Settings:
    """Build a complete configuration from explicit keywords, never from the environment."""
    values: dict[str, object] = {
        "jwt_secret": "unit-test-jwt-secret" + _JWT_PADDING,
        "agent_token_pepper": "unit-test-pepper" + _PEPPER_PADDING,
        "database_url": "postgresql+asyncpg://fleetview:fleetview@127.0.0.1:5432/fleetview",
        "influx_url": "http://127.0.0.1:8086",
        "influx_token": "unit-test-influx-token",
        "influx_org": "fleetview",
        "public_url": "http://127.0.0.1:8000",
        "cors_origins": "",
    }
    values.update(overrides)
    return Settings(**values)  # type: ignore[arg-type]


async def _no_session() -> None:
    """Stand in for ``get_session`` so no test route opens a database session."""
    return None


@asynccontextmanager
async def _idle_session_scope() -> AsyncIterator[None]:
    """Stand in for ``db_session.session_scope`` so a lifespan test opens no connection.

    The lifespan's uptime repair is the one startup step that reads PostgreSQL through
    the process-wide engine, which is built from the environment: a lifespan test that
    let it run would connect to whatever ``FLEETVIEW_DATABASE_URL`` names and leave a
    pooled connection behind for the rest of the process. Stubbing the scope keeps the
    unit suite free of the database, as this module's docstring promises.
    """
    yield None


async def _no_reconcile(_session: object) -> int:
    """Stand in for ``uptime.reconcile_open_intervals``: nothing to repair, no store read."""
    return 0


def _app(settings: Settings | None = None) -> FastAPI:
    """Build the application with the database dependency overridden."""
    app = create_app(settings)
    app.dependency_overrides[db_session.get_session] = _no_session
    return app


def _add_probe_route(app: FastAPI, path: str, endpoint: Callable[..., Awaitable[object]]) -> None:
    """Add a probe route ahead of the SPA catch-all, which is always registered last."""
    app.add_api_route(path, endpoint, methods=["GET"])
    app.router.routes.insert(0, app.router.routes.pop())


async def _request(
    app: FastAPI,
    method: str,
    path: str,
    *,
    payload: object | None = None,
    content: str | None = None,
    headers: dict[str, str] | None = None,
    raise_app_exceptions: bool = True,
) -> httpx.Response:
    """Issue one request against ``app`` over ASGI, opening no socket."""
    transport = httpx.ASGITransport(app=app, raise_app_exceptions=raise_app_exceptions)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        return await client.request(method, path, json=payload, content=content, headers=headers)


# How many event-loop turns a wait in this module may take before a test fails. Everything
# these tests wait for is produced in this process on this loop: ``Scheduler.start`` creates
# one task per job, the task's first tick runs immediately, and the failed tick's
# ``last_error`` lands on the job record ``Scheduler.status`` reads. Turns of the loop, not
# seconds of the host's clock, are therefore what a wait is really bounded by: a loaded or
# descheduled host can spend an arbitrary amount of wall-clock time inside one turn while the
# application is behaving, so a bound on the clock would fail there while the tick was
# correct. A turn bound still fails instead of hanging, because every turn hands control back
# to the loop and the turns are counted; a state that can never be reached is reported after
# _WAIT_TURNS turns.
_WAIT_TURNS = 10_000


async def _turns_until(predicate: Callable[[], bool], *, what: str) -> None:
    """Yield event-loop turns until ``predicate`` holds, failing past the turn bound.

    The bound is turns of the event loop rather than seconds of the host's clock, because
    everything this module waits for is produced by this process: a loaded or descheduled
    host can stretch the wall clock between two turns without the application doing
    anything wrong, and a wait that gave up on the clock would fail there. A bare yield on
    each turn is all the tick needs to run and record its failure, and it is also why a
    predicate that can never hold fails instead of hanging: every turn hands control back
    to the loop and the turns are counted.
    """
    for _ in range(_WAIT_TURNS):
        if predicate():
            return
        await asyncio.sleep(0)
    raise AssertionError(f"{what} was not reached within {_WAIT_TURNS} event-loop turns")


def _error_body(response: httpx.Response) -> dict[str, object]:
    """Return the ``error`` object of the uniform envelope, asserting the outer shape."""
    body = response.json()
    assert set(body) == {"error"}
    error = body["error"]
    assert set(error) == {"code", "message", "details"}
    return error


def _registered_route_paths(app: FastAPI) -> set[str]:
    """Return every path ``app`` routes, including the ones inside included routers.

    FastAPI keeps an ``include_router`` call as one wrapper entry in ``app.routes``
    rather than copying the router's routes into the app's own list, so each wrapper is
    asked for the candidates it contributes. A WebSocket route's candidate carries its
    prefixed path on its Starlette route, which is where it is read: the OpenAPI
    document does not list WebSocket routes, so the registered routes are the check
    that a socket is mounted.
    """
    paths: set[str] = set()
    pending: list[object] = list(app.routes)
    while pending:
        route = pending.pop()
        path = getattr(route, "path", None)
        if isinstance(path, str) and path:
            paths.add(path)
        candidates = getattr(route, "effective_candidates", None)
        if callable(candidates):
            pending.extend(candidates())
        inner_path = getattr(getattr(route, "starlette_route", None), "path", None)
        if isinstance(inner_path, str) and inner_path:
            paths.add(inner_path)
    return paths


class _FakeInfluxStore:
    """The slice of ``InfluxStore`` the lifespan and the health probe use.

    ``bootstrap_error`` mirrors the store's own record of an ensure step that did not
    complete: the real store writes it and clears it on a later success, and the health
    probe reads it, so a test sets it to stand in for a failed bootstrap.
    """

    def __init__(
        self, *, ping_ok: bool = True, buckets_ok: bool = True, tasks_ok: bool = True
    ) -> None:
        self.ping_ok = ping_ok
        self.buckets_ok = buckets_ok
        self.tasks_ok = tasks_ok
        self.bootstrap_error: str | None = None
        self.bucket_calls = 0
        self.task_calls = 0
        self.close_calls = 0

    async def ping(self) -> bool:
        return self.ping_ok

    async def ensure_buckets(self) -> bool:
        self.bucket_calls += 1
        return self.buckets_ok

    async def ensure_tasks(self) -> bool:
        self.task_calls += 1
        return self.tasks_ok

    async def close(self) -> None:
        self.close_calls += 1


@pytest.fixture(autouse=True)
def _reset_process_state() -> Iterator[None]:
    """Isolate the process-global state these tests touch, for the tests that follow.

    ``reset_limiter`` keeps one test's attempts from exhausting another's bucket. The
    log-record factory is snapshotted because the lifespan installs the redaction factory
    process-wide and never uninstalls it or the delegate beside it: the chain is acyclic —
    each install builds its own closure over the delegate it found — so a later test that
    wraps the installed factory does not recurse, and without the restore it would start
    from a redacting factory instead of the interpreter's own. The conftest
    ``reset_singletons`` fixture puts the interpreter's factory back around every test as
    well.
    """
    reset_limiter()
    factory = logging.getLogRecordFactory()
    try:
        yield
    finally:
        logging.setLogRecordFactory(factory)
        reset_limiter()


@pytest.fixture
def idle_scheduler(monkeypatch: pytest.MonkeyPatch) -> Scheduler:
    """Replace the process-wide scheduler with one holding no real jobs."""
    replacement = Scheduler([])
    monkeypatch.setattr(scheduler_module, "scheduler", replacement)
    return replacement


def _dispatcher_report(
    *,
    ok: bool = True,
    detail: str = "email notification dispatcher running",
    last_failure_at: datetime | None = None,
) -> NotificationHealth:
    """Return the report ``notifications.health()`` builds, without reading process settings."""
    return NotificationHealth(
        ok=ok,
        detail=detail,
        last_failure_at=last_failure_at,
        last_error=None if last_failure_at is None else "simulated delivery failure",
        channels={},
    )


@pytest.fixture(autouse=True)
def _healthy_notifications(monkeypatch: pytest.MonkeyPatch) -> None:
    """Answer the notification dispatcher probe healthy so no test reads ``FLEETVIEW_*``.

    Every ``/healthz`` request reaches ``app.services.notifications.health()`` through
    ``app.workers.scheduler.status()``, and the real probe reads the process
    configuration, which this unit suite has none of. A test that needs a degraded
    dispatcher replaces ``notifications.health`` with its own report.
    """
    monkeypatch.setattr(notifications, "health", lambda: _dispatcher_report())


@pytest.fixture(autouse=True)
def _healthy_ingest_stages() -> Iterator[None]:
    """Start and end every test with no ingest stage failure, so ``/healthz`` lists them healthy.

    ``app.workers.scheduler.status()`` composes both ingest stages from the module state
    ``app.services.ingest.failure_report`` reads, and the ``/healthz`` tests below assert
    the exact jobs list an answer carries.
    """
    ingest.reset_ingest_state()
    yield
    ingest.reset_ingest_state()


@pytest.fixture
def bundle(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A built dashboard in a temporary directory, standing in for ``/app/static``.

    ``STATIC_DIR`` is the first candidate the SPA searches, so pointing it at a real
    directory keeps the test independent of whether the checkout holds a ``frontend/dist``
    build of its own.
    """
    root = tmp_path / "static"
    (root / "assets").mkdir(parents=True)
    (root / INDEX_DOCUMENT).write_text("<!doctype html><title>Fleetview</title>", encoding="utf-8")
    (root / "assets" / "index-abc123.js").write_text("console.log('fleetview');", encoding="utf-8")
    (root / "favicon.ico").write_bytes(b"icon-bytes")
    (tmp_path / "secret.txt").write_text("outside-the-bundle", encoding="utf-8")
    monkeypatch.setattr(health_module, "STATIC_DIR", root)
    return root


@pytest.fixture
def influx(monkeypatch: pytest.MonkeyPatch) -> _FakeInfluxStore:
    """Stub ``get_influx`` with a store whose ``ping`` answers ``True``."""
    store = _FakeInfluxStore()
    monkeypatch.setattr(influx_client, "get_influx", lambda: store)
    return store


# -------------------------------------------------------------------- the factory


def test_create_app_declares_the_title_version_and_docs_urls() -> None:
    app = create_app()

    assert app.title == APP_TITLE == "Fleetview"
    assert app.version == APP_VERSION
    assert app.docs_url is None
    assert app.openapi_url is None
    assert app.redoc_url is None
    assert OPENAPI_URL in _registered_route_paths(app)


def test_openapi_lists_the_baseline_surfaces_under_the_versioned_prefix() -> None:
    paths = set(create_app().openapi()["paths"])

    assert {
        "/api/v1/auth/login",
        "/api/v1/users",
        "/api/v1/hosts",
        "/api/v1/hosts/{id}/metrics",
        "/api/v1/services",
        "/api/v1/deployments",
        "/api/v1/hosts/{id}/deployment-targets",
        "/api/v1/deployments/{id}/rollback",
    } <= paths
    assert all(path.startswith("/api/v1/") for path in paths)
    assert "/{full_path}" not in paths
    assert HEALTHZ_PATH not in paths


def test_every_route_module_the_api_package_publishes_is_mounted() -> None:
    # Derived from the route modules present under app/api, so a module added later is
    # covered here without editing the expectation.
    stems = sorted(p.stem for p in (Path(main_module.__file__).parent / "api").glob("routes_*.py"))
    assert {
        "routes_auth",
        "routes_users",
        "routes_hosts",
        "routes_metrics",
        "routes_services",
        "routes_deployments",
    } <= set(stems)

    registered = _registered_route_paths(create_app())
    for stem in stems:
        module = importlib.import_module(f"app.api.{stem}")
        declared = {
            API_PREFIX + route.path
            for route in module.router.routes
            if getattr(route, "path", None)
        }
        assert declared, f"app.api.{stem} declares no route"
        unmounted = sorted(declared - registered)
        assert not unmounted, f"app.api.{stem} declares paths the app does not route: {unmounted}"


def test_the_deployment_progress_socket_is_registered_under_the_versioned_prefix() -> None:
    app = create_app()

    # FastAPI nests an included router's routes, so the socket is resolved by its
    # endpoint name rather than looked for in the app's top-level route list.
    assert app.url_path_for("stream_deployment", id=7) == "/api/v1/deployments/7/stream"


# --------------------------------------------------------------- the error contract


async def test_an_unauthenticated_request_answers_401_in_the_uniform_envelope() -> None:
    response = await _request(_app(), "GET", "/api/v1/deployments")

    assert response.status_code == 401
    error = _error_body(response)
    assert error["code"] == "unauthorized"
    assert isinstance(error["message"], str) and error["message"]
    assert error["details"] == {}


async def test_an_app_error_rate_limit_answers_429_with_retry_after_and_the_envelope() -> None:
    app = create_app()

    async def throttled() -> None:
        raise AppError(
            code=ErrorCode.rate_limited,
            message="rate limit exceeded: 5 requests per 60s",
            status_code=429,
            details={"retry_after": 17},
        )

    _add_probe_route(app, "/__probe__/throttled", throttled)

    response = await _request(app, "GET", "/__probe__/throttled")

    assert response.status_code == 429
    assert response.headers["retry-after"] == "17"
    assert response.json() == {
        "error": {
            "code": "rate_limited",
            "message": "rate limit exceeded: 5 requests per 60s",
            "details": {"retry_after": 17},
        }
    }


async def test_an_app_error_without_retry_after_sets_no_retry_after_header() -> None:
    app = create_app()

    async def missing() -> None:
        raise AppError(code=ErrorCode.not_found, message="no such host", status_code=404)

    _add_probe_route(app, "/__probe__/missing", missing)

    response = await _request(app, "GET", "/__probe__/missing")

    assert response.status_code == 404
    assert "retry-after" not in response.headers
    error = _error_body(response)
    assert error["code"] == "not_found"
    assert error["message"] == "no such host"


async def test_login_without_a_password_answers_422_naming_the_field_and_echoing_nothing() -> None:
    response = await _request(
        _app(), "POST", "/api/v1/auth/login", payload={"email": "ops@example.com"}
    )

    assert response.status_code == 422
    error = _error_body(response)
    assert error["code"] == "validation_error"
    details = error["details"]
    assert isinstance(details, dict)
    assert set(details) == {"fields"}
    assert set(details["fields"]) == {"password"}
    assert "required" in details["fields"]["password"].lower()
    assert "ops@example.com" not in response.text


async def test_login_with_a_bad_address_and_a_password_echoes_neither() -> None:
    sent_password = "correct-horse-battery"

    response = await _request(
        _app(),
        "POST",
        "/api/v1/auth/login",
        payload={"email": "not-an-address", "password": sent_password},
    )

    assert response.status_code == 422
    error = _error_body(response)
    assert error["code"] == "validation_error"
    assert set(error["details"]["fields"]) == {"email"}
    assert "not-an-address" not in response.text
    assert sent_password not in response.text


async def test_a_body_that_is_not_json_is_reported_under_the_body_key() -> None:
    response = await _request(
        _app(),
        "POST",
        "/api/v1/auth/login",
        content="{not json",
        headers={"content-type": "application/json"},
    )

    assert response.status_code == 422
    error = _error_body(response)
    assert error["code"] == "validation_error"
    assert set(error["details"]["fields"]) == {"body"}


async def test_the_api_schema_requires_an_admin_and_no_interactive_docs_page_is_served() -> None:
    app = _app()

    schema = await _request(app, "GET", OPENAPI_URL)
    docs = await _request(app, "GET", "/api/docs")

    assert schema.status_code == 401
    assert _error_body(schema)["code"] == "unauthorized"
    assert docs.status_code == 404
    assert _error_body(docs)["code"] == "not_found"


async def test_an_unknown_path_answers_the_not_found_envelope() -> None:
    response = await _request(_app(), "GET", "/api/v1/does-not-exist")

    assert response.status_code == 404
    error = _error_body(response)
    assert error["code"] == "not_found"
    assert error["details"] == {}


async def test_a_wrong_method_answers_the_not_found_envelope_and_keeps_allow() -> None:
    response = await _request(_app(), "POST", HEALTHZ_PATH)

    assert response.status_code == 405
    error = _error_body(response)
    assert error["code"] == "not_found"
    assert "method" in str(error["message"]).lower()
    assert "GET" in response.headers["allow"]


async def test_an_unhandled_exception_answers_the_internal_error_envelope() -> None:
    app = create_app()

    async def explode() -> None:
        raise RuntimeError(f"could not reach {_JWT_PADDING} postgresql+asyncpg://u:pw@db/x")

    _add_probe_route(app, "/__probe__/explode", explode)

    response = await _request(app, "GET", "/__probe__/explode", raise_app_exceptions=False)

    assert response.status_code == 500
    error = _error_body(response)
    assert error["code"] == "internal_error"
    assert error["message"] == "an unexpected error occurred"
    assert error["details"] == {}
    assert "RuntimeError" not in response.text
    assert "postgresql" not in response.text
    assert "Traceback" not in response.text


async def test_a_driver_data_error_answers_422_without_echoing_the_value_or_the_sql(
    caplog: LogCaptureFixture,
) -> None:
    app = create_app()

    async def unstorable() -> None:
        raise DataError(
            "INSERT INTO hosts (id, labels) VALUES ($1, $2)",
            {"labels": "a\x00b"},
            Exception('invalid byte sequence for encoding "UTF8": 0x00'),
        )

    _add_probe_route(app, "/__probe__/unstorable", unstorable)

    with caplog.at_level(logging.WARNING, logger="app.main"):
        response = await _request(app, "GET", "/__probe__/unstorable", raise_app_exceptions=False)

    assert response.status_code == 422
    error = _error_body(response)
    assert error["code"] == "validation_error"
    assert error["details"] == {}
    assert "INSERT INTO" not in response.text
    assert "invalid byte sequence" not in response.text
    assert "\x00" not in response.text
    assert "\\u0000" not in response.text
    assert "Traceback" not in response.text

    records = [record for record in caplog.records if record.name == "app.main"]
    assert len(records) == 1
    record = records[0]
    assert record.levelno == logging.WARNING
    assert "DataError" in record.getMessage()
    assert "/__probe__/unstorable" in record.getMessage()
    assert "INSERT INTO" not in record.getMessage()
    assert "invalid byte sequence" not in record.getMessage()
    assert "\x00" not in record.getMessage()
    assert "\\u0000" not in record.getMessage()


# ----------------------------------------------------------------------------- /healthz


async def test_healthz_answers_503_when_postgres_is_unreachable(
    monkeypatch: pytest.MonkeyPatch,
    influx: _FakeInfluxStore,
    idle_scheduler: Scheduler,
    tmp_path: Path,
) -> None:
    async def unreachable() -> bool:
        return False

    monkeypatch.setattr(db_session, "check_database", unreachable)
    # Point the bundle search at a directory that does not exist, so the bundle report is
    # the same whether or not the checkout holds a frontend/dist build.
    monkeypatch.setattr(health_module, "bundle_candidates", lambda: (tmp_path / "absent",))
    influx.ping_ok = False

    response = await _request(_app(), "GET", HEALTHZ_PATH)

    assert response.status_code == 503
    body = response.json()
    assert set(body) == {"database", "influx", "agent_channels", "workers", "static_bundle"}
    assert body["database"]["ok"] is False
    assert body["influx"] == {"ok": False, "detail": "storage_unavailable"}
    assert body["agent_channels"]["ok"] is True
    assert body["workers"]["ok"] is True
    # ``/healthz`` is unauthenticated, so it carries the workers component's verdict and
    # not the per-job list whose ``last_error`` is driver text: the authenticated
    # ``GET /api/v1/system/health`` is where ``jobs`` is published.
    assert body["workers"]["jobs"] == []
    assert body["static_bundle"]["ok"] is False


async def test_healthz_answers_200_when_only_storage_is_degraded(
    monkeypatch: pytest.MonkeyPatch, influx: _FakeInfluxStore, idle_scheduler: Scheduler
) -> None:
    async def reachable() -> bool:
        return True

    monkeypatch.setattr(db_session, "check_database", reachable)
    influx.ping_ok = False

    response = await _request(_app(), "GET", HEALTHZ_PATH)

    assert response.status_code == 200
    body = response.json()
    assert body["database"]["ok"] is True
    assert body["influx"] == {"ok": False, "detail": "storage_unavailable"}


async def test_healthz_reports_a_failed_influx_bootstrap_as_degraded_storage(
    monkeypatch: pytest.MonkeyPatch, influx: _FakeInfluxStore, idle_scheduler: Scheduler
) -> None:
    async def reachable() -> bool:
        return True

    monkeypatch.setattr(db_session, "check_database", reachable)
    # The server answers a ping, but the bootstrap could not ensure the buckets or the
    # rollup tasks: plan 0.7.4 marks storage degraded, and the store's recorded reason
    # must not reach the body.
    influx.bootstrap_error = "InfluxDB bucket bootstrap failed: 401 unauthorized"

    response = await _request(_app(), "GET", HEALTHZ_PATH)

    assert response.status_code == 200
    body = response.json()
    assert body["database"]["ok"] is True
    assert body["influx"] == {"ok": False, "detail": "storage_unavailable"}
    assert "unauthorized" not in response.text


async def test_healthz_reports_agent_channels_without_the_connected_count_and_the_bundle(
    monkeypatch: pytest.MonkeyPatch,
    influx: _FakeInfluxStore,
    idle_scheduler: Scheduler,
    bundle: Path,
) -> None:
    """The probe reports the channel component's verdict and withholds its count.

    ``/healthz`` needs no sign-in, so the number of live agent control channels stays off
    it; the authenticated ``GET /api/v1/system/health`` is where the count is published.
    """

    async def reachable() -> bool:
        return True

    monkeypatch.setattr(db_session, "check_database", reachable)
    monkeypatch.setattr(
        main_module.hub_registry, "stats", lambda: {"connected": 3, "pending_requests": 0}
    )

    response = await _request(_app(), "GET", HEALTHZ_PATH)

    body = response.json()
    assert response.status_code == 200
    assert body["agent_channels"] == {"ok": True, "detail": None}
    assert "connected" not in response.text
    assert body["static_bundle"] == {"ok": True, "detail": None}


async def test_healthz_surfaces_a_failing_job_and_never_raises(
    monkeypatch: pytest.MonkeyPatch, influx: _FakeInfluxStore, idle_scheduler: Scheduler
) -> None:
    async def reachable() -> bool:
        return True

    async def broken() -> None:
        raise RuntimeError("topology refresh failed")

    monkeypatch.setattr(db_session, "check_database", reachable)
    idle_scheduler.register(Job(name="topology", interval_seconds=0.01, tick=broken))
    await idle_scheduler.start()
    try:
        await _turns_until(
            lambda: idle_scheduler.status()[0].last_error is not None,
            what="the failing tick to reach the scheduler's job record",
        )
    finally:
        await idle_scheduler.stop()

    response = await _request(_app(), "GET", HEALTHZ_PATH)

    assert response.status_code == 200
    workers = response.json()["workers"]
    assert workers["ok"] is False
    # The failing job is named in the component's detail, and its error text — driver
    # text that can carry a DSN, a table name or a path — stays off this unauthenticated
    # surface with the per-job list.
    assert workers["detail"] == "failing jobs: topology"
    assert workers["jobs"] == []
    assert "topology refresh failed" not in response.text


async def test_healthz_surfaces_a_degraded_notifications_dispatcher(
    monkeypatch: pytest.MonkeyPatch, influx: _FakeInfluxStore, idle_scheduler: Scheduler
) -> None:
    """A dispatcher that is not running marks ``workers`` false with its own sentence."""
    failed_at = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
    detail = "email dispatcher is not running"

    async def reachable() -> bool:
        return True

    monkeypatch.setattr(db_session, "check_database", reachable)
    monkeypatch.setattr(
        notifications,
        "health",
        lambda: _dispatcher_report(ok=False, detail=detail, last_failure_at=failed_at),
    )

    response = await _request(_app(), "GET", HEALTHZ_PATH)

    assert response.status_code == 200
    workers = response.json()["workers"]
    assert workers["ok"] is False
    assert workers["detail"] == f"failing jobs: {JOB_NOTIFICATIONS}"
    # The unauthenticated probe names the failing job and withholds its sentence: the
    # per-job list, with ``last_error`` and the failure time, belongs to the signed-in
    # ``GET /api/v1/system/health``.
    assert workers["jobs"] == []
    assert detail not in response.text


async def test_healthz_never_carries_a_credential_in_any_detail(
    monkeypatch: pytest.MonkeyPatch, idle_scheduler: Scheduler
) -> None:
    class _ExplodingStore:
        async def ping(self) -> bool:
            raise RuntimeError("postgresql+asyncpg://fleetview:hunter2@127.0.0.1:5432/fleetview")

    async def unreachable() -> bool:
        return False

    monkeypatch.setattr(db_session, "check_database", unreachable)
    monkeypatch.setattr(influx_client, "get_influx", lambda: _ExplodingStore())

    response = await _request(_app(), "GET", HEALTHZ_PATH)

    assert response.status_code == 503
    assert "hunter2" not in response.text
    assert response.json()["influx"] == {"ok": False, "detail": "storage_unavailable"}


# -------------------------------------------------------------------------- middleware


async def test_security_headers_are_on_every_response_and_no_store_on_api_json(
    bundle: Path,
    monkeypatch: pytest.MonkeyPatch,
    idle_scheduler: Scheduler,
    influx: _FakeInfluxStore,
) -> None:
    # Both probes are stubbed so the /healthz request opens no real PostgreSQL
    # connection and no aiohttp session of its own.
    async def reachable() -> bool:
        return True

    monkeypatch.setattr(db_session, "check_database", reachable)
    app = _app()

    document = await _request(app, "GET", "/")
    health = await _request(app, "GET", HEALTHZ_PATH)

    assert document.status_code == 200
    assert health.status_code == 200
    assert "default-src 'self'" in document.headers["content-security-policy"]
    assert "connect-src 'self' ws: wss:" in document.headers["content-security-policy"]
    assert "style-src 'self' 'unsafe-inline'" in document.headers["content-security-policy"]
    assert document.headers["x-content-type-options"] == "nosniff"
    assert document.headers["referrer-policy"] == "no-referrer"
    assert document.headers["x-frame-options"] == "DENY"
    assert document.headers["cache-control"] == DOCUMENT_CACHE_CONTROL
    for name, value in SECURITY_HEADERS:
        assert health.headers[name.lower()] == value, name
    assert health.headers["cache-control"] == API_CACHE_CONTROL == "no-store"


async def test_responses_carry_a_request_id_and_the_access_log_omits_the_query_string(
    caplog: LogCaptureFixture, idle_scheduler: Scheduler
) -> None:
    app = create_app()

    async def whoami(request: Request) -> dict[str, bool]:
        request.state.user = SimpleNamespace(id=7)
        return {"ok": True}

    _add_probe_route(app, "/__probe__/whoami", whoami)

    with caplog.at_level(logging.INFO, logger="app.main"):
        response = await _request(app, "GET", "/__probe__/whoami?ticket=SECRET-TICKET-VALUE")

    assert response.status_code == 200
    request_id = response.headers["x-request-id"]
    assert len(request_id) == 26
    assert "SECRET-TICKET-VALUE" not in caplog.text
    access = [
        record
        for record in caplog.records
        if record.name == "app.main" and record.getMessage().startswith("GET ")
    ]
    assert len(access) == 1
    line = access[0]
    assert "/__probe__/whoami" in line.getMessage()
    assert "-> 200" in line.getMessage()
    assert "request_id=" + request_id in line.getMessage()
    assert "principal=7" in line.getMessage()
    assert line.principal_id == "7"
    assert line.latency_ms >= 0.0


def _detached_user(user_id: int) -> User:
    """Return a mapped user row in the state ``request.state.user`` is left in on an error.

    ``make_transient_to_detached`` gives the object the identity key SQLAlchemy assigns a
    loaded row, and expiring its ``id`` attribute reproduces what the session dependency's
    rollback does on the error path: the attribute is gone, the row is detached, and
    reading ``user.id`` raises ``DetachedInstanceError``. The identity stays readable,
    which is what the access log has to use.
    """
    user = User(
        id=user_id,
        email="detached@fleetview.test",
        password_hash="not-a-password-digest",
        role="operator",
        is_active=True,
    )
    make_transient_to_detached(user)
    sa_inspect(user)._expire_attributes(user.__dict__, ["id"])
    return user


async def test_the_access_log_reads_a_detached_user_whose_attributes_expired(
    caplog: LogCaptureFixture, idle_scheduler: Scheduler
) -> None:
    """A failed authenticated request still answers and logs its access line.

    Every authenticated error path rolls the request's session back, which expires and
    detaches the ``users`` row ``app.api.deps.get_current_user`` stashed on
    ``request.state.user``. Reading ``user.id`` in the access log then raised
    ``DetachedInstanceError`` inside the middleware's ``finally``, after the response had
    already been sent: a live uvicorn turned each 503/422/404 of an authenticated caller
    into an ASGI error and lost the access line. The id comes from the identity the row
    already carries, so it needs no session.
    """
    app = create_app()
    user = _detached_user(7)
    with pytest.raises(DetachedInstanceError):
        _ = user.id
    assert main_module._principal_id({"state": {"user": user}}) == "7"

    async def denied(request: Request) -> None:
        request.state.user = user
        raise AppError(code=ErrorCode.agent_offline, message="agent offline", status_code=503)

    _add_probe_route(app, "/__probe__/denied", denied)

    with caplog.at_level(logging.INFO, logger="app.main"):
        response = await _request(app, "GET", "/__probe__/denied")

    assert response.status_code == 503
    assert _error_body(response)["code"] == "agent_offline"
    lines = [
        record
        for record in caplog.records
        if record.name == "app.main" and "-> 503" in record.getMessage()
    ]
    assert len(lines) == 1
    assert lines[0].principal_id == "7"


async def test_cors_preflight_is_answered_for_a_configured_origin() -> None:
    app = _app(_settings(cors_origins="https://dash.example"))

    response = await _request(
        app,
        "OPTIONS",
        "/api/v1/deployments",
        headers={
            "Origin": "https://dash.example",
            "Access-Control-Request-Method": "GET",
            "Access-Control-Request-Headers": "authorization",
        },
    )

    assert response.status_code == 200
    assert response.headers["access-control-allow-origin"] == "https://dash.example"
    assert response.headers["access-control-allow-credentials"] == "true"
    assert "GET" in response.headers["access-control-allow-methods"]


async def test_a_real_request_carries_the_cors_origin_header_and_a_refusal_keeps_it() -> None:
    app = _app(_settings(cors_origins="https://dash.example"))

    response = await _request(
        app, "GET", "/api/v1/deployments", headers={"Origin": "https://dash.example"}
    )

    assert response.status_code == 401
    assert response.headers["access-control-allow-origin"] == "https://dash.example"


async def test_no_cors_behaviour_without_configured_origins() -> None:
    app = _app(_settings(cors_origins=""))

    preflight = await _request(
        app,
        "OPTIONS",
        "/api/v1/deployments",
        headers={
            "Origin": "https://dash.example",
            "Access-Control-Request-Method": "GET",
        },
    )
    simple = await _request(
        app, "GET", "/api/v1/deployments", headers={"Origin": "https://dash.example"}
    )

    assert "access-control-allow-origin" not in preflight.headers
    assert "access-control-allow-origin" not in simple.headers


# -------------------------------------------------------------------------------- SPA


async def test_the_spa_serves_the_document_for_client_side_routes(bundle: Path) -> None:
    app = _app()

    for path in (
        "/",
        "/fleet",
        "/hosts/01JQ8Z6T9K4M2X5V7B1C3D5E7H",
        "/alerts",
        "/topology",
        "/uptime",
        "/settings/nested/path",
    ):
        response = await _request(app, "GET", path)

        assert response.status_code == 200, path
        assert "<title>Fleetview</title>" in response.text
        assert response.headers["cache-control"] == "no-cache"


async def test_the_spa_serves_a_real_file_and_caches_hashed_assets_long(bundle: Path) -> None:
    app = _app()

    script = await _request(app, "GET", "/assets/index-abc123.js")
    icon = await _request(app, "GET", "/favicon.ico")

    assert script.status_code == 200
    assert script.text == "console.log('fleetview');"
    assert script.headers["cache-control"] == "public, max-age=31536000, immutable"
    assert icon.status_code == 200
    assert icon.headers["cache-control"] == "no-cache"


@pytest.mark.parametrize(
    "path",
    [
        pytest.param("/", id="root"),
        pytest.param("/login", id="login"),
        pytest.param("/alerts", id="alerts"),
        pytest.param("/hosts/01JQ8Z6T9K4M2X5V7B1C3D5E7H", id="host-detail"),
    ],
)
async def test_a_head_request_to_a_client_route_reports_what_get_returns(
    bundle: Path, path: str
) -> None:
    """``curl -sI`` on a client-side route reports the document a browser would receive.

    A HEAD answer carries the status, content type, cache policy and content length of the
    matching GET with an empty body; a GET-only catch-all answered 405 instead.
    """
    app = _app()

    document = await _request(app, "GET", path)
    head = await _request(app, "HEAD", path)

    assert head.status_code == document.status_code == 200
    assert head.content == b""
    for header in ("content-type", "cache-control", "content-length"):
        assert head.headers[header] == document.headers[header], header


async def test_a_head_request_to_a_hashed_asset_carries_the_immutable_cache_control(
    bundle: Path,
) -> None:
    """A real bundle file answers HEAD with its own cache policy and no body."""
    app = _app()

    script = await _request(app, "GET", "/assets/index-abc123.js")
    head = await _request(app, "HEAD", "/assets/index-abc123.js")

    assert head.status_code == 200
    assert head.content == b""
    assert head.headers["cache-control"] == "public, max-age=31536000, immutable"
    assert head.headers["content-length"] == script.headers["content-length"]


async def test_the_spa_never_shadows_an_api_path_even_with_a_bundle(bundle: Path) -> None:
    app = _app()

    response = await _request(app, "GET", "/api/v1/does-not-exist")

    assert response.status_code == 404
    assert response.headers["content-type"].startswith("application/json")
    assert _error_body(response)["code"] == "not_found"
    assert "<title>Fleetview</title>" not in response.text


@pytest.mark.parametrize(
    "path",
    [
        pytest.param("/api/v1/hosts", id="api-route"),
        pytest.param(HEALTHZ_PATH, id="healthz"),
    ],
)
async def test_a_head_request_under_the_api_keeps_the_405_and_its_allow_header(
    bundle: Path, path: str
) -> None:
    """A HEAD under the API namespace keeps the answer the API's own route gives it.

    The catch-all accepts HEAD for the dashboard only: were it to match here it would be
    the only full match and would answer the SPA document with 200, hiding that these
    paths do not implement HEAD.
    """
    app = _app()

    head = await _request(app, "HEAD", path)

    assert head.status_code == 405
    assert "GET" in head.headers["allow"]


async def test_a_head_request_to_an_unknown_api_path_answers_the_not_found_envelope(
    bundle: Path,
) -> None:
    """An unknown API path stays a 404 envelope under HEAD, as it is under GET."""
    app = _app()

    head = await _request(app, "HEAD", "/api/v1/does-not-exist")
    get = await _request(app, "GET", "/api/v1/does-not-exist")

    assert head.status_code == get.status_code == 404
    assert head.headers["content-type"].startswith("application/json")
    assert _error_body(get)["code"] == "not_found"
    assert "<title>Fleetview</title>" not in get.text

    # The catch-all accepts HEAD, so a refused method names both.
    post = await _request(app, "POST", "/api/v1/does-not-exist")
    assert post.status_code == 405
    assert set(map(str.strip, post.headers["allow"].split(","))) == {"GET", "HEAD"}


async def test_a_path_escaping_the_bundle_serves_no_file_outside_it(bundle: Path) -> None:
    app = _app()

    response = await _request(app, "GET", "/%2e%2e/secret.txt")

    assert response.status_code == 200
    assert "outside-the-bundle" not in response.text
    assert "<title>Fleetview</title>" in response.text


@pytest.mark.parametrize(
    "relative",
    [
        pytest.param("../secret.txt", id="parent-directory"),
        pytest.param("assets/../../secret.txt", id="nested-traversal"),
        pytest.param("/etc/passwd", id="absolute-path"),
        pytest.param("", id="empty"),
    ],
)
def test_the_bundle_file_lookup_refuses_anything_outside_the_bundle(
    bundle: Path, relative: str
) -> None:
    assert main_module._bundle_file(bundle.resolve(), relative) is None


async def test_without_a_bundle_no_spa_is_served_and_one_warning_is_logged(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: LogCaptureFixture,
    idle_scheduler: Scheduler,
    influx: _FakeInfluxStore,
) -> None:
    # Both health probes are stubbed as they are in the /healthz cases: an unstubbed
    # probe would open a real PostgreSQL connection and aiohttp session that nothing
    # closes, leaking them into whichever test runs next.
    async def reachable() -> bool:
        return True

    monkeypatch.setattr(db_session, "check_database", reachable)
    # Both candidates the SPA searches are absent, so the outcome does not depend on
    # whether this checkout holds a frontend/dist build: the runtime image's directory and
    # the checkout's are excluded together through the seam.
    runtime_absent = tmp_path / "runtime-absent"
    checkout_absent = tmp_path / "checkout-absent"
    monkeypatch.setattr(
        health_module, "bundle_candidates", lambda: (runtime_absent, checkout_absent)
    )
    app = _app()

    with caplog.at_level(logging.WARNING, logger="app.services.health"):
        root = await _request(app, "GET", "/")
        route = await _request(app, "GET", "/fleet")
        health = await _request(app, "GET", HEALTHZ_PATH)

    assert root.status_code == 404
    assert _error_body(root)["code"] == "not_found"
    assert route.status_code == 404
    assert health.status_code == 200
    assert health.json()["static_bundle"]["ok"] is False
    warnings = [
        record
        for record in caplog.records
        if record.name == "app.services.health"
        and "Dashboard bundle not found" in record.getMessage()
    ]
    assert len(warnings) == 1
    # The one warning names every directory searched, so an operator reading the log
    # knows where a bundle would have been picked up.
    assert str(runtime_absent) in warnings[0].getMessage()
    assert str(checkout_absent) in warnings[0].getMessage()


async def test_a_native_run_serves_the_checkout_build_when_the_runtime_path_is_absent(
    bundle: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    idle_scheduler: Scheduler,
    influx: _FakeInfluxStore,
) -> None:
    """A backend started from the checkout serves ``frontend/dist`` without ``/app/static``.

    The runtime image's directory does not exist on a machine the backend was started
    from directly, so the SPA searches the repository's own Vite build second. Both the
    catch-all and the health report must see that bundle, or the dashboard would load
    while ``/healthz`` called it missing.
    """

    async def reachable() -> bool:
        return True

    monkeypatch.setattr(db_session, "check_database", reachable)
    monkeypatch.setattr(health_module, "STATIC_DIR", tmp_path / "runtime-absent")
    monkeypatch.setattr(static_bundle, "checkout_static_dir", lambda: bundle)
    app = _app()

    document = await _request(app, "GET", "/")
    health = await _request(app, "GET", HEALTHZ_PATH)

    assert document.status_code == 200
    assert "<title>Fleetview</title>" in document.text
    assert health.status_code == 200
    assert health.json()["static_bundle"] == {"ok": True, "detail": None}


# --------------------------------------------------------------------------- lifespan


async def test_lifespan_keeps_the_process_up_when_postgres_is_down(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    caplog: LogCaptureFixture,
    idle_scheduler: Scheduler,
) -> None:
    store = _FakeInfluxStore(ping_ok=False)
    calls: list[str] = []

    async def unreachable() -> bool:
        return False

    async def recorded(name: str) -> None:
        calls.append(name)

    monkeypatch.setattr(db_session, "check_database", unreachable)
    monkeypatch.setattr(influx_client, "get_influx", lambda: store)
    monkeypatch.setattr(notifications, "start", lambda: recorded("notifications-start"))
    monkeypatch.setattr(notifications, "stop", lambda: recorded("notifications-stop"))
    monkeypatch.setattr(health_module, "bundle_candidates", lambda: (tmp_path / "absent",))

    app = create_app(_settings())
    with caplog.at_level(logging.WARNING, logger="app.main"):
        async with app.router.lifespan_context(app):
            response = await _request(app, "GET", HEALTHZ_PATH)
            assert response.status_code == 503
            assert app.state.settings is not None

    assert response.json()["database"]["ok"] is False
    assert store.bucket_calls == 1
    assert store.task_calls == 1
    assert store.close_calls == 1
    assert calls == ["notifications-start", "notifications-stop"]
    assert "PostgreSQL is unreachable at startup" in caplog.text


async def test_lifespan_starts_the_notification_dispatcher_when_postgres_is_down(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    idle_scheduler: Scheduler,
) -> None:
    """A DB-down boot still starts the dispatchers, so delivery heals with the store.

    ``notifications.start()`` touches no store — a worker opens a session only when a
    delivery arrives — so the startup probe must not gate it: gated, the channel queue
    has no consumer for the life of the process and the delivery enqueued after
    PostgreSQL returns is never sent.
    """
    store = _FakeInfluxStore(ping_ok=False)
    reconciled: list[object] = []
    email = _settings(smtp_host="mailpit", smtp_from="fleetview@example.test")

    class _NoQueuedRows:
        """The slice of ``AsyncSession`` the shutdown's queued-delivery sweep reads."""

        async def execute(self, _statement: object) -> object:
            return SimpleNamespace(scalars=lambda: SimpleNamespace(all=lambda: []))

    @asynccontextmanager
    async def idle_scope() -> AsyncIterator[_NoQueuedRows]:
        yield _NoQueuedRows()

    async def unreachable() -> bool:
        return False

    async def reconcile(_session: object) -> int:
        reconciled.append(_session)
        return 0

    monkeypatch.setattr(db_session, "check_database", unreachable)
    monkeypatch.setattr(influx_client, "get_influx", lambda: store)
    monkeypatch.setattr(notifications, "session_scope", idle_scope)
    monkeypatch.setattr(notifications, "get_settings", lambda: email)
    monkeypatch.setattr(uptime, "reconcile_open_intervals", reconcile)
    monkeypatch.setattr(health_module, "bundle_candidates", lambda: (tmp_path / "absent",))

    app = create_app(_settings())
    async with app.router.lifespan_context(app):
        running = {task.get_name() for task in asyncio.all_tasks()}

    assert "fleetview-email-worker" in running
    assert "fleetview-email-worker" not in {task.get_name() for task in asyncio.all_tasks()}
    assert reconciled == []


async def test_lifespan_starts_the_database_dependent_steps_when_postgres_answers(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    idle_scheduler: Scheduler,
) -> None:
    store = _FakeInfluxStore()
    calls: list[str] = []

    async def reachable() -> bool:
        return True

    async def recorded(name: str) -> None:
        calls.append(name)

    monkeypatch.setattr(db_session, "check_database", reachable)
    monkeypatch.setattr(db_session, "session_scope", _idle_session_scope)
    monkeypatch.setattr(influx_client, "get_influx", lambda: store)
    monkeypatch.setattr(notifications, "start", lambda: recorded("notifications-start"))
    monkeypatch.setattr(notifications, "stop", lambda: recorded("notifications-stop"))
    monkeypatch.setattr(uptime, "reconcile_open_intervals", _no_reconcile)
    monkeypatch.setattr(health_module, "bundle_candidates", lambda: (tmp_path / "absent",))

    app = create_app(_settings())
    async with app.router.lifespan_context(app):
        pass

    assert calls == ["notifications-start", "notifications-stop"]
    assert store.close_calls == 1


async def test_lifespan_shutdown_is_bounded_and_still_runs_the_later_steps(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    caplog: LogCaptureFixture,
    idle_scheduler: Scheduler,
) -> None:
    class _HangingStore(_FakeInfluxStore):
        async def close(self) -> None:
            await asyncio.Event().wait()

    store = _HangingStore()
    disposed: list[str] = []

    async def reachable() -> bool:
        return True

    async def dispose() -> None:
        disposed.append("dispose")

    monkeypatch.setattr(db_session, "check_database", reachable)
    monkeypatch.setattr(db_session, "session_scope", _idle_session_scope)
    monkeypatch.setattr(influx_client, "get_influx", lambda: store)
    monkeypatch.setattr(notifications, "start", lambda: asyncio.sleep(0))
    monkeypatch.setattr(notifications, "stop", lambda: asyncio.sleep(0))
    monkeypatch.setattr(uptime, "reconcile_open_intervals", _no_reconcile)
    monkeypatch.setattr(db_session, "dispose_engine", dispose)
    monkeypatch.setattr(health_module, "bundle_candidates", lambda: (tmp_path / "absent",))
    monkeypatch.setattr(main_module, "SHUTDOWN_BUDGET_SECONDS", 2.0)
    monkeypatch.setattr(main_module, "SHUTDOWN_STEP_SECONDS", 0.2)

    app = create_app(_settings())
    started = time.monotonic()
    with caplog.at_level(logging.WARNING, logger="app.main"):
        async with app.router.lifespan_context(app):
            pass
    elapsed = time.monotonic() - started

    assert elapsed < 1.5
    assert disposed == ["dispose"]
    assert "did not finish within its share of the budget" in caplog.text
    await asyncio.sleep(0)


async def test_a_step_cancelled_at_its_budget_finishes_before_the_shutdown_moves_on(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A step cancelled for overrunning is waited for until it has finished unwinding.

    ``cancel()`` only asks: a step interrupted inside a database round trip — the
    queued-delivery sweep commits, the failure record a cancelled deployment writes — lets
    go of its transaction on a later turn of the event loop. A task left running past the
    shutdown would hold that transaction against the store the steps after it close, and
    in the test suite against the session the fixtures share, whose close then raises
    ``IllegalStateChangeError`` (plan 0.14.2). The step below lets go the way such a step
    does, on a later turn of the loop, and must have done so when the shutdown moves on.
    """
    monkeypatch.setattr(main_module, "SHUTDOWN_STEP_SECONDS", 0.05)
    unwound = asyncio.Event()

    async def overrunning_step(_budget: float) -> None:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            # The turn a cancelled commit's rollback takes before it lets go.
            await asyncio.sleep(0)
            unwound.set()
            raise

    await main_module._run_shutdown_step("overrunning", overrunning_step, time.monotonic() + 5.0)

    assert unwound.is_set()


async def test_a_step_that_ignores_cancellation_does_not_hold_the_shutdown_open(
    monkeypatch: pytest.MonkeyPatch, caplog: LogCaptureFixture
) -> None:
    """A step that swallows its cancellation costs one step's share, and is logged.

    The bounded wait is what keeps a shutdown bounded: a step that ignores cancellation
    gets no more than the deadline allows, the overrun is visible to an operator, and the
    steps after it still run.
    """
    monkeypatch.setattr(main_module, "SHUTDOWN_STEP_SECONDS", 0.02)
    release = asyncio.Event()

    async def stubborn_step(_budget: float) -> None:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            await release.wait()

    started = time.monotonic()
    with caplog.at_level(logging.WARNING, logger="app.main"):
        await main_module._run_shutdown_step("stubborn", stubborn_step, time.monotonic() + 5.0)
    elapsed = time.monotonic() - started

    assert elapsed < 1.0
    assert "Shutdown step stubborn ignored cancellation and is still running" in caplog.text
    release.set()
    await asyncio.sleep(0)


async def test_a_step_that_fails_while_stopping_is_logged(
    monkeypatch: pytest.MonkeyPatch, caplog: LogCaptureFixture
) -> None:
    """A failure escaping a cancelled step is reported, not swallowed by the cancellation."""
    monkeypatch.setattr(main_module, "SHUTDOWN_STEP_SECONDS", 0.02)

    async def failing_step(_budget: float) -> None:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            raise RuntimeError("cleanup failed") from None

    with caplog.at_level(logging.WARNING, logger="app.main"):
        await main_module._run_shutdown_step("failing", failing_step, time.monotonic() + 5.0)

    assert "Shutdown step failing failed while stopping: RuntimeError: cleanup failed" in (
        caplog.text
    )
