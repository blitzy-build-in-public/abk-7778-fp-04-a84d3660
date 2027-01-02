"""Unit tests for the root JSON logging ``app.main`` installs.

Plan 0.14.1 asks for structured JSON backend logs carrying the request id, the route,
the principal id, the host id and the latency, and plan 0.4.7 asks for secrets to be
redacted by a filter rather than by reviewer discipline. Under ``uvicorn app.main:app``
nothing configures the root logger: uvicorn attaches handlers to its own loggers only
and ``app.settings.install_log_redaction`` deliberately adds none, so the entry point
owns the handler. What is asserted here is that :func:`app.main.configure_logging`
attaches exactly one handler without lowering a level an operator raised, that a record
— the real access line included — reaches that handler as one line of JSON carrying the
structured fields, that the request id a request is served under is stamped onto every
record the request produces and cleared once it has been answered, that the formatter
never raises, that the redaction filter reaches the line, and that the lifespan installs
the handler.
"""

from __future__ import annotations

import asyncio
import io
import json
import logging
import sys
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path

import httpx
import pytest
from fastapi import FastAPI

from app.db import session as db_session
from app.influx import client as influx_client
from app.main import JsonLogFormatter, RequestLogMiddleware, configure_logging, create_app
from app.services import health as health_module
from app.services import notifications, uptime
from app.settings import Settings, install_log_redaction
from app.workers import scheduler as scheduler_module
from app.workers.scheduler import Scheduler

# Assembled from parts so no credential-shaped literal sits in this file; these are
# unit-test values, never deployed secrets.
_JWT_PADDING = "-unit-test-padding" * 2
_PEPPER_PADDING = "-unit-test-pepper" * 2
_BEARER_TOKEN = "unit" + "-bearer-" + "value" * 4
# The SMTP username matches no credential shape, so only its registration as a
# known secret scrubs it; assembled from parts like the values above.
_SMTP_USERNAME = "verify-user-" + "json-line"

# Loggers whose handlers, filters or level ``configure_logging``, the lifespan or
# ``install_log_redaction`` may change and this fixture therefore restores.
_TOUCHED_LOGGER_NAMES = (
    "",
    "uvicorn",
    "uvicorn.error",
    "uvicorn.access",
    "uvicorn.asgi",
    "sqlalchemy.engine",
    "influxdb_client",
    "httpx",
    "aiosmtplib",
)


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


def _installed_handlers() -> list[logging.Handler]:
    """Return the root handlers :func:`app.main.configure_logging` installed."""
    return [
        handler
        for handler in logging.getLogger().handlers
        if isinstance(handler.formatter, JsonLogFormatter)
    ]


def _assert_utc_millisecond_timestamp(value: object) -> None:
    """Assert ``value`` is a UTC ISO-8601 timestamp to the millisecond, with an offset."""
    assert isinstance(value, str)
    parsed = datetime.fromisoformat(value)
    assert parsed.utcoffset() is not None
    assert parsed.astimezone(UTC).isoformat(timespec="milliseconds") == value
    assert value.endswith("+00:00")


def _payloads(text: str) -> list[dict[str, object]]:
    """Parse every line ``text`` holds as the JSON object a log record renders to."""
    return [json.loads(line) for line in text.splitlines()]


async def _no_session() -> None:
    """Stand in for ``get_session`` so a request under test opens no database session."""
    return None


def _add_probe_route(app: FastAPI, path: str, endpoint: Callable[[], Awaitable[object]]) -> None:
    """Add a probe route ahead of the SPA catch-all, which is always registered last."""
    app.add_api_route(path, endpoint, methods=["GET"])
    app.router.routes.insert(0, app.router.routes.pop())


def _logging_probe(tag: str) -> Callable[[], Awaitable[object]]:
    """Return a route endpoint that logs one service record tagged ``tag`` (plan 0.14.1)."""

    async def endpoint() -> object:
        logging.getLogger("app.services.ingest").info(
            "probe %s evaluated", tag, extra={"host_id": "01J0HOST"}
        )
        return {"probe": tag}

    return endpoint


@asynccontextmanager
async def _empty_session_scope() -> AsyncIterator[None]:
    """Stand in for ``db_session.session_scope`` so the uptime repair needs no database."""
    yield None


class _FakeInfluxStore:
    """The slice of ``InfluxStore`` the lifespan's bootstrap and shutdown use."""

    def __init__(self) -> None:
        self.bootstrap_error: str | None = None
        self.close_calls = 0

    async def ping(self) -> bool:
        return True

    async def ensure_buckets(self) -> bool:
        return True

    async def ensure_tasks(self) -> bool:
        return True

    async def close(self) -> None:
        self.close_calls += 1


@pytest.fixture(autouse=True)
def _restore_logging_state() -> Iterator[None]:
    """Put back the process-global logging state every test here may change.

    ``configure_logging`` adds a handler to the root logger and ``install_log_redaction``
    replaces the log-record factory and adds filters to the root logger, the named
    loggers and their handlers. Each is snapshotted and restored, so no handler, filter
    or factory leaks into another test module — the isolation
    ``tests/unit/test_settings_redaction.py`` keeps for the same state.
    """
    factory = logging.getLogRecordFactory()
    loggers = {name: logging.getLogger(name) for name in _TOUCHED_LOGGER_NAMES}
    snapshot = {
        name: (list(logger.handlers), list(logger.filters), logger.level, logger.propagate)
        for name, logger in loggers.items()
    }
    handler_filters = [
        (handler, list(handler.filters))
        for handlers, _, _, _ in snapshot.values()
        for handler in handlers
    ]
    try:
        yield
    finally:
        logging.setLogRecordFactory(factory)
        for handler, filters in handler_filters:
            handler.filters = filters
        for name, (handlers, filters, level, propagate) in snapshot.items():
            logger = logging.getLogger(name)
            logger.handlers = handlers
            logger.filters = filters
            logger.setLevel(level)
            logger.propagate = propagate


@pytest.fixture
def root_without_handler() -> logging.Logger:
    """Return the root logger in the state uvicorn's logging configuration leaves it."""
    root = logging.getLogger()
    root.handlers = []
    root.setLevel(logging.WARNING)
    return root


@pytest.fixture
def json_lines() -> Iterator[io.StringIO]:
    """Configure logging and return the buffer the installed handler writes into."""
    configure_logging()
    handler = next(
        candidate
        for candidate in _installed_handlers()
        if isinstance(candidate, logging.StreamHandler)
    )
    buffer = io.StringIO()
    handler.setStream(buffer)
    yield buffer


# ------------------------------------------------------------------- the handler install


def test_configure_logging_attaches_one_handler_and_enables_info(
    root_without_handler: logging.Logger,
) -> None:
    configure_logging()
    configure_logging()

    handlers = _installed_handlers()
    assert len(handlers) == 1
    assert isinstance(handlers[0], logging.StreamHandler)
    assert handlers[0] in root_without_handler.handlers
    assert root_without_handler.level == logging.INFO
    assert logging.getLogger("app.main").isEnabledFor(logging.INFO)


@pytest.mark.parametrize("level", [logging.DEBUG, logging.NOTSET])
def test_configure_logging_keeps_a_level_an_operator_already_lowered(
    root_without_handler: logging.Logger, level: int
) -> None:
    root_without_handler.setLevel(level)

    configure_logging()

    assert root_without_handler.level == level
    assert len(_installed_handlers()) == 1


# ------------------------------------------------------------------------ the JSON shape


def test_an_info_record_renders_as_one_json_line_with_its_structured_fields(
    json_lines: io.StringIO,
) -> None:
    logging.getLogger("app.api.routes_hosts").info(
        "GET /api/v1/hosts -> 200 in 3.4 ms (request_id=01J0REQ, principal=7)",
        extra={
            "request_id": "01J0REQ",
            "method": "GET",
            "path": "/api/v1/hosts",
            "status": 200,
            "latency_ms": 3.4,
            "principal_id": "7",
        },
    )

    output = json_lines.getvalue()
    lines = output.splitlines()
    assert len(lines) == 1
    payload = json.loads(lines[0])
    assert payload["level"] == "INFO"
    assert payload["logger"] == "app.api.routes_hosts"
    assert payload["message"] == (
        "GET /api/v1/hosts -> 200 in 3.4 ms (request_id=01J0REQ, principal=7)"
    )
    assert payload["request_id"] == "01J0REQ"
    assert payload["method"] == "GET"
    assert payload["path"] == "/api/v1/hosts"
    assert payload["status"] == 200
    assert payload["latency_ms"] == 3.4
    assert payload["principal_id"] == "7"
    assert set(payload) == {
        "ts",
        "level",
        "logger",
        "message",
        "request_id",
        "method",
        "path",
        "status",
        "latency_ms",
        "principal_id",
    }
    _assert_utc_millisecond_timestamp(payload["ts"])


async def test_the_access_line_of_a_real_request_reaches_the_log_as_json(
    json_lines: io.StringIO,
) -> None:
    app = create_app(_settings())
    app.dependency_overrides[db_session.get_session] = _no_session
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        response = await client.get("/api/v1/hosts?ticket=must-not-reach-the-log")

    assert response.status_code == 401
    access = [
        payload
        for payload in _payloads(json_lines.getvalue())
        if payload["logger"] == "app.main" and payload["message"].startswith("GET /api/v1/hosts")
    ]
    assert len(access) == 1
    line = access[0]
    assert "must-not-reach-the-log" not in json.dumps(line)
    _assert_utc_millisecond_timestamp(line["ts"])
    assert line["level"] == "INFO"
    assert line["request_id"] == response.headers["X-Request-Id"]
    assert line["method"] == "GET"
    assert line["path"] == "/api/v1/hosts"
    assert line["status"] == 401
    assert isinstance(line["latency_ms"], float)
    assert line["latency_ms"] >= 0.0
    assert "principal_id" in line


# ------------------------------------------------------------------- the request id stamp


async def test_a_record_a_request_produces_carries_the_id_of_that_request(
    json_lines: io.StringIO,
) -> None:
    app = create_app(_settings())
    _add_probe_route(app, "/api/v1/probe", _logging_probe("alpha"))
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        response = await client.get("/api/v1/probe")

    assert response.status_code == 200
    payloads = _payloads(json_lines.getvalue())
    access = [
        payload
        for payload in payloads
        if payload["logger"] == "app.main" and payload["message"].startswith("GET /api/v1/probe")
    ]
    service = [payload for payload in payloads if payload["logger"] == "app.services.ingest"]
    assert len(access) == 1
    assert len(service) == 1
    line = service[0]
    assert line["request_id"] == response.headers["X-Request-Id"]
    assert line["request_id"] == access[0]["request_id"]
    assert line["message"] == "probe alpha evaluated"
    assert line["host_id"] == "01J0HOST"
    assert set(line) == {"ts", "level", "logger", "message", "host_id", "request_id"}


async def test_a_record_that_brings_its_own_request_id_keeps_it(json_lines: io.StringIO) -> None:
    async def endpoint() -> object:
        ingest = logging.getLogger("app.services.ingest")
        ingest.info("named its own", extra={"request_id": "01J0EXPLICIT"})
        ingest.info("left it to the filter")
        return {"probe": "alpha"}

    app = create_app(_settings())
    _add_probe_route(app, "/api/v1/probe", endpoint)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        response = await client.get("/api/v1/probe")

    payloads = _payloads(json_lines.getvalue())
    explicit = [payload for payload in payloads if payload["message"] == "named its own"]
    stamped = [payload for payload in payloads if payload["message"] == "left it to the filter"]
    assert len(explicit) == 1
    assert len(stamped) == 1
    assert explicit[0]["request_id"] == "01J0EXPLICIT"
    assert stamped[0]["request_id"] == response.headers["X-Request-Id"]


async def test_a_record_logged_once_a_request_is_answered_carries_no_request_id(
    json_lines: io.StringIO,
) -> None:
    app = create_app(_settings())
    _add_probe_route(app, "/api/v1/probe", _logging_probe("alpha"))
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        await client.get("/api/v1/probe")

    logging.getLogger("app.services.uptime").info(
        "after the request", extra={"host_id": "01J0HOST"}
    )

    after = [
        payload
        for payload in _payloads(json_lines.getvalue())
        if payload["message"] == "after the request"
    ]
    assert len(after) == 1
    assert "request_id" not in after[0]
    assert set(after[0]) == {"ts", "level", "logger", "message", "host_id"}


async def test_the_request_id_is_cleared_when_the_application_raises(
    json_lines: io.StringIO,
) -> None:
    async def failing_app(scope: object, receive: object, send: object) -> None:
        raise RuntimeError("the application raised")

    async def receive() -> dict[str, object]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(message: dict[str, object]) -> None:
        return None

    middleware = RequestLogMiddleware(failing_app)
    scope = {
        "type": "http",
        "method": "GET",
        "path": "/api/v1/probe",
        "query_string": b"",
        "headers": [],
        "state": {},
    }

    with pytest.raises(RuntimeError, match="the application raised"):
        await middleware(scope, receive, send)

    logging.getLogger("app.services.uptime").info("after the failure")

    payloads = _payloads(json_lines.getvalue())
    access = [
        payload
        for payload in payloads
        if payload["logger"] == "app.main" and payload["message"].startswith("GET /api/v1/probe")
    ]
    after = [payload for payload in payloads if payload["message"] == "after the failure"]
    assert len(access) == 1
    assert access[0]["status"] == 500
    assert isinstance(access[0]["request_id"], str)
    assert len(after) == 1
    assert "request_id" not in after[0]


async def test_concurrent_requests_each_keep_their_own_request_id(
    json_lines: io.StringIO,
) -> None:
    barrier = asyncio.Barrier(2)

    def _probe(tag: str) -> Callable[[], Awaitable[object]]:
        async def endpoint() -> object:
            # Both requests are held here until the other has arrived, so the record each
            # one logs is written while the other is genuinely in flight beside it.
            async with asyncio.timeout(5.0):
                await barrier.wait()
            logging.getLogger("app.services.ingest").info(
                "probe %s evaluated", tag, extra={"host_id": "01J0HOST"}
            )
            return {"probe": tag}

        return endpoint

    app = create_app(_settings())
    _add_probe_route(app, "/api/v1/probe-alpha", _probe("alpha"))
    _add_probe_route(app, "/api/v1/probe-beta", _probe("beta"))
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        first, second = await asyncio.gather(
            client.get("/api/v1/probe-alpha"), client.get("/api/v1/probe-beta")
        )

    assert first.headers["X-Request-Id"] != second.headers["X-Request-Id"]
    payloads = _payloads(json_lines.getvalue())
    for response, tag in ((first, "alpha"), (second, "beta")):
        service = [
            payload
            for payload in payloads
            if payload["message"] == f"probe {tag} evaluated"
            and payload["logger"] == "app.services.ingest"
        ]
        assert len(service) == 1
        assert service[0]["request_id"] == response.headers["X-Request-Id"]


def test_an_exception_record_carries_its_traceback_in_exc(json_lines: io.StringIO) -> None:
    try:
        raise ValueError("the store refused the batch")
    except ValueError:
        logging.getLogger("app.services.deployments").error(
            "the deployment failed", exc_info=True, extra={"host_id": "01J0HOST"}
        )

    lines = json_lines.getvalue().splitlines()
    assert len(lines) == 1
    payload = json.loads(lines[0])
    assert payload["level"] == "ERROR"
    assert payload["host_id"] == "01J0HOST"
    assert isinstance(payload["exc"], str)
    assert "Traceback (most recent call last)" in payload["exc"]
    assert "ValueError: the store refused the batch" in payload["exc"]


def test_an_extra_json_cannot_serialise_still_renders_as_text(json_lines: io.StringIO) -> None:
    class _Opaque:
        def __str__(self) -> str:
            return "opaque-value"

    logging.getLogger("app.services.actions").info(
        "the action reached %s", _Opaque(), extra={"host_id": "01J0HOST", "detail": _Opaque()}
    )

    lines = json_lines.getvalue().splitlines()
    assert len(lines) == 1
    payload = json.loads(lines[0])
    assert payload["message"] == "the action reached opaque-value"
    assert payload["host_id"] == "01J0HOST"
    assert payload["detail"] == "opaque-value"


def test_the_formatter_falls_back_to_the_template_when_the_message_cannot_be_formatted() -> None:
    record = logging.LogRecord(
        "app.main", logging.INFO, __file__, 1, "took %d ms", ("not-a-number",), None
    )

    line = JsonLogFormatter().format(record)

    payload = json.loads(line)
    assert payload["logger"] == "app.main"
    assert payload["message"] == "took %d ms"
    assert "\n" not in line


def test_the_formatter_never_raises_on_a_value_it_cannot_render() -> None:
    class _Unrenderable:
        def __str__(self) -> str:
            raise RuntimeError("this value has no text")

    record = logging.LogRecord("app.main", logging.INFO, __file__, 1, "payload", (), None)
    record.detail = _Unrenderable()  # type: ignore[attr-defined]

    line = JsonLogFormatter().format(record)

    payload = json.loads(line)
    assert set(payload) == {"ts", "level", "logger", "message"}
    assert payload["level"] == "INFO"
    assert payload["message"] == "payload"


# --------------------------------------------------------------------------- redaction


def test_a_secret_logged_after_the_redaction_install_is_scrubbed_from_the_json_line(
    json_lines: io.StringIO,
) -> None:
    install_log_redaction()

    logging.getLogger("app.api.routes_auth").info(
        "login refused: Authorization: Bearer %s", _BEARER_TOKEN, extra={"request_id": "01J0REQ"}
    )

    lines = json_lines.getvalue().splitlines()
    assert len(lines) == 1
    assert _BEARER_TOKEN not in lines[0]
    payload = json.loads(lines[0])
    assert payload["message"] == "login refused: Authorization: ***"
    assert payload["request_id"] == "01J0REQ"


def test_an_access_line_secret_in_a_structured_field_is_scrubbed_from_the_json_line(
    json_lines: io.StringIO,
) -> None:
    """The access line's structured fields are scrubbed as its message is.

    ``install_log_redaction`` attaches its filter to the root JSON handler, so the
    ``extra=`` members ``JsonLogFormatter`` prints under their own keys are
    redacted there — the path the access line logs is client-controlled and can
    carry a configured secret while every other field keeps its value and type.
    """
    settings = _settings(smtp_username=_SMTP_USERNAME)
    assert settings.smtp_username == _SMTP_USERNAME
    install_log_redaction()

    path = f"/api/v1/hosts/{_SMTP_USERNAME}"
    logging.getLogger("app.main").info(
        "GET %s -> 404 in 0.8 ms (request_id=01J0REQ, principal=-)",
        path,
        extra={
            "request_id": "01J0REQ",
            "method": "GET",
            "path": path,
            "status": 404,
            "latency_ms": 0.8,
            "principal_id": None,
        },
    )

    lines = json_lines.getvalue().splitlines()
    assert len(lines) == 1
    assert _SMTP_USERNAME not in lines[0]
    payload = json.loads(lines[0])
    assert payload["message"] == (
        "GET /api/v1/hosts/*** -> 404 in 0.8 ms (request_id=01J0REQ, principal=-)"
    )
    assert payload["path"] == "/api/v1/hosts/***"
    assert payload["request_id"] == "01J0REQ"
    assert payload["method"] == "GET"
    assert payload["status"] == 404
    assert payload["latency_ms"] == 0.8
    assert payload["principal_id"] is None


# ---------------------------------------------------------------------------- lifespan


async def test_the_lifespan_installs_the_root_json_handler(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    root_without_handler: logging.Logger,
) -> None:
    stream = io.StringIO()
    monkeypatch.setattr(sys, "stderr", stream)
    store = _FakeInfluxStore()
    repaired: list[object] = []

    async def reachable() -> bool:
        return True

    async def recorded(name: str) -> None:
        repaired.append(name)

    async def reconcile(session: object) -> int:
        repaired.append(session)
        return 2

    monkeypatch.setattr(db_session, "check_database", reachable)
    monkeypatch.setattr(db_session, "session_scope", _empty_session_scope)
    monkeypatch.setattr(influx_client, "get_influx", lambda: store)
    monkeypatch.setattr(notifications, "start", lambda: recorded("notifications-start"))
    monkeypatch.setattr(notifications, "stop", lambda: recorded("notifications-stop"))
    monkeypatch.setattr(uptime, "reconcile_open_intervals", reconcile)
    monkeypatch.setattr(scheduler_module, "scheduler", Scheduler([]))
    monkeypatch.setattr(health_module, "bundle_candidates", lambda: (tmp_path / "absent",))

    app = create_app(_settings())
    async with app.router.lifespan_context(app):
        pass

    assert len(_installed_handlers()) == 1
    assert logging.getLogger("app.main").isEnabledFor(logging.INFO)
    assert repaired == ["notifications-start", None, "notifications-stop"]
    assert store.close_calls == 1
    started = [
        payload
        for payload in _payloads(stream.getvalue())
        if payload["message"] == "Reconciled 2 orphaned uptime interval(s) at startup"
    ]
    assert len(started) == 1
    assert started[0]["level"] == "INFO"
    assert started[0]["logger"] == "app.main"
    _assert_utc_millisecond_timestamp(started[0]["ts"])
