"""The Fleetview backend application: factory, lifespan, handlers and the SPA mount.

``app = create_app()`` is the ASGI application ``uvicorn app.main:app`` serves and
:func:`create_app` is the factory the tests build their own instance from. Importing
this module defines code and builds a route table and nothing else: no setting is
read, no store is touched, no connection is opened, no task is created and no data
file is read, so ``python -c "import app.main"`` succeeds with an empty environment,
which is what the image build and the migration job rely on.

The pieces
----------
* **Routers.** Every ``app/api/routes_*.py`` module the package publishes is mounted
  under ``/api/v1`` — the plan 0.7.3 surface of auth, users, hosts, metrics,
  containers, terminals, logs, alerts, services, topology, deployments, uptime,
  reports, audit, system and agent. Each keeps its own prefix and role dependencies,
  so the role gate stays in ``app.api.deps`` and never in a handler, and a new surface
  is added by adding its module.
* **One error contract.** Five handlers render every failure as
  ``{"error": {"code", "message", "details"}}``: :class:`app.schemas.common.AppError`,
  FastAPI's request validation, a driver ``DataError`` on a value PostgreSQL cannot
  encode, Starlette's own HTTP errors (an unknown path, a wrong method) and an unhandled
  exception. The ``AppError`` handler is also what puts a 429's ``Retry-After`` header on
  the wire (plan 0.7.3).
* **Lifespan.** Settings, the root log handler and log redaction, the PostgreSQL
  probe, the InfluxDB bootstrap, the notification workers, the uptime repair and the
  job scheduler start in dependency order, and stop in reverse inside the 10-second
  SIGTERM budget (plan 0.7.4). The notification workers start unconditionally: they
  touch no store until a delivery arrives, so alert delivery resumes by itself once
  PostgreSQL returns.
* **Logging.** The lifespan calls :func:`configure_logging`, which attaches one
  stderr handler carrying :class:`JsonLogFormatter` to the root logger, so every
  ``app.*`` record — the access line included — reaches the log as one JSON object
  per line (plan 0.14.1). The handler also carries :class:`RequestIdFilter`, which
  stamps the id of the request being served onto every record the request produces,
  so one report follows from its receipt through evaluation to the write.
  ``app.settings.install_log_redaction`` attaches no handler on purpose and uvicorn
  configures only its own loggers, so the entry point owns it; importing this module
  still configures no logging.
* **Middleware.** Pure-ASGI middleware for the request id and access log, the security
  headers every response carries and the ``Cache-Control: no-store`` the API's JSON
  answers add (plan 0.14.2), CORS from the configured origins and gzip compression of the
  responses above :data:`GZIP_MINIMUM_SIZE` bytes. Pure ASGI rather than
  ``BaseHTTPMiddleware`` because the latter buffers a streaming response and cannot be
  trusted around the WebSocket routes; compression is Starlette's own
  :class:`GZipMiddleware`, which streams a body chunk by chunk, leaves a response that
  already carries a ``Content-Encoding`` alone and passes the WebSocket routes through.
* **``GET /healthz``.** Unauthenticated readiness reporting database, storage, agent
  channels, workers and the dashboard bundle separately, through the one composition in
  :mod:`app.services.health`; it answers 503 only when PostgreSQL is unreachable (plan
  0.10.1). Because nothing signs in to read it, it carries the workers component's ``ok``
  and ``detail`` alone and sends ``jobs: []``: the per-job list, with each job's error
  text, is published by the authenticated ``GET /api/v1/system/health``.
* **The API reference.** ``GET /api/openapi.json`` is the one schema surface the
  application publishes, gated by the admin dependency; FastAPI's own documentation routes
  are off, so no Swagger page is served and nothing loads third-party script, and
  ``/api/docs`` answers the 404 ``not_found`` envelope through the SPA catch-all
  (``docs/api.md`` is the published reference).
* **The SPA.** The built dashboard is served from the first of
  :func:`app.services.health.bundle_candidates` that holds one —
  :data:`app.services.health.STATIC_DIR`, the runtime image's ``/app/static``, with a
  native checkout run's ``frontend/dist`` as the fallback (see :mod:`app.static_bundle`) —
  with an ``index.html`` fallback for client-side routes. The catch-all answers ``GET``
  and ``HEAD`` and never shadows an API path: a ``HEAD`` under ``/api`` or to ``/healthz``
  keeps the answer the API's own routes give it.
"""

from __future__ import annotations

import asyncio
import gc
import importlib
import json
import logging
import pkgutil
import sys
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Mapping
from contextlib import asynccontextmanager
from contextvars import ContextVar
from datetime import UTC, datetime
from pathlib import Path
from types import ModuleType
from typing import Final, cast

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, JSONResponse, Response
from fastapi.routing import APIRoute
from sqlalchemy import inspect as sa_inspect
from sqlalchemy.exc import DataError, NoInspectionAvailable
from starlette.concurrency import run_in_threadpool
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.middleware.cors import CORSMiddleware
from starlette.middleware.gzip import GZipMiddleware
from starlette.routing import Match
from starlette.types import ASGIApp, ExceptionHandler, Message, Receive, Scope, Send

from app import api as api_package
from app.agent_hub import registry as hub_registry
from app.api.deps import AdminDep
from app.db import session as db_session
from app.influx import client as influx_client
from app.schemas.common import AppError, ErrorCode, ErrorDetail, ErrorEnvelope, new_ulid
from app.services import deployments, health, notifications, presence, realtime, uptime
from app.settings import Settings, get_settings, install_log_redaction, redact
from app.workers import scheduler

__all__ = [
    "API_PREFIX",
    "APP_TITLE",
    "APP_VERSION",
    "HEALTHZ_PATH",
    "app",
    "create_app",
    "lifespan",
]

logger = logging.getLogger(__name__)

APP_TITLE: Final[str] = "Fleetview"
APP_VERSION: Final[str] = "1.0.0"

#: The versioned prefix every dashboard route is mounted under (plan 0.7.3).
API_PREFIX: Final[str] = "/api/v1"

#: The path the OpenAPI document is published at, under the same prefix so nothing
#: unversioned shadows a client-side route of the SPA. :func:`_mount_api_reference`
#: serves it to an admin caller; FastAPI's own schema and docs routes are switched off
#: in :func:`create_app`.
OPENAPI_URL: Final[str] = "/api/openapi.json"

#: The container readiness probe: unauthenticated, outside ``/api/v1``.
HEALTHZ_PATH: Final[str] = "/healthz"

#: The filename prefix of every router module under :mod:`app.api`: one module per API
#: domain under ``/api/v1`` (plan 0.8.1, and the ``app.api`` package docstring), so
#: :func:`_route_modules` finds the surfaces to mount by file name alone.
_ROUTE_MODULE_PREFIX: Final[str] = "routes_"

#: The document served for ``/`` and for every client-side route, and the directory the
#: hashed bundle files live in.
INDEX_DOCUMENT: Final[str] = "index.html"
ASSETS_PREFIX: Final[str] = "assets/"

#: A file under ``/assets/`` carries a content hash in its name, so it can be cached
#: for a year; the document must be revalidated on every load or a deployment's new
#: asset names would never reach a returning browser.
IMMUTABLE_CACHE_CONTROL: Final[str] = "public, max-age=31536000, immutable"
DOCUMENT_CACHE_CONTROL: Final[str] = "no-cache"

#: The smallest response the gzip layer compresses: Starlette's own default, so the
#: readiness probe and the small JSON answers every screen polls stay identity, and a body
#: that would grow by gzip's header and trailer is never handed to a compressor at all.
GZIP_MINIMUM_SIZE: Final[int] = 500

#: The zlib level the compressed responses use. Six is zlib's own default; level nine
#: costs several times the CPU per megabyte of JSON for a few percent smaller output, and
#: the large alert and bundle payloads are the requests this layer exists for.
GZIP_COMPRESSLEVEL: Final[int] = 6

# gzip is the only encoding offered, deliberately: brotli would shave a further few percent
# off the JavaScript bundle but adds a dependency the stack does not carry (plan 0.5),
# while every browser and HTTP client offers gzip, so nothing is left uncompressed for the
# want of a second coding.

#: The whole teardown shares one deadline of this length: uvicorn forwards SIGTERM and
#: the orchestrator stops the container 10 s later (plan 0.7.3), so every close step
#: gets a share of it rather than a budget of its own.
SHUTDOWN_BUDGET_SECONDS: Final[float] = 10.0

#: The most one close step may spend of that deadline. Without a per-step cap a single
#: close that hangs would consume the whole remaining budget and the steps after it
#: would be skipped, leaking the resources they were meant to release; with it, a hang
#: costs this much and the rest still run.
SHUTDOWN_STEP_SECONDS: Final[float] = 2.0

#: Fixed messages for the failures whose text must not reach a client: an exception
#: message can name a DSN or a webhook URL, a stack frame can name the code, and a
#: driver's message carries the rejected parameter value.
INTERNAL_ERROR_MESSAGE: Final[str] = "an unexpected error occurred"
VALIDATION_ERROR_MESSAGE: Final[str] = "the request failed validation"
UNSTORABLE_VALUE_MESSAGE: Final[str] = "the submitted value cannot be stored"

#: The response header carrying the request id, and the status recorded when the
#: application raised before it could send a response.
REQUEST_ID_HEADER: Final[str] = "X-Request-Id"
_SERVER_ERROR_STATUS: Final[int] = 500

#: The policy the dashboard is served under (plan 0.14.2). ``connect-src`` admits the
#: ``ws:``/``wss:`` sockets a browser opens for the dashboard stream, a log tail, a
#: container log and deployment progress; ``style-src`` admits the inline styles
#: xterm.js injects for the terminal's rows and columns. Everything else is
#: same-origin, and no frame may wrap the dashboard.
CONTENT_SECURITY_POLICY: Final[str] = (
    "default-src 'self'; "
    "script-src 'self'; "
    "style-src 'self' 'unsafe-inline'; "
    "img-src 'self' data:; "
    "font-src 'self'; "
    "connect-src 'self' ws: wss:; "
    "object-src 'none'; "
    "base-uri 'self'; "
    "form-action 'self'; "
    "frame-ancestors 'none'"
)

SECURITY_HEADERS: Final[tuple[tuple[str, str], ...]] = (
    ("Content-Security-Policy", CONTENT_SECURITY_POLICY),
    ("X-Content-Type-Options", "nosniff"),
    ("Referrer-Policy", "no-referrer"),
    ("X-Frame-Options", "DENY"),
)

#: The cache policy every JSON answer under ``/api`` carries: authenticated payloads hold
#: host inventory, log lines, addresses and token last-four, so no browser or
#: intermediary may store them. The SPA bundle keeps the policy its route chose —
#: :data:`DOCUMENT_CACHE_CONTROL` for the document, :data:`IMMUTABLE_CACHE_CONTROL` for the
#: hashed assets — because these headers replace only what they name.
API_CACHE_CONTROL: Final[str] = "no-store"

#: What :class:`SecurityHeadersMiddleware` adds to a response under ``/api`` or to
#: ``/healthz``: the four security headers every response carries plus the API's
#: ``Cache-Control``.
API_SECURITY_HEADERS: Final[tuple[tuple[str, str], ...]] = (
    *SECURITY_HEADERS,
    ("Cache-Control", API_CACHE_CONTROL),
)

#: The prefix pydantic reports in an error's ``loc`` for each part of a request.
_LOCATION_PREFIXES: Final[frozenset[str]] = frozenset({"body", "query", "path", "header", "cookie"})

#: The key a validation error with no field name is reported under: a body that is not
#: valid JSON has a location such as ``("body", 0)`` and no field to name.
_UNNAMED_FIELD: Final[str] = "body"

#: Starlette's own HTTP statuses mapped onto the closed :class:`ErrorCode` vocabulary.
#: 404 and 405 both speak ``not_found``: the resource is not reachable by that path and
#: method, and the message says which of the two it was.
_HTTP_ERROR_RESPONSES: Final[dict[int, tuple[ErrorCode, str]]] = {
    400: (ErrorCode.validation_error, "the request could not be understood"),
    401: (ErrorCode.unauthorized, "authentication is required"),
    403: (ErrorCode.forbidden, "the action is not allowed for this identity"),
    404: (ErrorCode.not_found, "the requested resource was not found"),
    405: (ErrorCode.not_found, "the request method is not allowed for this resource"),
    409: (ErrorCode.conflict, "the request conflicts with the state of the resource"),
    422: (ErrorCode.validation_error, VALIDATION_ERROR_MESSAGE),
    429: (ErrorCode.rate_limited, "rate limit exceeded"),
}
_FRAMEWORK_ERROR_RESPONSE: Final[tuple[ErrorCode, str]] = (
    ErrorCode.internal_error,
    INTERNAL_ERROR_MESSAGE,
)


# ------------------------------------------------------------------------------ logging

#: The lowest level the application's own records are emitted at. A constant and not a
#: setting: plan 0.4.7 enumerates every environment variable this process reads and adds
#: none for log level or format, so an operator raises verbosity through the standard
#: library's own configuration instead.
LOG_LEVEL: Final[int] = logging.INFO

#: Every attribute a :class:`logging.LogRecord` already carries. What a record has beyond
#: these are the members its caller passed as ``extra`` — or :class:`RequestIdFilter`
#: added — and those are the fields the formatter emits under their own keys: the
#: ``request_id`` every record a request produces carries (stamped by the filter when
#: the caller passed none, with the access line's own winning), the access line's
#: ``method``, ``path``, ``status``, ``latency_ms`` and ``principal_id``, and the
#: ``host_id``, ``error_code`` and ``source_id`` the routers and the agent hub log.
_STANDARD_RECORD_ATTRIBUTES: Final[frozenset[str]] = frozenset(
    {
        "args",
        "asctime",
        "created",
        "exc_info",
        "exc_text",
        "filename",
        "funcName",
        "levelname",
        "levelno",
        "lineno",
        "message",
        "module",
        "msecs",
        "msg",
        "name",
        "pathname",
        "process",
        "processName",
        "relativeCreated",
        "stack_info",
        "taskName",
        "thread",
        "threadName",
    }
)

#: The attribute that marks the handler :func:`configure_logging` installed, so a second
#: call finds it and adds nothing rather than stacking a duplicate.
_JSON_HANDLER_MARKER: Final[str] = "_fleetview_json_log_handler"

#: What a record becomes when its payload could not be rendered at all. A literal, so
#: writing it cannot fail in turn.
_UNRENDERABLE_RECORD: Final[str] = '{"level": "ERROR", "message": "unrenderable log record"}'

#: The id of the request the current task is serving, or ``None`` outside a request.
#: A context variable and not a module global or an attribute on the logger: it is
#: task-local, so two requests served concurrently on the one event loop each read their
#: own id and neither can overwrite the other's, and :class:`RequestLogMiddleware` resets
#: it in its ``finally``, so whatever runs next on the same task sees no request. The
#: background worker loops are started from the lifespan's context, where no request was
#: ever set, and belong to no request — their records carry no request id.
_CURRENT_REQUEST_ID: ContextVar[str | None] = ContextVar("fleetview_request_id", default=None)


def _utc_timestamp(created: float) -> str:
    """Return a record's creation time as UTC ISO-8601 with milliseconds and an offset."""
    return datetime.fromtimestamp(created, tz=UTC).isoformat(timespec="milliseconds")


def _record_message(record: logging.LogRecord) -> str:
    """Return the record's message, falling back to its template if formatting raises.

    ``getMessage`` interpolates the arguments into the template and raises on a mismatch.
    A formatter runs while a record is being written — for the access line, inside a
    middleware's ``finally`` — so the raw template is the message such a record gets
    rather than an exception that would break the request.
    """
    try:
        return record.getMessage()
    except Exception:
        return str(record.msg)


class JsonLogFormatter(logging.Formatter):
    """Render one log record as a single line of JSON (plan 0.14.1).

    A backend log line carries the request id, the route, the principal id, the host id
    and the latency (plan 0.14.1). Those arrive as the record's structured ``extra``
    members rather than inside its message, so each one is emitted under its own key
    beside ``ts``, ``level``, ``logger`` and ``message``: a collector filters on them
    without parsing prose, and no key name is invented here that a call site does not
    already use. The ``request_id`` every record a request produces shares is stamped
    onto the record by :class:`RequestIdFilter` on its way to the handler, so this class
    still renders only the members the record holds. A rendered traceback rides in
    ``exc`` and a stack dump in ``stack``.

    Formatting a record never raises. The access line is written in a middleware's
    ``finally`` block, after the response has gone out, so an exception here would
    surface as an ASGI error on a request that had already been answered: a message that
    cannot be composed falls back to its template, a value JSON cannot serialise is
    rendered with ``str``, and a record whose payload still fails leaves as a fixed
    minimal line.
    """

    def format(self, record: logging.LogRecord) -> str:
        try:
            return json.dumps(self._payload(record), default=str, ensure_ascii=False)
        except Exception:  # pragma: no cover - defensive
            return self._fallback_line(record)

    def _payload(self, record: logging.LogRecord) -> dict[str, object]:
        """Return the JSON object one record renders to."""
        payload: dict[str, object] = {
            "ts": _utc_timestamp(record.created),
            "level": record.levelname,
            "logger": record.name,
            "message": _record_message(record),
        }
        # A leading underscore marks the standard library's or a library's own private
        # bookkeeping rather than a field the caller asked to log.
        for key, value in record.__dict__.items():
            if key not in _STANDARD_RECORD_ATTRIBUTES and not key.startswith("_"):
                payload[key] = value
        if record.exc_info:
            # ``app.settings``' redaction already rendered a scrubbed traceback into
            # ``exc_text`` on every scrubbed record; formatting ``exc_info`` again here
            # would print the unredacted one, so an existing rendering is reused.
            if not record.exc_text:
                record.exc_text = self.formatException(record.exc_info)
            if record.exc_text:
                payload["exc"] = record.exc_text
        if record.stack_info:
            payload["stack"] = self.formatStack(record.stack_info)
        return payload

    def _fallback_line(self, record: logging.LogRecord) -> str:  # pragma: no cover - defensive
        """Render a record whose payload failed as a minimal line, never raising."""
        try:
            return json.dumps(
                {
                    "ts": _utc_timestamp(float(record.created)),
                    "level": str(record.levelname),
                    "logger": str(record.name),
                    "message": _record_message(record),
                },
                ensure_ascii=False,
            )
        except Exception:
            return _UNRENDERABLE_RECORD


class RequestIdFilter(logging.Filter):
    """Stamp the current request's id onto every record emitted while it is served.

    The access line already carries the ``request_id`` it was logged with; a router,
    service or worker record produced inside a request carries none of its own. This
    filter fills that gap on the way to the handler: a record that has no
    ``request_id`` attribute takes the id :data:`_CURRENT_REQUEST_ID` holds for the task
    serving the request, and a record that carries one — the access line's own
    ``extra`` — keeps it. A record emitted outside any request is left exactly as its
    caller logged it, with no ``request_id`` key at all rather than a null one
    (plan 0.14.1).
    """

    def filter(self, record: logging.LogRecord) -> bool:
        if not hasattr(record, "request_id"):
            request_id = _CURRENT_REQUEST_ID.get()
            if request_id is not None:
                # The record's own members are what :class:`JsonLogFormatter` emits, so the
                # stamp goes where a caller's ``extra`` would: into ``record.__dict__``.
                record.__dict__["request_id"] = request_id
        return True


def configure_logging() -> None:
    """Give the process the root handler that writes one JSON object per record.

    Under ``uvicorn app.main:app`` nothing owns the root logger: uvicorn's logging
    configuration attaches handlers to ``uvicorn``, ``uvicorn.error`` and
    ``uvicorn.access`` with ``propagate=False`` and leaves the root logger with no
    handler at its default WARNING level, so every ``app.*`` record at INFO — the access
    line among them (plan 0.14.1) — fell through to ``logging.lastResort`` and was
    dropped. ``app.settings.install_log_redaction`` deliberately attaches no handler
    either, "so a later ``logging.basicConfig()`` still configures one", which leaves
    the entry point to own it.

    The handler writes to ``sys.stderr``, where uvicorn's own startup, error and
    shutdown lines go — its access log is the one stream uvicorn puts on stdout — so
    the application's records interleave in order with the server's diagnostics. It
    carries :class:`RequestIdFilter` beside :class:`JsonLogFormatter`, so every record
    a request produces leaves with the id of the request that produced it. The call is
    idempotent: a second one finds the handler it installed and changes nothing,
    neither stacking a duplicate nor lowering a level a server or operator raised. It
    is called from :func:`lifespan` and never at import time, because importing this
    module has no side effects — and because
    :func:`app.settings.install_log_redaction`, which attaches its filter to this
    handler, runs in the lifespan just after it.
    """
    root = logging.getLogger()
    if not any(getattr(handler, _JSON_HANDLER_MARKER, False) for handler in root.handlers):
        handler = logging.StreamHandler(sys.stderr)
        handler.setFormatter(JsonLogFormatter())
        handler.addFilter(RequestIdFilter())
        setattr(handler, _JSON_HANDLER_MARKER, True)
        root.addHandler(handler)
    # Only ever raise the root level: a server or operator that configured DEBUG, or left
    # it at NOTSET, keeps the verbosity it chose.
    if root.level > LOG_LEVEL:
        root.setLevel(LOG_LEVEL)


# ------------------------------------------------------------------ error rendering


def _envelope_response(
    status_code: int,
    code: ErrorCode,
    message: str,
    details: dict[str, object] | None = None,
    headers: dict[str, str] | None = None,
) -> JSONResponse:
    """Render one failure as the uniform envelope at ``status_code`` (plan 0.7.3)."""
    envelope = ErrorEnvelope(
        error=ErrorDetail(code=code, message=message, details=dict(details or {}))
    )
    return JSONResponse(
        status_code=status_code,
        content=envelope.model_dump(mode="json"),
        headers=headers,
    )


async def handle_app_error(_request: Request, exc: AppError) -> JSONResponse:
    """Render an :class:`AppError` as the uniform envelope at its status code.

    The one conversion from an application failure to the wire, so every route's error
    has the same shape and the same headers. The body and the headers both come from
    :meth:`AppError.http_response`, which is what puts ``Retry-After`` on a 429 — the
    rate limiter puts the wait in ``details["retry_after"]`` and plan 0.7.3 promises it
    as a header, which cannot ride in the JSON body.
    """
    rendered = exc.http_response()
    return JSONResponse(
        status_code=rendered.status_code,
        content=rendered.body,
        headers=rendered.headers,
    )


async def handle_validation_error(_request: Request, exc: RequestValidationError) -> JSONResponse:
    """Answer 422 with the uniform envelope and one message per rejected field.

    FastAPI's default 422 body is pydantic's error list, whose ``input`` and ``ctx``
    members echo what the client sent — a password among them. This handler keeps only
    pydantic's message, keyed by the field name, which is the shape the dashboard
    parses (``frontend/src/features/auth/LoginPage.tsx`` reads ``details["fields"]``)
    and echoes nothing the caller sent.

    The field name is the last string element of pydantic's ``loc`` after the
    ``body``/``query``/``path``/``header``/``cookie`` prefix, so
    ``("body", "password")`` becomes ``password`` and a nested
    ``("body", "items", 0, "name")`` becomes ``name``. A location with no string
    element at all — a body that is not valid JSON — is reported under ``body``.
    """
    fields: dict[str, str] = {}
    for error in exc.errors():
        parts = [part for part in error.get("loc", ()) if isinstance(part, (str, int))]
        if parts and isinstance(parts[0], str) and parts[0] in _LOCATION_PREFIXES:
            parts = parts[1:]
        name = next((part for part in reversed(parts) if isinstance(part, str)), _UNNAMED_FIELD)
        fields.setdefault(name, str(error.get("msg", "invalid value")))
    return _envelope_response(
        422,
        ErrorCode.validation_error,
        VALIDATION_ERROR_MESSAGE,
        {"fields": fields},
    )


async def handle_data_error(request: Request, exc: DataError) -> JSONResponse:
    """Answer 422 when a submitted text value is one the store cannot encode.

    PostgreSQL refuses text it cannot encode — a NUL byte or a lone surrogate is what a
    request can produce — and the driver raises :class:`sqlalchemy.exc.DataError` from
    the write. That is a property of the value the caller sent, not a defect in this
    process, so it answers the same 422 ``validation_error`` the request schemas answer
    instead of the 500 the catch-all would give it (plan 0.7.3, 0.14.1: a refused input
    is a 4xx, never a 5xx with SQL in it).

    Neither the driver's message nor its parameters reach the body or the log: ``str(exc)``
    renders the statement with the rejected value (``[parameters: ('a\\x00b',)]``), so
    the WARNING line carries the method, the path and the exception class names alone,
    and the body carries the fixed sentence with empty ``details``.
    """
    logger.warning(
        "Unstorable value answering %s %s: %s: %s",
        request.method,
        request.url.path,
        type(exc).__name__,
        type(exc.orig).__name__,
    )
    return _envelope_response(422, ErrorCode.validation_error, UNSTORABLE_VALUE_MESSAGE)


async def handle_http_exception(_request: Request, exc: StarletteHTTPException) -> JSONResponse:
    """Render Starlette's own HTTP errors in the uniform envelope.

    The framework raises these before any route sees the request: an unknown path is a
    404 and a known path with the wrong method is a 405. Without this handler they
    answer ``{"detail": ...}``, which a client that parses the envelope cannot read.
    404 and 405 both carry ``not_found`` and the messages distinguish them, the
    framework's own headers are preserved so the ``Allow`` header survives a 405, and a
    status outside the :class:`ErrorCode` vocabulary is an ``internal_error``.
    """
    code, message = _HTTP_ERROR_RESPONSES.get(exc.status_code, _FRAMEWORK_ERROR_RESPONSE)
    headers = dict(exc.headers) if exc.headers else None
    return _envelope_response(exc.status_code, code, message, headers=headers)


async def handle_unhandled_exception(request: Request, exc: Exception) -> JSONResponse:
    """Answer 500 with the envelope, a fixed message and no traceback.

    Starlette re-raises a server error when no handler is installed for ``Exception``,
    so registering this one is what turns a bug into the envelope the client already
    parses. The body carries neither the exception's text nor a stack frame: an
    exception message can name a DSN with its password or a webhook URL, and a frame
    can name this code. The failure is logged once with the message redacted.
    """
    logger.error(
        "Unhandled error answering %s %s: %s: %s",
        request.method,
        request.url.path,
        type(exc).__name__,
        redact(str(exc)),
    )
    return _envelope_response(
        _SERVER_ERROR_STATUS, ErrorCode.internal_error, INTERNAL_ERROR_MESSAGE
    )


def _install_exception_handlers(app: FastAPI) -> None:
    """Register the five handlers that own the application's error contract.

    Starlette types a handler as taking ``Exception``, which a handler declared for
    one subclass does not satisfy under contravariance, so the four specific ones are
    cast at the registration site; each is only ever invoked for the class it is
    registered under, because Starlette looks handlers up by the exception's MRO.
    """
    app.add_exception_handler(AppError, cast(ExceptionHandler, handle_app_error))
    app.add_exception_handler(
        RequestValidationError, cast(ExceptionHandler, handle_validation_error)
    )
    app.add_exception_handler(DataError, cast(ExceptionHandler, handle_data_error))
    app.add_exception_handler(StarletteHTTPException, cast(ExceptionHandler, handle_http_exception))
    app.add_exception_handler(Exception, handle_unhandled_exception)


# ------------------------------------------------------------------------ middleware


def _with_headers(message: Message, headers: Iterable[tuple[str, str]]) -> Message:
    """Return a copy of a response start ``message`` carrying ``headers``.

    A header already present under the same name is replaced rather than duplicated,
    so a value the route chose can never appear beside the middleware's.
    """
    added = tuple(headers)
    replaced = {name.lower().encode("latin-1") for name, _ in added}
    raw: list[tuple[bytes, bytes]] = [
        (key, value) for key, value in message.get("headers", []) if key.lower() not in replaced
    ]
    raw.extend((name.lower().encode("latin-1"), value.encode("latin-1")) for name, value in added)
    return {**message, "headers": raw}


def _is_api_path(path: str) -> bool:
    """Whether ``path`` answers JSON under the API's own contract rather than as a document.

    It is what the SPA catch-all refuses to shadow, and it selects the API's header set —
    the four security headers plus ``Cache-Control: no-store`` — over the document's own.
    """
    return path == "/api" or path.startswith("/api/") or path == HEALTHZ_PATH


class SecurityHeadersMiddleware:
    """Add the hardening headers to every HTTP response and ``no-store`` to the API's.

    Every response carries the four :data:`SECURITY_HEADERS` — the SPA document and its
    assets, and the ``/api/*`` and ``/healthz`` JSON answers alike: a JSON body a browser
    tab fetched is still sniffed, framed and referred from, so the baseline does not stop
    at the document. Plan 0.14.2 names the first three for the dashboard;
    ``X-Frame-Options: DENY`` sits beside them as the frame refusal an engine that
    predates ``frame-ancestors`` still reads. The JSON answers under ``/api`` and
    ``/healthz`` additionally carry ``Cache-Control: no-store``
    (:data:`API_SECURITY_HEADERS`), because authenticated JSON carries host inventory,
    log lines, addresses and token last-four that no browser or intermediary may store.
    The SPA bundle keeps the cache policy its route chose — ``no-cache`` on the document,
    ``immutable`` on the hashed assets — because a header the set does not name is left
    untouched. A header already present under the same name is replaced, never
    duplicated. The middleware is pure ASGI: it never buffers a body and it passes every
    non-HTTP scope — the WebSocket routes — through untouched.
    """

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        headers = (
            API_SECURITY_HEADERS if _is_api_path(str(scope.get("path", ""))) else SECURITY_HEADERS
        )
        await self.app(scope, receive, _header_adding_send(send, headers))


def _header_adding_send(send: Send, headers: tuple[tuple[str, str], ...]) -> Send:
    """Return a ``send`` that adds ``headers`` to the response's start message."""

    async def wrapped(message: Message) -> None:
        if message["type"] == "http.response.start":
            message = _with_headers(message, headers)
        await send(message)

    return wrapped


def _cors_origins(scope: Scope) -> tuple[str, ...]:
    """The configured CORS origins for the app serving ``scope``, or none before startup.

    Settings are resolved in the lifespan — the factory cannot read them while the
    module is imported — so the list is read from the app state per request and is
    empty until they are resolved.
    """
    app = scope.get("app")
    settings = getattr(getattr(app, "state", None), "settings", None)
    origins = getattr(settings, "cors_origin_list", ())
    return tuple(str(origin) for origin in origins)


class DynamicCORSMiddleware:
    """Apply ``FLEETVIEW_CORS_ORIGINS`` once the settings have resolved.

    Starlette will not accept ``add_middleware`` after startup and the origin list is
    unknown when the stack is built, so this wrapper reads the resolved settings from
    the app state on each HTTP request and builds one
    :class:`starlette.middleware.cors.CORSMiddleware` around the same inner app the
    first time a non-empty list is seen. With no configured origins the request passes
    straight through: there is no CORS behaviour at all rather than one that allows
    nothing by accident.

    ``allow_credentials`` is enabled because the refresh cookie rides real
    cross-origin requests when the dashboard is served from another origin than the
    API, and the cookie is what makes the dashboard's session survive a reload.
    """

    def __init__(self, app: ASGIApp) -> None:
        self._app = app
        self._origins: tuple[str, ...] = ()
        self._cors: CORSMiddleware | None = None

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return
        cors = self._cors_for(scope)
        if cors is None:
            await self._app(scope, receive, send)
            return
        await cors(scope, receive, send)

    def _cors_for(self, scope: Scope) -> CORSMiddleware | None:
        origins = _cors_origins(scope)
        if origins == self._origins:
            return self._cors
        self._origins = origins
        self._cors = (
            CORSMiddleware(
                app=self._app,
                allow_origins=list(origins),
                allow_credentials=True,
                allow_methods=["*"],
                allow_headers=["*"],
            )
            if origins
            else None
        )
        return self._cors


def _user_id(user: object) -> str | None:
    """Return the primary key of the user row ``user`` carries, or ``None``.

    :func:`app.api.deps.get_current_user` stashes the ORM row on ``request.state.user``,
    and this access line is written after the request's session has closed: on every
    error path the session dependency rolls back, which expires the row's attributes and
    detaches it. Reading ``user.id`` there raises ``DetachedInstanceError`` — inside the
    middleware's ``finally``, after the response had already been sent — and would turn
    each failed authenticated request into an ASGI error plus a lost access line.

    The identity SQLAlchemy already holds for the row costs no round trip and survives
    the session closing, so that is what this reads for a mapped object; anything else
    (a plain stub a test stored there) is read through its own ``id`` attribute.
    """
    if user is None:
        return None
    try:
        identity = sa_inspect(user).identity
    except NoInspectionAvailable:
        identity = None
    candidate: object = identity[0] if identity else getattr(user, "id", None)
    if isinstance(candidate, int) and not isinstance(candidate, bool):
        return str(candidate)
    return None


def _principal_id(scope: Scope) -> str | None:
    """Return the authenticated principal id the request resolved, if any.

    :func:`app.api.deps.get_current_user` stashes the user row on ``request.state.user``,
    which lives in ``scope["state"]`` and is still readable after the handler returned.
    The id is the user's row id, never the token, the cookie or the address.
    """
    state = scope.get("state")
    if not isinstance(state, Mapping):
        return None
    user_id = _user_id(state.get("user"))
    if user_id is not None:
        return user_id
    principal = state.get("principal_id")
    if isinstance(principal, (str, int)) and not isinstance(principal, bool):
        return str(principal)
    return None


def _log_access(
    method: str,
    path: str,
    status_code: int,
    started: float,
    request_id: str,
    principal_id: str | None,
) -> None:
    """Write the access line for one request: no query string, no body, no header."""
    latency_ms = round((time.perf_counter() - started) * 1000.0, 1)
    logger.info(
        "%s %s -> %d in %.1f ms (request_id=%s, principal=%s)",
        method or "-",
        path or "-",
        status_code,
        latency_ms,
        request_id,
        principal_id or "-",
        extra={
            "request_id": request_id,
            "method": method,
            "path": path,
            "status": status_code,
            "latency_ms": latency_ms,
            "principal_id": principal_id,
        },
    )


class RequestLogMiddleware:
    """Mint a request id per request, return it, and log one access line.

    The id is a ULID (``X-Request-Id`` on the response) shared by the log line and the
    operator's bug report. It is published to the records the request produces through
    :data:`_CURRENT_REQUEST_ID` for exactly as long as the request is being served, so
    every router, service and worker record written inside it carries the same id, and
    it is cleared afterwards so no later work on the task inherits it. The access line
    carries the method, the path, the status, the latency in milliseconds and the
    authenticated principal id when a dependency resolved one — never the query string,
    which is where a browser socket handshake carries its single-use ticket, and never a
    request or response body (plan 0.14.1).
    """

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        request_id = new_ulid()
        started = time.perf_counter()
        status_code = _SERVER_ERROR_STATUS
        method = str(scope.get("method", ""))
        path = str(scope.get("path", ""))

        async def send_with_request_id(message: Message) -> None:
            nonlocal status_code
            if message["type"] == "http.response.start":
                status_code = int(message["status"])
                message = _with_headers(message, ((REQUEST_ID_HEADER, request_id),))
            await send(message)

        token = _CURRENT_REQUEST_ID.set(request_id)
        try:
            await self.app(scope, receive, send_with_request_id)
        finally:
            try:
                # An access line is observability, never part of the response: a failure
                # while writing it must not surface as an ASGI error on a request whose
                # answer has already gone out.
                _log_access(method, path, status_code, started, request_id, _principal_id(scope))
            except Exception as error:  # pragma: no cover - defensive
                logger.warning("Access log line could not be written: %s", type(error).__name__)
            finally:
                # Last, so the warning above still carries the request's id, and reached
                # whether the access line was written or the application raised.
                _CURRENT_REQUEST_ID.reset(token)


# ------------------------------------------------------------------------ API reference


def _mount_api_reference(app: FastAPI) -> None:
    """Add the admin-only ``GET /api/openapi.json`` schema endpoint.

    FastAPI's own documentation routes are switched off in :func:`create_app` for two
    reasons. Neither carried authentication: the schema and the Swagger page answered any
    anonymous caller, and the schema is the complete map of the API — every route, model,
    enum and the agent ingest contract — in a console that holds a shell on every managed
    host. And the built-in Swagger page loads ``swagger-ui-bundle`` and ``swagger-ui.css``
    from a public CDN with no integrity metadata, which puts third-party script in front
    of an authenticated session. No vendored Swagger assets and no dependency are added
    to replace it: ``docs/api.md`` is the published reference, and the schema itself is
    published here to the admin role through :data:`app.api.deps.AdminDep` like every
    other administrative endpoint — 401 without a bearer token and 403 for the operator
    and viewer roles (plan 0.7.3, 0.14.2).

    ``/api/docs`` and every other path under ``/api`` that no route claims reach the SPA
    catch-all instead, which answers the 404 ``not_found`` envelope rather than the
    dashboard document. The route is kept out of the document it serves
    (``include_in_schema=False``) because that document describes the data surface, and
    the document is built from the routes FastAPI has mounted, so a route added later
    appears in it without changing this function.
    """

    @app.get(OPENAPI_URL, include_in_schema=False, response_model=None)
    async def openapi_document(_user: AdminDep) -> JSONResponse:
        return JSONResponse(app.openapi())


# ---------------------------------------------------------------- SPA and static files


def _bundle_file(root: Path, relative: str) -> Path | None:
    """Return the bundle file ``relative`` names, or ``None`` when it is not one.

    The candidate is resolved and checked for containment in ``root``, so ``..``
    segments, an absolute path (``root / "/etc/passwd"`` is ``/etc/passwd``) and a
    symlink pointing out of the directory all fail to produce a file.
    """
    if not relative:
        return None
    try:
        candidate = (root / relative).resolve(strict=True)
    except (OSError, RuntimeError, ValueError):
        return None
    if not candidate.is_relative_to(root) or not candidate.is_file():
        return None
    return candidate


def _bundle_cache_control(relative: str) -> str:
    """Return the ``Cache-Control`` value for one file of the bundle."""
    if relative.startswith(ASSETS_PREFIX):
        return IMMUTABLE_CACHE_CONTROL
    return DOCUMENT_CACHE_CONTROL


def _not_found(message: str) -> AppError:
    """Build the ``not_found`` error every unreachable path raises."""
    return AppError(code=ErrorCode.not_found, message=message, status_code=404)


class _SpaRoute(APIRoute):
    """The SPA catch-all route: it answers ``GET`` and ``HEAD`` outside the API namespace.

    A ``HEAD`` request under ``/api``, ``/api/...`` or to ``/healthz`` belongs to the API's
    contract rather than to the dashboard. Declining it here, ahead of the method check the
    route would otherwise run, lets Starlette answer exactly as it did when the catch-all
    accepted ``GET`` alone: ``405`` carrying the matched route's ``Allow`` for a known path
    and the ``not_found`` envelope for an unknown one. Without the decline the catch-all
    would be the only full match for such a path and would answer the SPA document with
    ``200``, hiding that the resource does not answer ``HEAD``.

    Every other path answers ``HEAD`` with the status and headers of its ``GET`` and no
    body, so ``curl -sI`` on a client-side route reports the document a browser would
    receive.
    """

    def matches(self, scope: Scope) -> tuple[Match, Scope]:
        if (
            scope["type"] == "http"
            and scope.get("method") == "HEAD"
            and _is_api_path(str(scope.get("path", "")))
        ):
            return Match.NONE, {}
        return super().matches(scope)


def _mount_spa(app: FastAPI) -> None:
    """Add the catch-all ``GET`` and ``HEAD`` route that serves the built dashboard.

    Registered last — after the API routers, ``/healthz`` and the API reference route —
    so it cannot shadow any of them, because Starlette matches routes in registration
    order. The route is an :class:`_SpaRoute`, which declines a ``HEAD``
    under the API namespace so those paths keep the answers the API's own routes give
    them; a path under ``/api`` or ``/healthz`` that reaches this handler matched no
    route and raises ``not_found``, so an unknown API path answers the JSON envelope
    rather than the SPA document. A WebSocket handshake is a different scope type and
    never matches an HTTP route.

    A path that names a real file inside the bundle is served as that file; anything
    else inside the bundle's namespace is a client-side route (``/fleet``,
    ``/hosts/<id>``, ``/alerts``, ``/topology``, ``/uptime``, ``/settings`` and their
    nested paths) and answers ``index.html`` with ``Cache-Control: no-cache``. The
    bundle directory is the cached answer of :func:`app.services.health.static_root`, the
    first of :func:`app.services.health.bundle_candidates` that exists.
    """

    async def serve_spa(full_path: str, request: Request) -> Response:
        if _is_api_path(request.url.path):
            raise _not_found("the requested resource was not found")
        root = await health.static_root(request.app)
        if root is None:
            raise _not_found("the requested resource was not found")
        if full_path:
            file_path = await run_in_threadpool(_bundle_file, root, full_path)
            if file_path is not None:
                relative = file_path.relative_to(root).as_posix()
                return FileResponse(
                    file_path, headers={"Cache-Control": _bundle_cache_control(relative)}
                )
        document = await run_in_threadpool(_bundle_file, root, INDEX_DOCUMENT)
        if document is None:
            raise _not_found("the dashboard bundle has no index document")
        return FileResponse(document, headers={"Cache-Control": DOCUMENT_CACHE_CONTROL})

    # ``app.router`` rather than ``app.add_api_route``: only the router accepts a
    # ``route_class_override``, and the catch-all needs the custom route class to keep the
    # API namespace's answers under ``HEAD``. ``include_in_schema=False`` keeps the
    # catch-all out of the OpenAPI paths the same way a ``@app.get`` would.
    app.router.add_api_route(
        "/{full_path:path}",
        serve_spa,
        methods=["GET", "HEAD"],
        include_in_schema=False,
        response_model=None,
        route_class_override=_SpaRoute,
    )


# ------------------------------------------------------------------------ health check


def _mount_healthz(app: FastAPI) -> None:
    """Add ``GET /healthz``: the unauthenticated container readiness probe.

    It reports the five components separately (plan 0.10.1) and answers 503 only when
    PostgreSQL is unreachable: an unreachable InfluxDB degrades storage and is still
    200, because ingest, alerting and the audit trail do not stop for it. The report is
    :func:`app.services.health.compose_health_report`'s, the same composition the signed-in
    ``GET /api/v1/system/health`` publishes, with one difference: this probe sends the
    workers component without its per-job list, because it needs no sign-in and a job's
    error text can name a DSN, a table or a path (plan 0.4.7). Nothing here raises and no
    detail carries a DSN, a credential or a token.
    """

    @app.get(HEALTHZ_PATH, include_in_schema=False, response_model=None)
    async def healthz(request: Request) -> JSONResponse:
        report, database_ok = await health.compose_health_report(request.app, include_jobs=False)
        return JSONResponse(
            status_code=200 if database_ok else 503,
            content=report.model_dump(mode="json"),
        )


# ------------------------------------------------------------------------------ lifespan


def _resolve_settings(app: FastAPI) -> Settings:
    """Return the app's settings, resolving them from the environment once.

    ``create_app(settings=...)`` stores a configuration for tests; a process started
    by uvicorn passes none and the lifespan resolves it from the environment. Either
    way the resolved settings live on ``app.state.settings``, which the CORS middleware
    and the health probe read.
    """
    current = cast(Settings | None, app.state.settings)
    if current is None:
        current = get_settings()
        app.state.settings = current
    return current


async def _start_notifications() -> None:
    """Start the email and Slack workers; a failure is logged and startup continues.

    Called regardless of the startup PostgreSQL probe: the dispatcher touches no store
    until a delivery arrives, so it heals by itself once the store answers.
    """
    try:
        await notifications.start()
    except Exception as error:
        logger.warning(
            "Notification workers failed to start: %s: %s",
            type(error).__name__,
            redact(str(error)),
        )


async def _reconcile_uptime() -> None:
    """Repair the uptime intervals a crash or a restart left open (plan 0.7.4)."""
    try:
        async with db_session.session_scope() as session:
            repaired = await uptime.reconcile_open_intervals(session)
    except Exception as error:
        logger.warning(
            "Uptime interval reconciliation failed: %s: %s",
            type(error).__name__,
            redact(str(error)),
        )
        return
    if repaired:
        logger.info("Reconciled %d orphaned uptime interval(s) at startup", repaired)


async def _clear_presence_listener() -> None:
    """Detach the presence listener once the channels are closed (plan 0.7.4 shutdown)."""
    hub_registry.set_presence_listener(None)


async def _run_shutdown_step(
    label: str,
    step: Callable[[float], Awaitable[object]],
    deadline: float,
) -> None:
    """Run one shutdown step inside the remaining deadline, logging its failure.

    The step gets the smaller of what is left of the deadline and
    :data:`SHUTDOWN_STEP_SECONDS`, and ``asyncio.wait`` returns when that runs out
    whether or not the step finished: a close that hangs is cancelled and logged
    instead of holding the process open, and the steps after it still run. A step
    that raises is logged and does not stop the ones after it either.

    A step cancelled at its budget is waited for until it has finished unwinding, and
    only then does the next step start (:func:`_settle_cancelled_step`): a cancellation
    can arrive while the step is inside a database write, and a commit abandoned
    half-way leaves the session behind it stuck in progress and the write neither done
    nor undone. A step that honours cancellation unwinds at once, so this wait costs
    nothing in the ordinary case; it is one more step's share of what is left of the
    deadline, so a step that ignores cancellation cannot starve the steps that follow,
    and the deadline still caps the whole shutdown.
    """
    remaining = deadline - time.monotonic()
    budget = min(remaining, SHUTDOWN_STEP_SECONDS)
    if budget <= 0:
        logger.warning("Shutdown step %s skipped: the shutdown budget is spent", label)
        return
    task = asyncio.ensure_future(step(budget))
    done, _pending = await asyncio.wait({task}, timeout=budget)
    if not done:
        task.cancel()
        logger.warning("Shutdown step %s did not finish within its share of the budget", label)
        await _settle_cancelled_step(label, task, deadline)
        return
    if task.cancelled():
        return
    error = task.exception()
    if error is not None:
        logger.warning(
            "Shutdown step %s failed: %s: %s", label, type(error).__name__, redact(str(error))
        )


async def _settle_cancelled_step(label: str, task: asyncio.Task[object], deadline: float) -> None:
    """Wait, inside the deadline, for a cancelled shutdown step to finish unwinding.

    ``cancel()`` only requests that the step stop, so the task is still running when
    :func:`_run_shutdown_step` is handed back control: a step suspended in a commit has
    that commit cancelled and unwound over the next turns of the event loop, and the
    resource it was releasing is not released until it finishes. Waiting here is what
    keeps the guarantee the shutdown makes — that when it returns, nothing it started is
    still holding a transaction against a store it is about to close.

    The wait is at most one more step's share of what is left of the shutdown's own
    deadline, so a step that ignores cancellation altogether still cannot hold the process
    open past that deadline; an overrun is logged for an operator. The task's own
    cancellation is the expected outcome and is not logged, while a failure that escapes
    the cancelled step is logged exactly as for a step that fails without being cancelled.
    """
    settle = min(deadline - time.monotonic(), SHUTDOWN_STEP_SECONDS)
    if settle > 0:
        await asyncio.wait({task}, timeout=settle)
    if not task.done():
        logger.warning("Shutdown step %s ignored cancellation and is still running", label)
        return
    if task.cancelled():
        return
    error = task.exception()
    if error is not None:
        logger.warning(
            "Shutdown step %s failed while stopping: %s: %s",
            label,
            type(error).__name__,
            redact(str(error)),
        )


async def _shutdown(store: influx_client.InfluxStore) -> None:
    """Close everything the lifespan started, in reverse, inside one deadline.

    Every step runs even when the one before it failed or hung: a close that raises
    must not leak the resource behind the next one, and each step's wait is capped by
    :data:`SHUTDOWN_STEP_SECONDS` so one that hangs cannot spend the whole deadline.
    The order is the reverse of startup — in-flight work first, then the loops that
    start it, then the channels and streams that carry it, then the stores it reads
    and writes.
    """
    deadline = time.monotonic() + SHUTDOWN_BUDGET_SECONDS
    steps: tuple[tuple[str, Callable[[float], Awaitable[object]]], ...] = (
        ("deployments", lambda _budget: deployments.cancel_all()),
        (
            "scheduler",
            lambda budget: scheduler.stop(
                budget_seconds=min(budget, scheduler.DEFAULT_STOP_TIMEOUT)
            ),
        ),
        ("notifications", lambda _budget: notifications.stop()),
        (
            "agent_channels",
            lambda _budget: hub_registry.registry.close_all("backend_restart"),
        ),
        ("presence", lambda _budget: _clear_presence_listener()),
        ("realtime", lambda _budget: realtime.close_all(1012)),
        ("influx", lambda _budget: store.close()),
        ("database", lambda _budget: db_session.dispose_engine()),
    )
    for label, step in steps:
        await _run_shutdown_step(label, step, deadline)


#: Whether the startup heap has already been moved to CPython's permanent generation.
_gc_frozen: bool = False


def _freeze_startup_heap() -> None:
    """Move the objects that outlive startup into CPython's permanent generation, once.

    What the process holds once startup finishes is almost entirely permanent: the
    imported modules, pydantic's schema caches, SQLAlchemy's dialect registry, the
    settings, the connection pool. CPython's generational collector walks every tracked
    object on a full (generation 2) collection, so those objects are re-traversed every
    time the collector promotes a burst of short-lived ones — and a busy list read
    allocates thousands of models per request, which is exactly such a burst. Measured
    on ``GET /api/v1/alerts`` at 851 rows: 173,102 of 175,559 tracked objects were
    long-lived and every full collection cost 39-110 ms of event-loop time, a stall
    every concurrent request waits behind.

    ``gc.freeze()`` moves the objects that exist now into the permanent generation,
    which the collector counts but never traverses; everything allocated afterwards is
    collected normally. The same 60 requests then spent 5.3 ms in full collections
    rather than 346.7 ms, and the slowest request fell from 108.6 ms to 24.0 ms
    (plan 0.14.2: latency holds under load). A no-op after the first call, because a
    second freeze would pin whatever the process happened to allocate in between.
    """
    global _gc_frozen
    if _gc_frozen:
        return
    _gc_frozen = True
    collected = gc.collect()
    gc.freeze()
    logger.info(
        "Froze %d long-lived objects for the garbage collector after %d collected at startup",
        gc.get_freeze_count(),
        collected,
    )


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Start and stop everything that outlives a request (plan 0.7.4).

    Startup runs in dependency order: settings, then the root log handler and the log
    redaction filter in that order — the filter attaches to the handlers that exist
    when it runs, so the handler has to be there first, and both are in place before
    anything can log a credential — then the PostgreSQL probe, the InfluxDB bootstrap,
    the notification workers, then the uptime repair that needs the database, then the
    presence listener that turns a control-channel connect into a host's up interval,
    then the job scheduler last so no job runs against a half-initialised process.

    Nothing here raises because a store is down. A PostgreSQL that is unreachable at
    start leaves the process up so ``GET /healthz`` answers 503 and an operator can
    see why (plan 0.10.1) and only the uptime repair is skipped, since the liveness
    worker's first tick retries it; the notification workers start anyway, because
    they touch no store until a delivery arrives, so alert delivery resumes by itself
    once PostgreSQL returns. A failed InfluxDB bootstrap only marks storage degraded
    (plan 0.7.4: "failure marks storage degraded ... but does not stop the API").
    """
    _resolve_settings(app)
    configure_logging()
    install_log_redaction()

    db_ok = await db_session.check_database()
    if not db_ok:
        logger.warning(
            "PostgreSQL is unreachable at startup: skipping uptime reconciliation; /healthz "
            "reports 503 until it answers, and the notification workers start regardless "
            "and deliver once it answers"
        )

    store = influx_client.get_influx()
    await scheduler.bootstrap_influx(store)

    await _start_notifications()
    if db_ok:
        await _reconcile_uptime()

    hub_registry.set_presence_listener(presence.UptimePresenceListener())
    await health.static_root(app)
    await scheduler.start()
    # Everything the process will keep now exists, so this is the moment the collector's
    # long-lived set is final: freezing it here keeps every later full collection cheap.
    _freeze_startup_heap()
    try:
        yield
    finally:
        await _shutdown(store)


# ------------------------------------------------------------------------------ factory


def _route_modules() -> tuple[ModuleType, ...]:
    """Return every router module the :mod:`app.api` package publishes, in name order.

    A router module is a ``routes_*.py`` file under :mod:`app.api` — one per API domain
    under ``/api/v1`` (plan 0.8.1, and the ``app.api`` package docstring) — so a new
    surface reaches the app by adding its module and nothing else. Name order keeps the
    route table deterministic whatever order the filesystem lists the files in. A
    discovered module without a ``router`` is a broken router module: it raises rather
    than leaving that surface silently unmounted.
    """
    modules: list[ModuleType] = []
    for info in sorted(
        pkgutil.iter_modules(api_package.__path__, f"{api_package.__name__}."),
        key=lambda module_info: module_info.name,
    ):
        if info.ispkg or not info.name.rsplit(".", 1)[-1].startswith(_ROUTE_MODULE_PREFIX):
            continue
        module = importlib.import_module(info.name)
        if not hasattr(module, "router"):
            raise RuntimeError(
                f"{info.name} publishes no router: every {_ROUTE_MODULE_PREFIX}* module under "
                f"{api_package.__name__} must define one"
            )
        modules.append(module)
    return tuple(modules)


def create_app(settings: Settings | None = None) -> FastAPI:
    """Build the Fleetview application: routers, handlers, middleware and the SPA.

    The factory reads no setting, opens no connection and reads no data file, so it is
    safe to call while this module is imported. ``settings`` exists for tests: the
    process passes none and the lifespan resolves the configuration from the environment.
    """
    # FastAPI's own schema and documentation routes are off: neither was authenticated and
    # the Swagger page loaded third-party script from a CDN. :func:`_mount_api_reference`
    # publishes the schema to an admin caller instead.
    app = FastAPI(
        title=APP_TITLE,
        version=APP_VERSION,
        docs_url=None,
        openapi_url=None,
        redoc_url=None,
        swagger_ui_oauth2_redirect_url=None,
        lifespan=lifespan,
    )
    # ``static_root_resolved`` is the flag that makes the bundle lookup happen once: the
    # factory resolves no bundle path, because the build output need not exist yet, so
    # the lifespan or the first request resolves it and stores the outcome here.
    app.state.settings = settings
    app.state.static_root = None
    app.state.static_root_resolved = False

    for module in _route_modules():
        app.include_router(module.router, prefix=API_PREFIX)

    _install_exception_handlers(app)
    _mount_healthz(app)
    _mount_api_reference(app)
    _mount_spa(app)

    # The last middleware added is the outermost: the access log wraps the security
    # headers, which wrap CORS, which wraps compression, which wraps the routes and their
    # exception handlers. Compression sits innermost so every header the layers above add
    # — ``X-Request-Id``, the security headers, the CORS origin — is written onto the
    # response start message the compressed body travels under.
    app.add_middleware(
        GZipMiddleware,
        minimum_size=GZIP_MINIMUM_SIZE,
        compresslevel=GZIP_COMPRESSLEVEL,
    )
    app.add_middleware(DynamicCORSMiddleware)
    app.add_middleware(SecurityHeadersMiddleware)
    app.add_middleware(RequestLogMiddleware)
    return app


app = create_app()
