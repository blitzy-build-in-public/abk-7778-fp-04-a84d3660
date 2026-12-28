"""The Fleetview backend application: factory, lifespan, handlers and the SPA mount.

``app = create_app()`` is the ASGI application ``uvicorn app.main:app`` serves and
:func:`create_app` is the factory the tests build their own instance from. Importing
this module defines code and builds a route table and nothing else: no setting is
read, no store is touched, no connection is opened, no task is created and no file is
read, so ``python -c "import app.main"`` succeeds with an empty environment, which is
what the image build and the migration job rely on.

The pieces
----------
* **Routers.** The dashboard routers that exist in this tree are mounted under
  ``/api/v1``. Each keeps its own paths (``/auth``, ``/users``, ``/hosts``,
  ``/services``, ``/deployments``, ``/host-actions``) and its own role dependencies, so
  the role gate stays in ``app.api.deps`` and never in a handler.
* **One error contract.** Four handlers render every failure as
  ``{"error": {"code", "message", "details"}}``: :class:`app.schemas.common.AppError`,
  FastAPI's request validation, Starlette's own HTTP errors (an unknown path, a wrong
  method) and an unhandled exception. The ``AppError`` handler is also what puts a
  429's ``Retry-After`` header on the wire (plan 0.7.3).
* **Lifespan.** Settings and log redaction, the PostgreSQL probe, the InfluxDB
  bootstrap, the notification workers, the uptime repair and the job scheduler start
  in dependency order, and stop in reverse inside the 10-second SIGTERM budget
  (plan 0.7.4).
* **Middleware.** Pure-ASGI middleware for the request id and access log, the
  dashboard's security headers (plan 0.14.2) and CORS from the configured origins.
  Pure ASGI rather than ``BaseHTTPMiddleware`` because the latter buffers a streaming
  response and cannot be trusted around the WebSocket routes.
* **``GET /healthz``.** Unauthenticated readiness reporting database, storage, agent
  channels, workers and the dashboard bundle separately; it answers 503 only when
  PostgreSQL is unreachable (plan 0.10.1).
* **The SPA.** The built dashboard is served from the fixed :data:`STATIC_DIR` path
  with an ``index.html`` fallback for client-side routes, and never shadows an API
  path.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Mapping
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Final, cast

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, JSONResponse, Response
from sqlalchemy import inspect as sa_inspect
from sqlalchemy.exc import NoInspectionAvailable
from starlette.concurrency import run_in_threadpool
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.middleware.cors import CORSMiddleware
from starlette.types import ASGIApp, ExceptionHandler, Message, Receive, Scope, Send

from app.agent_hub import registry as hub_registry
from app.api import (
    routes_audit,
    routes_auth,
    routes_deployments,
    routes_hosts,
    routes_metrics,
    routes_services,
    routes_users,
)
from app.db import session as db_session
from app.influx import client as influx_client
from app.schemas.common import (
    AppError,
    ErrorCode,
    ErrorDetail,
    ErrorEnvelope,
    HealthComponent,
    new_ulid,
)
from app.schemas.system import HealthReport, WorkersHealth, WorkerStatus
from app.services import deployments, notifications, realtime, uptime
from app.settings import Settings, get_settings, install_log_redaction, redact
from app.workers import scheduler

__all__ = [
    "API_PREFIX",
    "APP_TITLE",
    "APP_VERSION",
    "HEALTHZ_PATH",
    "STATIC_DIR",
    "app",
    "create_app",
    "lifespan",
]

logger = logging.getLogger(__name__)

APP_TITLE: Final[str] = "Fleetview"
APP_VERSION: Final[str] = "1.0.0"

#: The versioned prefix every dashboard route is mounted under (plan 0.7.3).
API_PREFIX: Final[str] = "/api/v1"

#: The interactive docs sit under the same prefix so nothing unversioned shadows a
#: client-side route of the SPA. ReDoc and the OAuth2 redirect page are switched off in
#: :func:`create_app`: neither is part of the published surface (``docs/api.md``).
DOCS_URL: Final[str] = "/api/docs"
OPENAPI_URL: Final[str] = "/api/openapi.json"

#: The container readiness probe: unauthenticated, outside ``/api/v1``.
HEALTHZ_PATH: Final[str] = "/healthz"

#: Where the built dashboard lives inside the runtime image. A fixed path and not a
#: setting: plan 0.4.7 enumerates every environment variable this process reads and
#: adds none for the bundle, so the Dockerfile copies the SPA build here.
STATIC_DIR: Final[Path] = Path("/app/static")

#: The document served for ``/`` and for every client-side route, and the directory the
#: hashed bundle files live in.
INDEX_DOCUMENT: Final[str] = "index.html"
ASSETS_PREFIX: Final[str] = "assets/"

#: A file under ``/assets/`` carries a content hash in its name, so it can be cached
#: for a year; the document must be revalidated on every load or a deployment's new
#: asset names would never reach a returning browser.
IMMUTABLE_CACHE_CONTROL: Final[str] = "public, max-age=31536000, immutable"
DOCUMENT_CACHE_CONTROL: Final[str] = "no-cache"

#: The whole teardown shares one deadline of this length: uvicorn forwards SIGTERM and
#: the orchestrator stops the container 10 s later (plan 0.7.3), so every close step
#: gets a share of it rather than a budget of its own.
SHUTDOWN_BUDGET_SECONDS: Final[float] = 10.0

#: The most one close step may spend of that deadline. Without a per-step cap a single
#: close that hangs would consume the whole remaining budget and the steps after it
#: would be skipped, leaking the resources they were meant to release; with it, a hang
#: costs this much and the rest still run.
SHUTDOWN_STEP_SECONDS: Final[float] = 2.0

#: Fixed messages for the two failures whose text must not reach a client: an exception
#: message can name a DSN or a webhook URL, and a stack frame can name the code.
INTERNAL_ERROR_MESSAGE: Final[str] = "an unexpected error occurred"
VALIDATION_ERROR_MESSAGE: Final[str] = "the request failed validation"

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
    """Register the four handlers that own the application's error contract.

    Starlette types a handler as taking ``Exception``, which a handler declared for
    one subclass does not satisfy under contravariance, so the three specific ones are
    cast at the registration site; each is only ever invoked for the class it is
    registered under, because Starlette looks handlers up by the exception's MRO.
    """
    app.add_exception_handler(AppError, cast(ExceptionHandler, handle_app_error))
    app.add_exception_handler(
        RequestValidationError, cast(ExceptionHandler, handle_validation_error)
    )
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
    """Whether ``path`` answers JSON under the API's own contract rather than as a document."""
    return path == "/api" or path.startswith("/api/") or path == HEALTHZ_PATH


class SecurityHeadersMiddleware:
    """Add the dashboard's security headers to every non-API response (plan 0.14.2).

    The SPA document, its assets and every other non-API answer carry them; the
    ``/api/*`` and ``/healthz`` JSON responses do not, because nothing loads them as a
    document and the policy would constrain the interactive docs for no gain. The
    middleware is pure ASGI: it never buffers a body and it passes every non-HTTP
    scope — the WebSocket routes — through untouched.
    """

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or _is_api_path(str(scope.get("path", ""))):
            await self.app(scope, receive, send)
            return
        await self.app(scope, receive, _header_adding_send(send, SECURITY_HEADERS))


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
    operator's bug report. The access line carries the method, the path, the status,
    the latency in milliseconds and the authenticated principal id when a dependency
    resolved one — never the query string, which is where a browser socket handshake
    carries its single-use ticket, and never a request or response body (plan 0.14.1).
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

        try:
            await self.app(scope, receive, send_with_request_id)
        finally:
            # An access line is observability, never part of the response: a failure while
            # writing it must not surface as an ASGI error on a request whose answer has
            # already gone out.
            try:
                _log_access(method, path, status_code, started, request_id, _principal_id(scope))
            except Exception as error:  # pragma: no cover - defensive
                logger.warning("Access log line could not be written: %s", type(error).__name__)


# ---------------------------------------------------------------- SPA and static files


def _resolve_static_dir(directory: Path) -> Path | None:
    """Return ``directory`` resolved, or ``None`` when there is no bundle there."""
    try:
        resolved = directory.resolve(strict=True)
    except (OSError, RuntimeError, ValueError):
        return None
    return resolved if resolved.is_dir() else None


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


async def _static_root(app: FastAPI) -> Path | None:
    """Return the SPA bundle directory, resolving :data:`STATIC_DIR` once per app.

    The factory may not read the filesystem while this module is imported, so the
    first caller — the lifespan at startup, or a request in a test that runs without
    one — resolves the directory off the event loop and caches the outcome on the app
    state. Every later caller reads the cached value, so the directory is resolved
    once and never per request. A missing bundle is logged once, here, and the API is
    served without the SPA.
    """
    state = app.state
    if state.static_root_resolved:
        return cast(Path | None, state.static_root)
    root = await run_in_threadpool(_resolve_static_dir, STATIC_DIR)
    if root is None:
        logger.warning(
            "Dashboard bundle not found at %s: serving the API without the SPA", STATIC_DIR
        )
    state.static_root = root
    state.static_root_resolved = True
    return root


def _not_found(message: str) -> AppError:
    """Build the ``not_found`` error every unreachable path raises."""
    return AppError(code=ErrorCode.not_found, message=message, status_code=404)


def _mount_spa(app: FastAPI) -> None:
    """Add the catch-all GET route that serves the built dashboard.

    Registered last — after the API routers, ``/healthz`` and FastAPI's own docs
    routes — so it cannot shadow any of them, because Starlette matches routes in
    registration order. A path under ``/api`` or ``/healthz`` that reaches this
    handler matched no route and raises ``not_found``, so an unknown API path answers
    the JSON envelope rather than the SPA document. A WebSocket handshake is a
    different scope type and never matches a GET route.

    A path that names a real file inside the bundle is served as that file; anything
    else inside the bundle's namespace is a client-side route (``/fleet``,
    ``/hosts/<id>``, ``/alerts``, ``/topology``, ``/uptime``, ``/settings`` and their
    nested paths) and answers ``index.html`` with ``Cache-Control: no-cache``.
    """

    @app.get("/{full_path:path}", include_in_schema=False, response_model=None)
    async def serve_spa(full_path: str, request: Request) -> Response:
        if _is_api_path(request.url.path):
            raise _not_found("the requested resource was not found")
        root = await _static_root(request.app)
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


# ------------------------------------------------------------------------ health check


def _mount_healthz(app: FastAPI) -> None:
    """Add ``GET /healthz``: the unauthenticated container readiness probe.

    It reports the five components separately (plan 0.10.1) and answers 503 only when
    PostgreSQL is unreachable: an unreachable InfluxDB degrades storage and is still
    200, because ingest, alerting and the audit trail do not stop for it. Nothing here
    raises and no detail carries a DSN, a credential or a token.
    """

    @app.get(HEALTHZ_PATH, include_in_schema=False, response_model=None)
    async def healthz(request: Request) -> JSONResponse:
        # The two probes are independent and each bounded at two seconds, so they run
        # together: one stalled store then costs the probe two seconds, not four, and
        # the whole answer stays inside the three-second readiness budget.
        database_ok, influx_ok = await asyncio.gather(
            db_session.check_database(), _influx_reachable()
        )
        channels = hub_registry.stats()
        jobs: list[WorkerStatus] = scheduler.status()
        failing = [job.job for job in jobs if job.last_error is not None]
        root = await _static_root(request.app)
        report = HealthReport(
            database=HealthComponent(
                ok=database_ok,
                detail=None if database_ok else "database unreachable",
            ),
            influx=HealthComponent(
                ok=influx_ok,
                detail=None if influx_ok else "storage_unavailable",
            ),
            agent_channels=HealthComponent(
                ok=True,
                detail=f"{channels.get('connected', 0)} connected",
            ),
            workers=WorkersHealth(
                ok=not failing,
                detail=None if not failing else f"failing jobs: {', '.join(failing)}",
                jobs=jobs,
            ),
            static_bundle=HealthComponent(
                ok=root is not None,
                detail=None if root is not None else "dashboard bundle not found",
            ),
        )
        return JSONResponse(
            status_code=200 if database_ok else 503,
            content=report.model_dump(mode="json"),
        )


async def _influx_reachable() -> bool:
    """Report whether storage is usable for the health probe; a failure of any kind is ``False``.

    ``InfluxStore.ping`` already bounds itself and never raises, but resolving the
    store reads the settings on first use, so the probe is wrapped as well: a health
    endpoint that raises is worse than one that reports storage degraded.

    A reachable server is not enough: plan 0.7.4 has a bootstrap that cannot ensure the
    buckets or the rollup tasks mark storage degraded, and the store records that
    outcome in ``bootstrap_error``. The startup pass and the ``influx_tasks`` job both
    clear it, so the degradation heals on the first bootstrap that succeeds.
    """
    try:
        store = influx_client.get_influx()
        reachable = await store.ping()
    except Exception as error:
        logger.warning(
            "InfluxDB health probe failed: %s: %s", type(error).__name__, redact(str(error))
        )
        return False
    if not reachable:
        return False
    return store.bootstrap_error is None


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
    """Start the email and Slack workers; a failure is logged and startup continues."""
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
        return
    if task.cancelled():
        return
    try:
        error = task.exception()
    except asyncio.CancelledError:
        return
    if error is not None:
        logger.warning(
            "Shutdown step %s failed: %s: %s", label, type(error).__name__, redact(str(error))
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
        ("realtime", lambda _budget: realtime.close_all(1012)),
        ("influx", lambda _budget: store.close()),
        ("database", lambda _budget: db_session.dispose_engine()),
    )
    for label, step in steps:
        await _run_shutdown_step(label, step, deadline)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Start and stop everything that outlives a request (plan 0.7.4).

    Startup runs in dependency order: settings (so the log redaction filter is
    installed before anything can log a credential), the PostgreSQL probe, the
    InfluxDB bootstrap, the notification workers and the uptime repair that need the
    database, then the job scheduler last so no job runs against a half-initialised
    process.

    Nothing here raises because a store is down. A PostgreSQL that is unreachable at
    start leaves the process up so ``GET /healthz`` answers 503 and an operator can
    see why (plan 0.10.1), and a failed InfluxDB bootstrap only marks storage degraded
    (plan 0.7.4: "failure marks storage degraded ... but does not stop the API").
    """
    _resolve_settings(app)
    install_log_redaction()

    db_ok = await db_session.check_database()
    if not db_ok:
        logger.warning(
            "PostgreSQL is unreachable at startup: skipping uptime reconciliation and "
            "notification workers; /healthz reports 503 until it answers"
        )

    store = influx_client.get_influx()
    await scheduler.bootstrap_influx(store)

    if db_ok:
        await _start_notifications()
        await _reconcile_uptime()

    await _static_root(app)
    await scheduler.start()
    try:
        yield
    finally:
        await _shutdown(store)


# ------------------------------------------------------------------------------ factory


def create_app(settings: Settings | None = None) -> FastAPI:
    """Build the Fleetview application: routers, handlers, middleware and the SPA.

    The factory reads no setting, opens no connection and reads no file, so it is safe
    to call while this module is imported. ``settings`` exists for tests: the process
    passes none and the lifespan resolves the configuration from the environment.
    """
    app = FastAPI(
        title=APP_TITLE,
        version=APP_VERSION,
        docs_url=DOCS_URL,
        openapi_url=OPENAPI_URL,
        redoc_url=None,
        swagger_ui_oauth2_redirect_url=None,
        lifespan=lifespan,
    )
    # ``static_root_resolved`` is the flag that makes the bundle lookup happen once:
    # the factory may not touch the filesystem, so the lifespan or the first request
    # resolves it and stores the outcome here.
    app.state.settings = settings
    app.state.static_root = None
    app.state.static_root_resolved = False

    for module in (
        routes_auth,
        routes_users,
        routes_hosts,
        routes_metrics,
        routes_services,
        routes_deployments,
        routes_audit,
    ):
        app.include_router(module.router, prefix=API_PREFIX)

    _install_exception_handlers(app)
    _mount_healthz(app)
    _mount_spa(app)

    # The last middleware added is the outermost: the access log wraps the security
    # headers, which wrap CORS, which wraps the routes and their exception handlers.
    app.add_middleware(DynamicCORSMiddleware)
    app.add_middleware(SecurityHeadersMiddleware)
    app.add_middleware(RequestLogMiddleware)
    return app


app = create_app()
