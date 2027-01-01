"""Integration tests for ``app.api.routes_system`` over the shared fixture layer.

``GET /api/v1/system/health`` reports the database component from a real probe, and
``POST /api/v1/stream/tickets`` mints into the process-wide store against callers loaded
from real ``users`` rows — neither can be proved with a fake session alone. What is asserted
here over the schema the Alembic migrations build: the health report answers 200 for a
viewer with ``database.ok`` true from a real ``SELECT 1`` while a store that cannot be
reached reports ``storage_unavailable`` and still answers 200; the channel status is exactly
``{email: {enabled, from}, slack: {enabled}}`` for an admin and ``403`` for a viewer; a
viewer's ``stream`` ticket is consumable exactly once and then refused; a viewer is refused
a ``logs`` ticket while an operator gets one bound to the host and source it names; sixty
ticket mints a minute pass for one user while the sixty-first answers ``429 rate_limited``
with ``Retry-After`` and mints nothing; and no ticket value reaches a log record or a
response header.

The harness is the shared one in ``tests/conftest.py``: the schema is truncated around every
test, the application is ``app.main.create_app`` driven through ``httpx.ASGITransport``
inside its own lifespan, the hosts and accounts come from ``make_host``/``users`` and the
bearer headers from the real ``create_access_token`` through ``auth_headers``. The InfluxDB
store is conftest's ``fake_influx`` boundary double (degraded with ``fail()``), the agent
channel registry is ``fake_registry``, and the channel-status case builds a validated
``Settings`` carrying the SMTP and webhook credentials through ``settings_factory`` and
overrides the route's settings dependency, so the secrets the response must not echo are
really configured.
"""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest

from app import static_bundle
from app.api import routes_system as routes_system_module
from app.api.deps import get_settings_dep
from app.schemas.common import AppError, ErrorCode
from app.security.ratelimit import TICKETS_PER_USER, Limiter
from app.security.tickets import TicketResource, params_digest, tickets
from app.services import health as health_module
from app.services import notifications
from app.workers.scheduler import JOB_NOTIFICATIONS

pytestmark = pytest.mark.integration

HOST_NAME = "sim-host-a"
SOURCE_ID = "1"
CONTAINER_ID = "b" * 12

# The channel configuration the status route reports: the sender it echoes and the two
# credentials it must never echo.
SENDER = "alerts@fleetview.local"
SMTP_PASSWORD = "test-integration-mailer-credential-not-a-real"
WEBHOOK_URL = "https://hooks.slack.test/services/T000/B000/test-webhook-not-a-real"


@asynccontextmanager
async def _dispatcher_running(loops: Any) -> AsyncIterator[None]:
    """Run the notification dispatcher's workers for the duration of the block.

    ``no_background_loops`` suppresses the start the lifespan issues while the fixture is
    armed; unarming it for the block lets ``notifications.start()`` spawn the two workers
    exactly as the lifespan does, so the ``workers`` component is asserted healthy rather
    than reporting a dispatcher this test itself suppressed. Nothing is queued, so both
    workers wait on an empty queue and no SMTP server or webhook is contacted.
    """
    armed = loops.armed
    loops.armed = False
    try:
        await notifications.start()
        yield
    finally:
        await notifications.stop()
        loops.armed = armed


# --- GET /api/v1/system/health ---------------------------------------------------


async def test_health_probes_the_real_database_and_reports_a_degraded_store(
    client: httpx.AsyncClient,
    app_instance: Any,
    fake_influx: Any,
    viewer_headers: dict[str, str],
    no_background_loops: Any,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """A viewer reads all five components; PostgreSQL answers and the store is unavailable."""
    fake_influx.fail()
    # Both bundle candidates are replaced through the seam, so the report does not depend
    # on whether the checkout holds a frontend/dist build. The lifespan has already cached
    # a bundle root on the app state, so the cache is cleared for the patched candidates to
    # be the ones the next request resolves.
    monkeypatch.setattr(health_module, "bundle_candidates", lambda: (tmp_path,))
    app_instance.state.static_root_resolved = False

    async with _dispatcher_running(no_background_loops):
        response = await client.get("/api/v1/system/health", headers=viewer_headers)

    assert response.status_code == 200
    body = response.json()
    assert set(body) == {"database", "influx", "agent_channels", "workers", "static_bundle"}
    assert body["database"] == {"ok": True, "detail": None}
    assert body["influx"] == {"ok": False, "detail": "storage_unavailable"}
    assert set(body["agent_channels"]) == {"ok", "detail"}
    assert body["agent_channels"]["ok"] is True
    assert body["agent_channels"]["detail"].endswith(" connected")
    assert set(body["workers"]) == {"ok", "detail", "jobs"}
    assert body["workers"]["ok"] is True
    assert body["workers"]["detail"] is None
    for job in body["workers"]["jobs"]:
        assert set(job) == {"job", "last_run_at", "last_error"}
    assert body["workers"]["jobs"][-1]["job"] == JOB_NOTIFICATIONS
    assert body["static_bundle"] == {"ok": True, "detail": None}


async def test_health_and_healthz_resolve_the_bundle_root_once_per_app(
    client: httpx.AsyncClient,
    app_instance: Any,
    viewer_headers: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """The signed-in report reuses the cached bundle root instead of rescanning per request.

    The bundle resolution belongs to ``app.services.health.static_root``, which caches its
    answer on ``app.state``: the lifespan resolves it once, and every later health read —
    ``GET /api/v1/system/health`` and ``GET /healthz`` alike — takes the cached value. The
    cache is cleared here so the resolution this case counts is the one the next request
    performs with the patched candidate directory.
    """
    resolutions: list[tuple[Path, ...]] = []

    def _counting_find_bundle_root(candidates: Any) -> Path:
        resolutions.append(tuple(candidates))
        return tmp_path

    monkeypatch.setattr(health_module, "bundle_candidates", lambda: (tmp_path,))
    monkeypatch.setattr(static_bundle, "find_bundle_root", _counting_find_bundle_root)
    app_instance.state.static_root_resolved = False

    first = await client.get("/api/v1/system/health", headers=viewer_headers)
    second = await client.get("/api/v1/system/health", headers=viewer_headers)
    probe = await client.get("/healthz")

    assert first.status_code == 200
    assert second.status_code == 200
    assert probe.status_code == 200
    for response in (first, second, probe):
        assert response.json()["static_bundle"] == {"ok": True, "detail": None}
    assert len(resolutions) == 1, "the bundle root was searched more than once for one app"
    assert app_instance.state.static_root == tmp_path


async def test_health_requires_a_bearer_token(client: httpx.AsyncClient) -> None:
    """No token is 401 in the uniform envelope."""
    response = await client.get("/api/v1/system/health")

    assert response.status_code == 401
    assert response.json()["error"]["code"] == "unauthorized"


# --- GET /api/v1/settings/channels -----------------------------------------------


async def test_channel_status_serves_an_admin_and_refuses_a_viewer(
    client: httpx.AsyncClient,
    app_instance: Any,
    admin_headers: dict[str, str],
    viewer_headers: dict[str, str],
    settings_factory: Any,
) -> None:
    """An admin reads the two flags and the sender; a viewer is refused 403."""
    configured = settings_factory(
        smtp_from=SENDER,
        smtp_username="mailer",
        smtp_password=SMTP_PASSWORD,
        FLEETVIEW_SLACK_WEBHOOK_URL=WEBHOOK_URL,
    )
    app_instance.dependency_overrides[get_settings_dep] = lambda: configured

    admin = await client.get("/api/v1/settings/channels", headers=admin_headers)
    viewer = await client.get("/api/v1/settings/channels", headers=viewer_headers)

    assert admin.status_code == 200
    body = admin.json()
    assert set(body) == {"email", "slack"}
    assert set(body["email"]) == {"enabled", "from"}
    assert set(body["slack"]) == {"enabled"}
    assert body["email"] == {"enabled": True, "from": SENDER}
    assert body["slack"] == {"enabled": True}
    assert SMTP_PASSWORD not in admin.text
    assert WEBHOOK_URL not in admin.text
    assert viewer.status_code == 403
    assert viewer.json()["error"]["code"] == "forbidden"


# --- POST /api/v1/stream/tickets -------------------------------------------------


async def test_a_viewers_stream_ticket_is_consumable_exactly_once(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    users: Any,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The minted ticket is consumed once and the replay is refused; no log carries it."""
    viewer = await users.viewer()

    with caplog.at_level(logging.DEBUG, logger="app.api.routes_system"):
        response = await client.post(
            "/api/v1/stream/tickets",
            json={"resource": "stream"},
            headers=viewer_headers,
        )

    assert response.status_code == 201
    body = response.json()
    assert set(body) == {"ticket", "expires_at"}
    value = body["ticket"]
    assert all(value not in header for header in response.headers.values())
    assert value not in caplog.text

    consumed = await tickets.consume(value, user_id=viewer.id, resource=TicketResource.stream)
    assert consumed.user_id == viewer.id
    assert consumed.resource is TicketResource.stream

    with pytest.raises(AppError) as replay:
        await tickets.consume(value, user_id=viewer.id, resource=TicketResource.stream)
    assert replay.value.code is ErrorCode.unauthorized
    assert replay.value.message == "invalid or expired ticket"


async def test_a_viewer_is_refused_a_logs_ticket_that_an_operator_receives(
    client: httpx.AsyncClient,
    make_host: Any,
    viewer_headers: dict[str, str],
    operator_headers: dict[str, str],
    users: Any,
) -> None:
    """``logs`` needs ``operator+``, and the operator's ticket is bound to the host and source."""
    host, _token = await make_host(name=HOST_NAME)
    operator = await users.operator()
    params = {"host_id": host.id, "source_id": SOURCE_ID}
    payload: dict[str, object] = {"resource": "logs", "params": params}

    viewer = await client.post(
        "/api/v1/stream/tickets",
        json=payload,
        headers=viewer_headers,
    )
    minted = await client.post(
        "/api/v1/stream/tickets",
        json=payload,
        headers=operator_headers,
    )

    assert viewer.status_code == 403
    assert viewer.json()["error"]["code"] == "forbidden"
    assert minted.status_code == 201
    consumed = await tickets.consume(
        minted.json()["ticket"],
        user_id=operator.id,
        resource=TicketResource.logs,
        params=params,
    )
    assert consumed.params_digest == params_digest(params)


async def test_an_operator_mints_a_containers_ticket_for_a_real_host(
    client: httpx.AsyncClient,
    make_host: Any,
    operator_headers: dict[str, str],
    users: Any,
) -> None:
    """``containers`` needs ``operator+`` and binds the ticket to the host and container."""
    host, _token = await make_host(name=HOST_NAME)
    operator = await users.operator()
    params = {"host_id": host.id, "container_id": CONTAINER_ID}

    response = await client.post(
        "/api/v1/stream/tickets",
        json={"resource": "containers", "params": params},
        headers=operator_headers,
    )

    assert response.status_code == 201
    consumed = await tickets.consume(
        response.json()["ticket"],
        user_id=operator.id,
        resource=TicketResource.containers,
        params=params,
    )
    assert consumed.params_digest == params_digest(params)


def _frozen_clock() -> float:
    """Return one constant instant, so no bucket refills while a test runs."""
    return 1_000.0


async def test_the_sixty_first_ticket_mint_in_a_minute_is_rate_limited(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    operator_headers: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Sixty mints a minute pass per user and the sixty-first is ``429`` with ``Retry-After``.

    The limit is a dependency on the route and its limiter is replaced with one on a pinned
    clock — the same seam the search and terminal suites use on their own routers — so only
    the count decides the answer. The refused call mints nothing, and a second authenticating
    user's mint is answered ``201`` because the bucket is keyed on the principal.
    """
    monkeypatch.setattr(routes_system_module, "limiter", Limiter(clock=_frozen_clock))
    allowed, window = TICKETS_PER_USER
    assert (allowed, window) == (60, timedelta(minutes=1)), "the published ticket-mint limit"

    for _ in range(allowed):
        accepted = await client.post(
            "/api/v1/stream/tickets",
            json={"resource": "stream"},
            headers=viewer_headers,
        )
        assert accepted.status_code == 201, accepted.text
    assert len(tickets) == allowed

    refused = await client.post(
        "/api/v1/stream/tickets",
        json={"resource": "stream"},
        headers=viewer_headers,
    )

    assert refused.status_code == 429, refused.text
    assert refused.json()["error"]["code"] == ErrorCode.rate_limited.value
    assert 1 <= int(refused.headers["Retry-After"]) <= int(window.total_seconds())
    assert len(tickets) == allowed, "the refused mint added a ticket"

    other = await client.post(
        "/api/v1/stream/tickets",
        json={"resource": "stream"},
        headers=operator_headers,
    )
    assert other.status_code == 201, "another user's allowance is untouched"
