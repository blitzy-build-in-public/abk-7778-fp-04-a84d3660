"""Integration tests for ``app.api.routes_hosts`` against a real PostgreSQL 17 instance.

What is asserted here is the wire shape of the host's configuration routes, which two
contracts meet on: plan 0.7.3 publishes ``POST`` and ``PATCH`` on a host's log sources as
``{source}`` and the same two on its service checks as ``{check}``, the dashboard client
reads ``body.source`` and ``body.check``, and the two list routes and the ``DELETE`` stay
what the plan publishes for them — a flat array and an empty ``204``. A write answered flat
would leave the client reading nothing, so every write response is compared field by field
and its top level is held to its one wrapper key. The host edit is the same contract class:
plan 0.7.3 publishes ``PATCH /hosts/{id}`` as ``{host}`` and the dashboard client reads
``body.host``, so the route is held to its wrapper key and to the ``HostRead`` member list
the fleet list returns. Deleting a host that has recorded deployment history is held to the
same empty ``204`` and to leaving no host-scoped row behind — host, deployment target or
deployment — with the deployments removed ahead of the host row (plan 0.7.2).

The second contract is ``last_seen_size``: it has no column, so the handler reads the size
the agent reported from the inventory cache ``app.services.topology`` holds, through the
module's public ``latest_inventory`` accessor. A source created, then reported in an
inventory with ``size_bytes`` 48213, comes back from ``PATCH`` with ``last_seen_size``
48213 — the one test here that exercises the accessor and the wrapped write route
together.

Role enforcement is unchanged by the wrapper: a viewer token is refused ``403`` on both
create routes and a request with no ``Authorization`` header is ``401``, and neither
refusal writes a row. A duplicate log source name is ``409 conflict`` with one row left.

A PostgreSQL outage is the authentication dependency's answer to give: the ``users`` row
read behind every dashboard route is the first store access, so a connectivity failure
there answers ``503 storage_unavailable`` in the uniform envelope rather than escaping as
an unhandled ``500 internal_error`` (plan 0.3.3, 0.14.1), and any other error from the
same read still propagates.

The host routes also keep the realtime hub's known-host cache in step with the rows they
touch, because a browser subscribes to ``host:<id>`` and the hub will not accept an id it
has not been told exists. Listing, reading and creating a host mark it there and deleting
one forgets it, asserted through the hub's own ``unknown_host_ids`` gate, and
``reset_singletons`` clears the cache around each test so no entry crosses a test boundary.
Deleting a host forgets the ports and process name ``app.services.discovery`` remembered for
it in its own bounded process map as well, because that map is not part of the row cascade,
and ``reset_discovery_state`` clears it around each test.

The harness is the shared one in ``tests/conftest.py``: the schema is the one the Alembic
migrations build and it is truncated around every test, the requests go through the real
application with the shared bearer headers, and nothing here reaches InfluxDB or a control
channel — conftest's ``fake_influx`` answers the reads and its ``fake_registry`` answers
``config.sync`` with ``False`` for a host with no agent connection, which is the
stored-but-not-yet-applied case plan 0.4.2 publishes.

The last section covers the two host-action routes this router publishes beside the host
configuration: the on-demand service probe (``POST /hosts/{id}/probe`` — ``probe.run`` on
the host's control channel, plan 0.4.3, 0.7.5) and the operator-initiated log backfill
(``POST /hosts/{id}/log-sources/{sid}/read`` — ``logs.read``, plan 0.4.3, 0.7.5). Both are
additive to plan 0.7.3's endpoint table. Every frame the application sends is asserted
through ``fake_registry.sent``, and every audit outcome is read back from ``host_actions``:
a probe writes none ("no per-probe audit row", plan 0.4.3) and a backfill writes exactly
one ``logs.read`` row, ``ok``, ``denied`` or ``error``.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import threading
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest
import sqlalchemy as sa
from fastapi import FastAPI
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.agent_hub.protocol import FrameType
from app.api import deps as deps_module
from app.api import routes_hosts
from app.db.models import (
    Base,
    Deployment,
    DeploymentTarget,
    Host,
    HostAction,
    HostLabel,
    HostToken,
    LogSource,
    ServiceCheck,
)
from app.db.session import get_session
from app.schemas.agent import InventoryBlock, ListeningPort, LogSourceInfo, ProcessInfo
from app.schemas.common import ErrorCode
from app.schemas.logs import LogTailFrame
from app.security.ratelimit import Limiter
from app.security.tokens import MintedAgentToken, auth_failures
from app.services import actions, discovery, realtime, topology
from app.services import logs as logs_service
from tests.conftest import FakeAgentRegistry

pytestmark = pytest.mark.integration

NOW = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
HOST_NAME = "sim-host-a"

# The size the agent's inventory reports for the configured source.
REPORTED_SIZE = 48_213


@dataclass
class _Database:
    """The session, host and engine one test works with."""

    session: AsyncSession
    factory: async_sessionmaker[AsyncSession]
    engine: AsyncEngine
    host_id: str


@pytest.fixture(autouse=True)
def _fresh_topology() -> Iterator[None]:
    """Start and end each test with no cached inventory or remembered host ports."""
    topology.reset_topology()
    yield
    topology.reset_topology()


@pytest.fixture(autouse=True)
def _fresh_discovery_detections() -> Iterator[None]:
    """Start and end each test with no host's detection remembered by the discovery module."""
    discovery.reset_discovery_state()
    yield
    discovery.reset_discovery_state()


@pytest.fixture(autouse=True)
def _clean_log_store_module_state() -> Iterator[None]:
    """Start every test with no tail subscriber and no recorded partition gap."""
    logs_service._tail_subscribers.clear()
    logs_service._last_partition_gap = None
    yield
    logs_service._tail_subscribers.clear()
    logs_service._last_partition_gap = None


@pytest.fixture
async def database(
    db_session: AsyncSession,
    db_engine: AsyncEngine,
) -> _Database:
    """The shared session and engine over the migrated schema, with the one host they manage.

    The host is inserted with no ``host_tokens`` row, which is the state the token
    metadata reads null in: ``POST /hosts`` and rotation are the only writers of that row.
    """
    host_id = str(
        await db_session.scalar(sa.insert(Host).values(name=HOST_NAME).returning(Host.id))
    )
    await db_session.commit()
    return _Database(
        session=db_session,
        factory=async_sessionmaker(bind=db_engine, expire_on_commit=False),
        engine=db_engine,
        host_id=host_id,
    )


# --------------------------------------------------------------------------- helpers


def _inventory(source_id: int, path: str) -> InventoryBlock:
    """The inventory a host reports once it follows one configured log source."""
    return InventoryBlock(
        hostname=HOST_NAME,
        interfaces=[],
        listening_ports=[],
        connections=[],
        processes=[],
        units=[],
        containers=[],
        log_sources=[LogSourceInfo(id=str(source_id), path=path, size_bytes=REPORTED_SIZE)],
        systemd=False,
    )


# ------------------------------------------------------------------------------ hosts


async def test_patch_host_answers_the_host_wrapper(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    viewer_headers: dict[str, str],
    database: _Database,
) -> None:
    """``PATCH /hosts/{id}`` answers ``{host}``, as plan 0.7.3 publishes the edit."""

    patched = await client.request(
        "PATCH",
        f"/api/v1/hosts/{database.host_id}",
        json={"name": "sim-host-b", "labels": {"env": "prod"}, "disabled": True},
        headers=admin_headers,
    )

    assert patched.status_code == 200
    body = patched.json()
    assert list(body) == ["host"]
    host = body["host"]
    assert list(host) == [
        "id",
        "name",
        "status",
        "last_report_at",
        "report_interval_seconds",
        "clock_offset_ms",
        "agent_version",
        "token_last_four",
        "token_created_at",
        "token_revoked_at",
        "open_alerts",
        "labels",
    ]
    assert host["id"] == database.host_id
    assert host["name"] == "sim-host-b"
    assert host["status"] == "disabled"
    assert host["labels"] == {"env": "prod"}
    assert host["last_report_at"] is None
    # The fixture host was inserted with no ``host_tokens`` row, so its token
    # metadata reads null rather than a fabricated value.
    assert host["token_last_four"] is None
    assert host["token_created_at"] is None
    assert host["token_revoked_at"] is None

    listed = await client.request("GET", "/api/v1/hosts", headers=viewer_headers)
    assert listed.status_code == 200
    assert [row["name"] for row in listed.json()] == ["sim-host-b"]


@pytest.mark.parametrize(
    "body",
    [
        pytest.param(b'{"labels": {"k": "a\\u0000b"}}', id="nul-byte"),
        pytest.param(b'{"labels": {"k": "a\\ud800b"}}', id="lone-surrogate"),
    ],
)
async def test_patch_host_refuses_a_label_value_the_store_cannot_hold(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    database: _Database,
    body: bytes,
) -> None:
    """A label value PostgreSQL cannot hold is ``422`` naming ``labels``, not a ``500``.

    ``host_labels.value`` is a UTF-8 ``text`` column written verbatim, so a NUL byte (and
    a lone surrogate, which no UTF-8 encoding can carry) used to reach the driver and
    fail the ``INSERT`` as an unhandled ``500`` (QA-O002-F04-BACKEND-SCHEMA-CHARS). The
    body is sent as raw JSON text because a client's own JSON serialiser cannot encode a
    lone surrogate, while a JSON body can still carry one as the escape ``\ud800``.
    """
    seeded = await client.request(
        "PATCH",
        f"/api/v1/hosts/{database.host_id}",
        json={"labels": {"env": "prod"}},
        headers=admin_headers,
    )
    assert seeded.status_code == 200

    refused = await client.request(
        "PATCH",
        f"/api/v1/hosts/{database.host_id}",
        content=body,
        headers={**admin_headers, "Content-Type": "application/json"},
    )

    assert refused.status_code == 422
    error = refused.json()["error"]
    assert error["code"] == ErrorCode.validation_error.value
    assert set(error["details"]["fields"]) == {"labels"}

    rows = (
        (
            await database.session.execute(
                sa.select(HostLabel).where(HostLabel.host_id == database.host_id)
            )
        )
        .scalars()
        .all()
    )
    assert {row.key: row.value for row in rows} == {"env": "prod"}


def _utc_instant(value: object) -> datetime:
    """Parse a wire timestamp and hold it to the UTC offset the API publishes."""
    assert isinstance(value, str)
    moment = datetime.fromisoformat(value)
    assert moment.utcoffset() == timedelta(0)
    return moment


async def test_a_created_host_publishes_its_token_metadata_on_create_and_in_the_fleet_list(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    viewer_headers: dict[str, str],
    database: _Database,
) -> None:
    """The token's last four, creation instant and null revocation reach every host read."""

    created = await client.request(
        "POST",
        "/api/v1/hosts",
        json={"name": "sim-host-token", "labels": {"env": "prod"}},
        headers=admin_headers,
    )

    assert created.status_code == 201
    created_body = created.json()
    agent_token = created_body["agent_token"]
    created_host = created_body["host"]
    assert created_host["token_last_four"] == agent_token[-4:]
    created_at = _utc_instant(created_host["token_created_at"])
    assert created_host["token_revoked_at"] is None

    listed = await client.request("GET", "/api/v1/hosts", headers=viewer_headers)
    assert listed.status_code == 200
    listed_host = {row["id"]: row for row in listed.json()}[created_host["id"]]
    assert listed_host["token_last_four"] == agent_token[-4:]
    assert _utc_instant(listed_host["token_created_at"]) == created_at
    assert listed_host["token_revoked_at"] is None

    for host in (created_host, listed_host):
        assert "token_hash" not in host
        assert "token_digest" not in host
    for response in (created, listed):
        assert "$argon2id$" not in response.text


async def test_the_host_detail_carries_the_same_token_metadata_as_the_fleet_list(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    viewer_headers: dict[str, str],
    database: _Database,
) -> None:
    """``GET /hosts/{id}`` reads the token metadata in its own single statement."""

    created = await client.request(
        "POST",
        "/api/v1/hosts",
        json={"name": "sim-host-detail", "labels": {}},
        headers=admin_headers,
    )
    assert created.status_code == 201
    agent_token = created.json()["agent_token"]
    host_id = created.json()["host"]["id"]

    detail = await client.request("GET", f"/api/v1/hosts/{host_id}", headers=viewer_headers)

    assert detail.status_code == 200
    host = detail.json()["host"]
    assert host["token_last_four"] == agent_token[-4:]
    assert _utc_instant(host["token_created_at"]) == _utc_instant(
        created.json()["host"]["token_created_at"]
    )
    assert host["token_revoked_at"] is None
    assert "token_hash" not in host
    assert "$argon2id$" not in detail.text


async def test_rotating_the_agent_token_changes_the_listed_token_metadata(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    viewer_headers: dict[str, str],
    database: _Database,
) -> None:
    """Rotation rewrites the host's one token row; the fleet list shows the new metadata."""
    created = await client.request(
        "POST",
        "/api/v1/hosts",
        json={"name": "sim-host-rotated", "labels": {}},
        headers=admin_headers,
    )
    assert created.status_code == 201
    created_body = created.json()
    host_id = created_body["host"]["id"]
    first_token = created_body["agent_token"]
    first_created_at = _utc_instant(created_body["host"]["token_created_at"])

    listed = await client.request("GET", "/api/v1/hosts", headers=viewer_headers)
    before = {row["id"]: row for row in listed.json()}[host_id]
    assert before["token_last_four"] == first_token[-4:]
    assert _utc_instant(before["token_created_at"]) == first_created_at
    assert before["token_revoked_at"] is None

    rotated = await client.request("POST", f"/api/v1/hosts/{host_id}/token", headers=admin_headers)
    assert rotated.status_code == 200
    assert list(rotated.json()) == ["agent_token"]
    second_token = rotated.json()["agent_token"]

    listed_again = await client.request("GET", "/api/v1/hosts", headers=viewer_headers)
    assert listed_again.status_code == 200
    after = {row["id"]: row for row in listed_again.json()}[host_id]
    # The metadata is the rotated token's rather than a stale copy of the first one:
    # the creation instant moved and the last four tracks the token just returned.
    assert after["token_last_four"] == second_token[-4:]
    second_created_at = _utc_instant(after["token_created_at"])
    assert second_created_at > first_created_at
    assert after["token_revoked_at"] is None
    assert "token_hash" not in after
    assert "$argon2id$" not in listed_again.text


# ------------------------------------------------------------------------ log sources


async def test_post_log_source_answers_the_source_wrapper(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    database: _Database,
) -> None:
    """201 with ``{"source": {...}}`` and no flat member at the top level."""

    response = await client.request(
        "POST",
        f"/api/v1/hosts/{database.host_id}/log-sources",
        json={
            "name": "nginx-error",
            "path": "/var/log/nginx/error.log",
            "allowed_root": "/var/log",
        },
        headers=admin_headers,
    )

    assert response.status_code == 201
    body = response.json()
    assert list(body) == ["source"]
    source = body["source"]
    assert list(source) == [
        "id",
        "name",
        "path",
        "allowed_root",
        "enabled",
        "last_seen_size",
        "rejection_reason",
    ]
    assert isinstance(source["id"], int)
    assert {key: source[key] for key in source if key != "id"} == {
        "name": "nginx-error",
        "path": "/var/log/nginx/error.log",
        "allowed_root": "/var/log",
        "enabled": True,
        "last_seen_size": None,
        "rejection_reason": None,
    }


async def test_patch_log_source_answers_the_wrapper_with_the_reported_size(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    database: _Database,
) -> None:
    """The wrapper carries the agent-reported inventory size, read through the accessor."""
    source_path = "/var/log/nginx/access.log"
    created = await client.request(
        "POST",
        f"/api/v1/hosts/{database.host_id}/log-sources",
        json={"name": "nginx-access", "path": source_path, "allowed_root": "/var/log"},
        headers=admin_headers,
    )
    assert created.status_code == 201
    source_id = created.json()["source"]["id"]

    topology.record_inventory(
        database.host_id,
        _inventory(source_id, source_path),
        host_name=HOST_NAME,
        host_status="up",
        last_report_at=NOW,
    )

    updated = await client.request(
        "PATCH",
        f"/api/v1/hosts/{database.host_id}/log-sources/{source_id}",
        json={"enabled": False},
        headers=admin_headers,
    )

    assert updated.status_code == 200
    assert updated.json() == {
        "source": {
            "id": source_id,
            "name": "nginx-access",
            "path": source_path,
            "allowed_root": "/var/log",
            "enabled": False,
            "last_seen_size": REPORTED_SIZE,
            "rejection_reason": None,
        }
    }


async def test_list_log_sources_answers_the_flat_array(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    viewer_headers: dict[str, str],
    database: _Database,
) -> None:
    """The list route is not wrapped: a viewer reads the rows of the flat array."""
    created = await client.request(
        "POST",
        f"/api/v1/hosts/{database.host_id}/log-sources",
        json={
            "name": "nginx-error",
            "path": "/var/log/nginx/error.log",
            "allowed_root": "/var/log",
        },
        headers=admin_headers,
    )
    source_id = created.json()["source"]["id"]

    listed = await client.request(
        "GET",
        f"/api/v1/hosts/{database.host_id}/log-sources",
        headers=viewer_headers,
    )

    assert listed.status_code == 200
    assert listed.json() == [
        {
            "id": source_id,
            "name": "nginx-error",
            "path": "/var/log/nginx/error.log",
            "allowed_root": "/var/log",
            "enabled": True,
            "last_seen_size": None,
            "rejection_reason": None,
        }
    ]


async def test_a_duplicate_log_source_name_is_a_conflict_and_leaves_one_row(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    database: _Database,
) -> None:
    path = f"/api/v1/hosts/{database.host_id}/log-sources"
    payload = {
        "name": "nginx-error",
        "path": "/var/log/nginx/error.log",
        "allowed_root": "/var/log",
    }

    first = await client.request("POST", path, json=payload, headers=admin_headers)
    second = await client.request("POST", path, json=payload, headers=admin_headers)

    assert first.status_code == 201
    assert second.status_code == 409
    assert second.json()["error"]["code"] == "conflict"
    listed = await client.request("GET", path, headers=admin_headers)
    assert [row["name"] for row in listed.json()] == ["nginx-error"]


async def test_patching_a_log_source_that_does_not_exist_is_not_found(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    database: _Database,
) -> None:

    response = await client.request(
        "PATCH",
        f"/api/v1/hosts/{database.host_id}/log-sources/999999",
        json={"enabled": False},
        headers=admin_headers,
    )

    assert response.status_code == 404
    assert response.json()["error"]["code"] == "not_found"


# --------------------------------------------------------------------- service checks


async def test_service_checks_are_wrapped_on_write_and_flat_on_list(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    viewer_headers: dict[str, str],
    database: _Database,
) -> None:
    """POST and PATCH answer ``{check}``, GET answers the flat array and DELETE ``204``."""
    path = f"/api/v1/hosts/{database.host_id}/service-checks"

    created = await client.request(
        "POST",
        path,
        json={
            "kind": "http",
            "target": "127.0.0.1",
            "port": 80,
            "path": "/health",
            "interval_seconds": 30,
        },
        headers=admin_headers,
    )

    assert created.status_code == 201
    body = created.json()
    assert list(body) == ["check"]
    check = body["check"]
    assert list(check) == ["id", "kind", "target", "port", "path", "interval_seconds"]
    assert isinstance(check["id"], int)
    assert {key: check[key] for key in check if key != "id"} == {
        "kind": "http",
        "target": "127.0.0.1",
        "port": 80,
        "path": "/health",
        "interval_seconds": 30,
    }
    check_id = check["id"]

    updated = await client.request(
        "PATCH",
        f"{path}/{check_id}",
        json={"interval_seconds": 120},
        headers=admin_headers,
    )

    assert updated.status_code == 200
    assert updated.json() == {"check": {**check, "interval_seconds": 120}}

    listed = await client.request("GET", path, headers=viewer_headers)
    assert listed.status_code == 200
    assert listed.json() == [{**check, "interval_seconds": 120}]

    deleted = await client.request("DELETE", f"{path}/{check_id}", headers=admin_headers)
    assert deleted.status_code == 204
    assert deleted.content == b""

    emptied = await client.request("GET", path, headers=admin_headers)
    assert emptied.status_code == 200
    assert emptied.json() == []


# -------------------------------------------------------------------------- role gates


@pytest.mark.parametrize(
    ("suffix", "payload"),
    [
        pytest.param(
            "log-sources",
            {"name": "app", "path": "/var/log/app.log", "allowed_root": "/var/log"},
            id="log-sources",
        ),
        pytest.param(
            "service-checks",
            {"kind": "tcp", "target": "10.0.0.5", "port": 5432},
            id="service-checks",
        ),
    ],
)
async def test_a_viewer_is_forbidden_on_a_host_config_write(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    database: _Database,
    suffix: str,
    payload: dict[str, object],
) -> None:
    """The admin-only role of both create routes is unchanged by the wrapper, and writes nothing."""
    path = f"/api/v1/hosts/{database.host_id}/{suffix}"

    response = await client.request("POST", path, json=payload, headers=viewer_headers)

    assert response.status_code == 403
    assert response.json()["error"]["code"] == "forbidden"
    listed = await client.request("GET", path, headers=viewer_headers)
    assert listed.json() == []


@pytest.mark.parametrize(
    ("suffix", "payload"),
    [
        pytest.param(
            "log-sources",
            {"name": "app", "path": "/var/log/app.log", "allowed_root": "/var/log"},
            id="log-sources",
        ),
        pytest.param(
            "service-checks",
            {"kind": "tcp", "target": "10.0.0.5", "port": 5432},
            id="service-checks",
        ),
    ],
)
async def test_a_host_config_write_without_a_bearer_token_is_unauthorized(
    client: httpx.AsyncClient,
    database: _Database,
    suffix: str,
    payload: dict[str, object],
) -> None:
    path = f"/api/v1/hosts/{database.host_id}/{suffix}"

    response = await client.request("POST", path, json=payload)

    assert response.status_code == 401
    assert response.json()["error"]["code"] == "unauthorized"


# --------------------------------------------- post-commit side effects: tail streams
#
# A disabled, repointed or deleted log source must end the live tail streams following
# it with the documented ``{"type": "end", "reason": "source removed"}`` frame (plan
# 0.10.2 row 6, negative case). ``app.services.logs.tail_frames`` is driven here exactly
# as the tail socket consumes it, and ``notify_source_removed`` returning the number of
# streams it ended is asserted through the INFO line the router logs.


@asynccontextmanager
async def _live_tail(
    host_id: str, source_id: int
) -> AsyncIterator[tuple[AsyncIterator[LogTailFrame], asyncio.Task[LogTailFrame]]]:
    """Open one live tail reader on a source and yield it with its pending first frame.

    The subscription is registered when the generator first runs, so the helper waits
    until ``subscriber_count`` sees it before yielding: a removal issued before that
    would find nobody to tell. Closing the generator on the way out unsubscribes it, so
    no stream outlives its test.
    """
    stream = logs_service.tail_frames(host_id, source_id)
    reader: asyncio.Task[LogTailFrame] = asyncio.create_task(anext(stream))
    try:
        # One turn of the loop runs the reader up to its first wait; the second is slack.
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        subscribed = logs_service.subscriber_count(host_id, source_id)
        assert subscribed == 1, "the tail reader did not subscribe"
        yield stream, reader
    finally:
        if not reader.done():
            reader.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await reader
        await stream.aclose()


async def _create_log_source(
    client: httpx.AsyncClient,
    database: _Database,
    headers: dict[str, str],
    *,
    name: str,
    path: str,
    allowed_root: str = "/var/log",
) -> int:
    """Create one log source through the API and return its id."""
    created = await client.request(
        "POST",
        f"/api/v1/hosts/{database.host_id}/log-sources",
        json={"name": name, "path": path, "allowed_root": allowed_root},
        headers=headers,
    )
    assert created.status_code == 201
    return int(created.json()["source"]["id"])


def _notify_records(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    """Return the records the router's source-removal notification logged."""
    return [record for record in caplog.records if "log tail streams ended" in record.getMessage()]


async def test_disabling_a_log_source_ends_its_tail_stream_with_source_removed(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    database: _Database,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """``PATCH ... {"enabled": false}`` ends the open tail and logs how many it told."""
    source_id = await _create_log_source(
        client,
        database,
        admin_headers,
        name="nginx-access",
        path="/var/log/nginx/access.log",
    )

    with caplog.at_level(logging.INFO, logger="app.api.routes_hosts"):
        async with _live_tail(database.host_id, source_id) as (stream, reader):
            patched = await client.request(
                "PATCH",
                f"/api/v1/hosts/{database.host_id}/log-sources/{source_id}",
                json={"enabled": False},
                headers=admin_headers,
            )
            assert patched.status_code == 200
            assert patched.json()["source"]["enabled"] is False

            frame = await asyncio.wait_for(reader, timeout=5)
            assert frame.type == "end"
            assert frame.reason == "source removed"
            with pytest.raises(StopAsyncIteration):
                await anext(stream)

    records = _notify_records(caplog)
    assert [record.getMessage() for record in records] == [
        "log tail streams ended for removed source: 1 stream(s)"
    ]
    assert getattr(records[0], "host_id", None) == database.host_id
    assert getattr(records[0], "source_id", None) == source_id


async def test_repointing_a_log_source_ends_its_tail_stream_with_source_removed(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    database: _Database,
) -> None:
    """A path change inside the allowed root is a removal for anyone tailing the source."""
    source_id = await _create_log_source(
        client, database, admin_headers, name="app", path="/var/log/app.log"
    )

    async with _live_tail(database.host_id, source_id) as (stream, reader):
        patched = await client.request(
            "PATCH",
            f"/api/v1/hosts/{database.host_id}/log-sources/{source_id}",
            json={"path": "/var/log/other.log"},
            headers=admin_headers,
        )
        assert patched.status_code == 200
        assert patched.json()["source"]["path"] == "/var/log/other.log"

        frame = await asyncio.wait_for(reader, timeout=5)
        assert frame.type == "end"
        assert frame.reason == "source removed"
        with pytest.raises(StopAsyncIteration):
            await anext(stream)


async def test_deleting_a_host_ends_the_tail_streams_of_its_log_sources(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    database: _Database,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """``DELETE /hosts/{id}`` tells every source's streams and logs each returned count."""
    first = await _create_log_source(
        client,
        database,
        admin_headers,
        name="nginx-access",
        path="/var/log/nginx/access.log",
    )
    second = await _create_log_source(
        client,
        database,
        admin_headers,
        name="nginx-error",
        path="/var/log/nginx/error.log",
    )

    with caplog.at_level(logging.INFO, logger="app.api.routes_hosts"):
        async with (
            _live_tail(database.host_id, first) as (first_stream, first_reader),
            _live_tail(database.host_id, second) as (second_stream, second_reader),
        ):
            deleted = await client.request(
                "DELETE",
                f"/api/v1/hosts/{database.host_id}",
                headers=admin_headers,
            )
            assert deleted.status_code == 204
            assert deleted.content == b""

            for stream, reader in (
                (first_stream, first_reader),
                (second_stream, second_reader),
            ):
                frame = await asyncio.wait_for(reader, timeout=5)
                assert frame.type == "end"
                assert frame.reason == "source removed"
                with pytest.raises(StopAsyncIteration):
                    await anext(stream)

    logged = {record.source_id: record.getMessage() for record in _notify_records(caplog)}
    assert logged == {
        first: "log tail streams ended for removed source: 1 stream(s)",
        second: "log tail streams ended for removed source: 1 stream(s)",
    }


async def test_a_patch_that_neither_disables_nor_repoints_leaves_the_tail_open(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    database: _Database,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Re-enabling an enabled source, or repeating its path, ends no live stream."""
    path = "/var/log/app.log"
    source_id = await _create_log_source(client, database, admin_headers, name="app", path=path)

    with caplog.at_level(logging.INFO, logger="app.api.routes_hosts"):
        async with _live_tail(database.host_id, source_id) as (_stream, reader):
            for payload in ({"enabled": True}, {"path": path}):
                patched = await client.request(
                    "PATCH",
                    f"/api/v1/hosts/{database.host_id}/log-sources/{source_id}",
                    json=payload,
                    headers=admin_headers,
                )
                assert patched.status_code == 200
                await asyncio.sleep(0)
                await asyncio.sleep(0)
                assert not reader.done()
            assert logs_service.subscriber_count(database.host_id, source_id) == 1

    assert _notify_records(caplog) == []


# --------------------------------------- post-commit side effects: config.sync push
#
# The row is committed before the configuration is pushed, so a push that times out or
# is refused must not turn the stored write into a failed request (plan 0.4.2). An
# offline host is the ordinary case and stays silent; any other ``AppError`` is logged
# as one warning naming the host and the error code (plan 0.14.1).


@pytest.mark.parametrize(
    ("code", "message", "warns"),
    [
        pytest.param(
            ErrorCode.agent_error,
            "agent did not answer within 10.0s",
            True,
            id="agent-error",
        ),
        pytest.param(ErrorCode.agent_offline, "agent offline", False, id="agent-offline"),
    ],
)
async def test_a_stored_log_source_stands_when_the_config_sync_push_fails(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    database: _Database,
    fake_registry: FakeAgentRegistry,
    caplog: pytest.LogCaptureFixture,
    code: ErrorCode,
    message: str,
    warns: bool,
) -> None:
    """201 with the stored source whatever the push did, warning only off-line excluded."""
    if code is ErrorCode.agent_offline:
        fake_registry.expect_offline(database.host_id)
    else:
        fake_registry.expect_error("config.sync", message)

    with caplog.at_level(logging.WARNING, logger="app.api.routes_hosts"):
        response = await client.request(
            "POST",
            f"/api/v1/hosts/{database.host_id}/log-sources",
            json={"name": "app", "path": "/var/log/app.log", "allowed_root": "/var/log"},
            headers=admin_headers,
        )

    assert response.status_code == 201
    assert response.json()["source"]["name"] == "app"
    listed = await client.request(
        "GET",
        f"/api/v1/hosts/{database.host_id}/log-sources",
        headers=admin_headers,
    )
    assert [row["name"] for row in listed.json()] == ["app"]

    warnings = [record for record in caplog.records if record.levelno >= logging.WARNING]
    if not warns:
        assert warnings == []
        return
    assert len(warnings) == 1
    record = warnings[0]
    assert database.host_id in record.getMessage()
    assert str(code) in record.getMessage()
    assert getattr(record, "host_id", None) == database.host_id
    assert getattr(record, "error_code", None) == str(code)


async def test_a_refused_log_source_surfaces_on_the_reads_and_warns_with_the_count_only(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    database: _Database,
    fake_registry: FakeAgentRegistry,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A push the agent accepted with one refusal marks that row and logs no path.

    The agent answers ``{"applied": true, "rejected": [...]}`` when it refused an entry
    and applied the rest (plan 0.4.3). The control plane records that answer, marks the
    refused row with the agent's bounded refusal text on the list and on the ``PATCH``
    answer, leaves its accepted sibling null, and logs exactly one warning naming the
    host and the number of refused entries — never a path and never a payload member
    (plan 0.14.1). A later push the agent accepts clears the mark.
    """
    fake_registry.expect("config.sync", {"applied": True, "log_sources": 1})
    refused_id = await _create_log_source(
        client,
        database,
        admin_headers,
        name="app",
        path="/var/log/app.log",
    )
    reason = 'log_sources[0].path "/etc/passwd" is outside the locally granted roots ["/var/log"]'

    fake_registry.expect(
        "config.sync",
        {
            "applied": True,
            "log_sources": 2,
            "deployment_targets": 0,
            "service_checks": 0,
            "rejected": [
                {"list": "log_sources", "index": 0, "id": str(refused_id), "reason": reason}
            ],
        },
    )
    with caplog.at_level(logging.WARNING, logger="app.api.routes_hosts"):
        created = await client.request(
            "POST",
            f"/api/v1/hosts/{database.host_id}/log-sources",
            json={"name": "escaped", "path": "/etc/passwd", "allowed_root": "/etc"},
            headers=admin_headers,
        )
    assert created.status_code == 201
    accepted_id = int(created.json()["source"]["id"])
    assert created.json()["source"]["rejection_reason"] is None

    listed = await client.request(
        "GET",
        f"/api/v1/hosts/{database.host_id}/log-sources",
        headers=admin_headers,
    )
    rows = {row["id"]: row for row in listed.json()}
    assert rows[refused_id]["rejection_reason"] == reason
    assert rows[accepted_id]["rejection_reason"] is None

    warnings = [record for record in caplog.records if record.levelno >= logging.WARNING]
    assert len(warnings) == 1
    message = warnings[0].getMessage()
    assert database.host_id in message
    assert "1" in message
    assert "/etc/passwd" not in message
    assert "log_sources[0].path" not in message
    assert getattr(warnings[0], "host_id", None) == database.host_id
    assert getattr(warnings[0], "rejected", None) == 1

    fake_registry.expect(
        "config.sync",
        {
            "applied": True,
            "log_sources": 2,
            "rejected": [
                {"list": "log_sources", "index": 1, "id": str(accepted_id), "reason": reason}
            ],
        },
    )
    patched = await client.request(
        "PATCH",
        f"/api/v1/hosts/{database.host_id}/log-sources/{accepted_id}",
        json={"enabled": False},
        headers=admin_headers,
    )
    assert patched.status_code == 200
    assert patched.json()["source"]["rejection_reason"] == reason

    fake_registry.expect("config.sync", {"applied": True, "log_sources": 2})
    cleared = await client.request(
        "PATCH",
        f"/api/v1/hosts/{database.host_id}/log-sources/{accepted_id}",
        json={"enabled": True},
        headers=admin_headers,
    )
    assert cleared.status_code == 200
    assert cleared.json()["source"]["rejection_reason"] is None
    listed_after = await client.request(
        "GET",
        f"/api/v1/hosts/{database.host_id}/log-sources",
        headers=admin_headers,
    )
    assert [row["rejection_reason"] for row in listed_after.json()] == [None, None]


# ------------------------------------------ post-commit side effects: agent auth count
#
# The consecutive agent authentication failures live in process memory, keyed by host id
# (``app.security.tokens.auth_failures``), and the fifth one revokes the token row and
# marks the host ``auth_failed`` (plan 0.4.2). A credential the administrator has just
# rotated, or a host they have just re-enabled, must not inherit the failures counted
# before it. Every test here resets the tracker in a ``finally`` so the shared map never
# carries state from one test into the next.


async def test_rotating_the_agent_token_clears_the_accumulated_failure_count(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    database: _Database,
) -> None:
    """Four failures counted against the old token do not count against the new one."""
    auth_failures.reset(database.host_id)
    try:
        for _ in range(4):
            auth_failures.record_failure(database.host_id)
        assert auth_failures.is_revoked(database.host_id) is False

        rotated = await client.request(
            "POST",
            f"/api/v1/hosts/{database.host_id}/token",
            headers=admin_headers,
        )

        assert rotated.status_code == 200
        assert list(rotated.json()) == ["agent_token"]
        assert rotated.json()["agent_token"]
        assert auth_failures.failures(database.host_id) == 0
        # One failure on the brand-new token is one failure, not the fifth.
        auth_failures.record_failure(database.host_id)
        assert auth_failures.is_revoked(database.host_id) is False
    finally:
        auth_failures.reset(database.host_id)


@pytest.mark.parametrize(
    ("starting_status", "expected_status"),
    [
        pytest.param("auth_failed", "pending", id="auth-failed-returns-to-pending"),
        pytest.param("disabled", "disabled", id="disabled-stays-disabled"),
    ],
)
async def test_rotating_the_agent_token_lifts_only_the_auth_failed_status(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    database: _Database,
    starting_status: str,
    expected_status: str,
) -> None:
    """Rotation returns an ``auth_failed`` host to ``pending``; ``disabled`` stands.

    ``app.api.deps`` revokes the token and marks the host ``auth_failed`` together, so a
    rotation that cleared only ``revoked_at`` would leave the host reading ``auth_failed``
    on the fleet list while its new credential is accepted (plan 0.4.2). A disabled host
    is the administrator's to re-enable through ``PATCH /hosts/{id}``, so the rotation
    leaves that status exactly as it found it.
    """
    await database.session.execute(
        sa.update(Host).where(Host.id == database.host_id).values(status=starting_status)
    )
    await database.session.commit()

    rotated = await client.request(
        "POST",
        f"/api/v1/hosts/{database.host_id}/token",
        headers=admin_headers,
    )

    assert rotated.status_code == 200
    assert list(rotated.json()) == ["agent_token"]
    assert rotated.json()["agent_token"]

    listed = await client.request(
        "GET", f"/api/v1/hosts?status={expected_status}", headers=admin_headers
    )
    assert listed.status_code == 200
    assert [(row["id"], row["status"]) for row in listed.json()] == [
        (database.host_id, expected_status)
    ]


@pytest.mark.parametrize(
    ("payload", "expected_failures"),
    [
        pytest.param({"disabled": False}, 0, id="re-enabled"),
        pytest.param({"name": "sim-host-b"}, 4, id="other-edit"),
    ],
)
async def test_only_re_enabling_a_host_clears_its_agent_failure_count(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    database: _Database,
    payload: dict[str, object],
    expected_failures: int,
) -> None:
    """``disabled: false`` clears the count; an edit that does not re-enable keeps it."""
    path = f"/api/v1/hosts/{database.host_id}"
    auth_failures.reset(database.host_id)
    try:
        disabled = await client.request(
            "PATCH", path, json={"disabled": True}, headers=admin_headers
        )
        assert disabled.status_code == 200
        assert disabled.json()["host"]["status"] == "disabled"
        for _ in range(4):
            auth_failures.record_failure(database.host_id)

        patched = await client.request("PATCH", path, json=payload, headers=admin_headers)

        assert patched.status_code == 200
        assert auth_failures.failures(database.host_id) == expected_failures
        assert auth_failures.is_revoked(database.host_id) is False
    finally:
        auth_failures.reset(database.host_id)


# ---------------------------------------------------- host delete: deployment ordering
#
# ``deployments.target_id`` is ``ON DELETE RESTRICT`` while ``deployments.host_id`` and
# ``deployment_targets.host_id`` both cascade from ``hosts.id``, so a host delete that left
# both rows to the database cascade would depend on the order PostgreSQL fires its RI
# triggers in. The route removes the host's deployments ahead of the host row instead
# (plan 0.7.2), so a host with recorded deployment history deletes cleanly either way.


async def _row_count(database: _Database, model: type[Base]) -> int:
    """Return how many rows of ``model`` the test's schema holds."""
    return await database.session.scalar(sa.select(sa.func.count()).select_from(model)) or 0


async def test_deleting_a_host_with_deployment_history_removes_its_rows(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    database: _Database,
) -> None:
    """``DELETE /hosts/{id}`` answers an empty ``204`` and leaves no host-scoped row behind."""
    target_id = (
        await database.session.execute(
            sa.insert(DeploymentTarget)
            .values(
                host_id=database.host_id,
                repo_path="/srv/app",
                remote="origin",
                branch="main",
                service_kind="systemd",
                service_name="fleetview-demo.service",
            )
            .returning(DeploymentTarget.id)
        )
    ).scalar_one()
    await database.session.execute(
        sa.insert(Deployment).values(
            host_id=database.host_id, target_id=target_id, kind="deploy", status="succeeded"
        )
    )
    await database.session.commit()
    assert await _row_count(database, Deployment) == 1
    assert await _row_count(database, DeploymentTarget) == 1

    deleted = await client.request(
        "DELETE",
        f"/api/v1/hosts/{database.host_id}",
        headers=admin_headers,
    )

    assert deleted.status_code == 204
    assert deleted.content == b""
    assert await _row_count(database, Host) == 0
    assert await _row_count(database, DeploymentTarget) == 0
    assert await _row_count(database, Deployment) == 0


# ------------------------------------------------ realtime hub known-host cache
#
# A browser subscribes to ``host:<id>`` on the dashboard stream, and the hub accepts an id
# only once it has been told that host exists — its known-host cache is memory only, so a
# restarted backend starts empty. The host routes are what tell it: listing, reading and
# creating a host mark it, and deleting one forgets it. ``unknown_host_ids`` is the gate
# ``subscribe`` applies, so it is what these tests read to observe the cache.


def _host_topic(host_id: str) -> str:
    """Return the ``host:<id>`` topic a dashboard subscribes to for ``host_id``."""
    return f"host:{host_id}"


async def test_the_host_routes_mark_the_hosts_they_return_known_to_the_hub(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    viewer_headers: dict[str, str],
    database: _Database,
) -> None:
    """The fleet list, the detail read and the create route each mark the host they answer."""

    topic = _host_topic(database.host_id)
    assert realtime.hub.unknown_host_ids([topic]) == [database.host_id]

    listed = await client.request("GET", "/api/v1/hosts", headers=viewer_headers)
    assert listed.status_code == 200
    assert realtime.hub.unknown_host_ids([topic]) == []

    realtime.reset_hub()
    detail = await client.request(
        "GET", f"/api/v1/hosts/{database.host_id}", headers=viewer_headers
    )
    assert detail.status_code == 200
    assert realtime.hub.unknown_host_ids([topic]) == []

    realtime.reset_hub()
    created = await client.request(
        "POST",
        "/api/v1/hosts",
        json={"name": "sim-host-known", "labels": {}},
        headers=admin_headers,
    )

    assert created.status_code == 201
    created_id = created.json()["host"]["id"]
    assert realtime.hub.unknown_host_ids([_host_topic(created_id)]) == []


async def test_deleting_a_host_forgets_it_from_the_realtime_hub(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    viewer_headers: dict[str, str],
    database: _Database,
) -> None:
    """``DELETE /hosts/{id}`` leaves the hub no longer accepting the deleted host's topic."""
    topic = _host_topic(database.host_id)
    listed = await client.request("GET", "/api/v1/hosts", headers=viewer_headers)
    assert listed.status_code == 200
    assert realtime.hub.unknown_host_ids([topic]) == []

    deleted = await client.request(
        "DELETE", f"/api/v1/hosts/{database.host_id}", headers=admin_headers
    )

    assert deleted.status_code == 204
    assert realtime.hub.unknown_host_ids([topic]) == [database.host_id]


# ----------------------------------------- host delete: discovery's remembered detections
#
# The ports a service listens on and the process name the catalogue matched are not
# columns of ``services`` (plan 0.7.2): the socket and the running process are the evidence
# for them, so ``app.services.discovery`` keeps the last detection per host in a bounded
# process map of its own. The host's rows cascade away with the delete while that map does
# not, so the route forgets the host there too. ``list_services`` answers no rows for a host
# whose ``services`` rows the cascade has already removed, which is why the map is what the
# assertion reads beside that empty list.


async def test_deleting_a_host_forgets_the_detections_discovery_remembered(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    database: _Database,
) -> None:
    """``DELETE /hosts/{id}`` drops the ports and process name remembered for the host."""
    host = await database.session.get(Host, database.host_id)
    assert host is not None
    await discovery.apply_inventory(
        database.session,
        host,
        InventoryBlock(
            hostname=HOST_NAME,
            listening_ports=[
                ListeningPort(
                    protocol="tcp",
                    address="127.0.0.1",
                    port=6379,
                    pid=55,
                    process="redis-server",
                )
            ],
            processes=[ProcessInfo(pid=55, name="redis-server")],
        ),
        now=NOW,
    )
    await database.session.commit()

    remembered = await discovery.list_services(database.session, host_id=database.host_id)
    assert [
        (item.service.signature, item.service.ports, item.service.process) for item in remembered
    ] == [("redis", [6379], "redis-server")]
    assert database.host_id in discovery._detections_by_host

    deleted = await client.request(
        "DELETE", f"/api/v1/hosts/{database.host_id}", headers=admin_headers
    )

    assert deleted.status_code == 204
    assert await discovery.list_services(database.session, host_id=database.host_id) == []
    assert database.host_id not in discovery._detections_by_host


# ------------------------------------------------ host delete: two overlapping requests
#
# An administrator who presses Delete twice, or two administrators who delete the same
# host at once, send two deletes that overlap. ``delete_host`` claims the host row
# ``FOR UPDATE`` before it reads or writes anything, so the second request waits for the
# first one's commit, finds no row left and answers the same ``404 not_found`` a
# sequential duplicate delete answers. Without the claim both requests read the host, both
# stage a revocation on the host's one ``host_tokens`` row, and the loser's autoflush
# raises StaleDataError once the winner's cascade has removed that row — an HTTP 500
# ``internal_error`` for a doubled admin action (plan 0.7.3, 0.14.1).


async def test_two_concurrent_deletes_of_one_host_answer_one_204_and_one_404(
    client: httpx.AsyncClient,
    app_instance: FastAPI,
    database: _Database,
    admin_headers: dict[str, str],
) -> None:
    """The loser of two overlapping host deletes answers 404, never a 500."""
    created = await client.request(
        "POST",
        "/api/v1/hosts",
        json={"name": "race-host", "labels": {}},
        headers=admin_headers,
    )
    assert created.status_code == 201, created.text
    host_id = created.json()["host"]["id"]

    # One session per request: the shared application hands every request the test's single
    # session, which would put both deletes on one connection and one transaction and so
    # serialize them before either could race the other.
    factory = async_sessionmaker(bind=database.engine, expire_on_commit=False)

    async def _per_request_session() -> AsyncIterator[AsyncSession]:
        """Yield one session per request, rolled back on any exception as ``get_session``."""
        async with factory() as session:
            try:
                yield session
            except BaseException:
                await session.rollback()
                raise

    app_instance.dependency_overrides[get_session] = _per_request_session
    transport = httpx.ASGITransport(app=app_instance)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as http_client:
        first, second = await asyncio.gather(
            http_client.delete(f"/api/v1/hosts/{host_id}", headers=admin_headers),
            http_client.delete(f"/api/v1/hosts/{host_id}", headers=admin_headers),
        )

    statuses = sorted([first.status_code, second.status_code])
    assert statuses == [204, 404], (
        f"expected one delete and one not_found, got {statuses}: "
        f"{[response.text for response in (first, second)]}"
    )
    winner, loser = (first, second) if first.status_code == 204 else (second, first)
    assert winner.content == b""
    error = loser.json()["error"]
    assert error["code"] == "not_found"
    assert error["message"] == "host not found"
    assert error["details"] == {"host_id": host_id}

    # The winner's delete committed the cascade: no host row and no token row remain.
    assert (
        await database.session.scalar(
            sa.select(sa.func.count()).select_from(Host).where(Host.id == host_id)
        )
        == 0
    )
    assert (
        await database.session.scalar(
            sa.select(sa.func.count()).select_from(HostToken).where(HostToken.host_id == host_id)
        )
        == 0
    )


# ------------------------------------- host delete: a write that overlaps the delete
#
# A token rotation or an edit that overlaps a delete of the same host must not commit a
# write against a row the delete's cascade has already removed: SQLAlchemy raises
# StaleDataError for an UPDATE matching no row (and a token insert meets a foreign key
# with no parent row), which the API answers ``500 internal_error`` instead of the ``404
# not_found`` a host that is gone answers. Both writers claim the host row ``FOR UPDATE``
# before they read or write anything — the same claim ``delete_host`` makes — so the two
# requests run one after the other: the writer commits and the delete then removes the
# row, or the delete commits first and the writer finds no row to lock and answers ``404
# not_found`` (plan 0.7.3, 0.14.1).

# How long a paused handler is held and how long the lock probe may take, in seconds. A
# bound rather than a wait: the handshake releases the handler as soon as the probe has
# been answered, so a healthy run pays nothing and a broken one fails rather than hanging
# the suite.
_LOCK_PROOF_TIMEOUT_SECONDS = 5.0


def _per_request_sessions(app_instance: FastAPI, database: _Database) -> None:
    """Point the request dependency at one fresh session per request.

    The shared application hands every request the test's single session, which would put
    two overlapping requests on one connection and one transaction and so serialize them
    before either could race the other.
    """
    factory = async_sessionmaker(bind=database.engine, expire_on_commit=False)

    async def _per_request_session() -> AsyncIterator[AsyncSession]:
        """Yield one session per request, rolled back on any exception as ``get_session``."""
        async with factory() as session:
            try:
                yield session
            except BaseException:
                await session.rollback()
                raise

    app_instance.dependency_overrides[get_session] = _per_request_session


@asynccontextmanager
async def _per_request_client(app_instance: FastAPI) -> AsyncIterator[httpx.AsyncClient]:
    """A client over ``app_instance`` for requests that must overlap each other."""
    transport = httpx.ASGITransport(app=app_instance)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as http_client:
        yield http_client


async def _count_host_rows(database: _Database, model: Any, key: Any, host_id: str) -> int:
    """Count the rows of ``model`` whose ``key`` column names ``host_id``."""
    count = await database.session.scalar(
        sa.select(sa.func.count()).select_from(model).where(key == host_id)
    )
    return int(count or 0)


def _assert_host_not_found(response: httpx.Response, host_id: str) -> None:
    """Hold ``response`` to the uniform ``404 not_found`` envelope for one host."""
    assert response.status_code == 404, response.text
    error = response.json()["error"]
    assert error["code"] == "not_found"
    assert error["message"] == "host not found"
    assert error["details"] == {"host_id": host_id}


async def _assert_host_row_locked(database: _Database, host_id: str) -> None:
    """Prove another transaction holds the host row lock: ``FOR UPDATE NOWAIT`` is refused.

    PostgreSQL answers SQLSTATE ``55P03`` (lock not available) instead of waiting, so the
    probe makes the proof without depending on a timeout. SQLAlchemy wraps the driver's
    error, so the SQLSTATE is read from the wrapped error rather than matched on one
    exception class.
    """
    with pytest.raises(sa.exc.DBAPIError) as refusal:
        async with database.engine.connect() as probe:
            await probe.execute(
                sa.text("SELECT id FROM hosts WHERE id = :host_id FOR UPDATE NOWAIT"),
                {"host_id": host_id},
            )
    wrapped = refusal.value.orig
    sqlstate = getattr(wrapped, "sqlstate", None) or getattr(wrapped, "pgcode", None)
    assert sqlstate == "55P03", f"expected a lock conflict, got {refusal.value!r}"


async def _assert_host_row_claimed_for_update(database: _Database, host_id: str) -> None:
    """Prove the open transaction holds the host row ``FOR UPDATE``, not just a key lock.

    Inserting a ``host_actions`` row makes PostgreSQL's own foreign-key check take ``FOR
    KEY SHARE`` on the host row it names, and a second ``FOR KEY SHARE`` is granted beside
    it: a probe in that mode would answer whether or not the handler claimed the row. The
    claim takes ``FOR UPDATE``, which ``FOR KEY SHARE`` conflicts with — SQLSTATE ``55P03``
    for ``NOWAIT`` — so this probe is refused only while the claim itself is held, the lock
    a concurrent host delete waits on.
    """
    with pytest.raises(sa.exc.DBAPIError) as refusal:
        async with database.engine.connect() as probe:
            await probe.execute(
                sa.text("SELECT id FROM hosts WHERE id = :host_id FOR KEY SHARE NOWAIT"),
                {"host_id": host_id},
            )
    wrapped = refusal.value.orig
    sqlstate = getattr(wrapped, "sqlstate", None) or getattr(wrapped, "pgcode", None)
    assert sqlstate == "55P03", f"expected a lock conflict, got {refusal.value!r}"


async def test_a_token_rotation_overlapping_a_host_delete_answers_200_or_404_never_500(
    client: httpx.AsyncClient,
    app_instance: FastAPI,
    database: _Database,
    admin_headers: dict[str, str],
) -> None:
    """A rotation whose host is deleted underneath it answers not_found, never a 500."""
    created = await client.request(
        "POST",
        "/api/v1/hosts",
        json={"name": "rotate-race-host", "labels": {}},
        headers=admin_headers,
    )
    assert created.status_code == 201, created.text
    host_id = created.json()["host"]["id"]

    # One session per request, as in the overlapping-deletes case above: the rotation mints
    # its token in a worker thread, and the delete must be free to run on its own
    # connection while that mint is in flight.
    _per_request_sessions(app_instance, database)
    async with _per_request_client(app_instance) as http_client:
        rotated, deleted = await asyncio.gather(
            http_client.post(f"/api/v1/hosts/{host_id}/token", headers=admin_headers),
            http_client.delete(f"/api/v1/hosts/{host_id}", headers=admin_headers),
        )

    assert deleted.status_code == 204, deleted.text
    assert rotated.status_code in {200, 404}, (
        f"expected a rotated token or not_found, got {rotated.status_code}: {rotated.text}"
    )
    if rotated.status_code == 404:
        _assert_host_not_found(rotated, host_id)
    else:
        assert list(rotated.json()) == ["agent_token"]

    # The delete committed the cascade whichever request went first: no row remains.
    assert await _count_host_rows(database, Host, Host.id, host_id) == 0
    assert await _count_host_rows(database, HostToken, HostToken.host_id, host_id) == 0


async def test_a_patch_overlapping_a_host_delete_answers_200_or_404_never_500(
    app_instance: FastAPI,
    database: _Database,
    admin_headers: dict[str, str],
) -> None:
    """An edit whose host is deleted underneath it answers not_found, never a 500."""
    host_id = database.host_id

    _per_request_sessions(app_instance, database)
    async with _per_request_client(app_instance) as http_client:
        patched, deleted = await asyncio.gather(
            http_client.patch(
                f"/api/v1/hosts/{host_id}",
                json={"name": "sim-host-b", "labels": {"env": "prod"}},
                headers=admin_headers,
            ),
            http_client.delete(f"/api/v1/hosts/{host_id}", headers=admin_headers),
        )

    assert deleted.status_code == 204, deleted.text
    assert patched.status_code in {200, 404}, (
        f"expected the edited host or not_found, got {patched.status_code}: {patched.text}"
    )
    if patched.status_code == 404:
        _assert_host_not_found(patched, host_id)
    else:
        host = patched.json()["host"]
        assert (host["name"], host["labels"]) == ("sim-host-b", {"env": "prod"})

    assert await _count_host_rows(database, Host, Host.id, host_id) == 0
    assert await _count_host_rows(database, HostToken, HostToken.host_id, host_id) == 0
    assert await _count_host_rows(database, HostLabel, HostLabel.host_id, host_id) == 0


async def test_a_token_rotation_claims_the_host_row_before_it_mints_or_writes(
    client: httpx.AsyncClient,
    database: _Database,
    admin_headers: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A rotation holds the host row lock from its read until its commit.

    The mint is paused after ``_get_host`` claimed the row and before the transaction
    commits. An independent connection asking for the same row ``FOR UPDATE NOWAIT`` is
    refused SQLSTATE ``55P03``, the lock a concurrent delete must wait on; without the
    claim the probe would take the row, the delete would commit and the rotation's write
    would meet a row the cascade had removed (plan 0.7.3, 0.14.1).
    """
    loop = asyncio.get_running_loop()
    entered = asyncio.Event()
    release = threading.Event()
    minted: list[MintedAgentToken] = []
    original_mint = routes_hosts.mint_agent_token

    def _gated_mint() -> MintedAgentToken:
        """Signal the pause, wait to be released, then mint the real token."""
        loop.call_soon_threadsafe(entered.set)
        if not release.wait(timeout=_LOCK_PROOF_TIMEOUT_SECONDS):
            raise AssertionError("the test never released the paused token mint")
        token = original_mint()
        minted.append(token)
        return token

    monkeypatch.setattr(routes_hosts, "mint_agent_token", _gated_mint)

    task = asyncio.create_task(
        client.request("POST", f"/api/v1/hosts/{database.host_id}/token", headers=admin_headers)
    )
    try:
        await asyncio.wait_for(entered.wait(), timeout=_LOCK_PROOF_TIMEOUT_SECONDS)
        await _assert_host_row_locked(database, database.host_id)
    finally:
        release.set()
        response = await asyncio.wait_for(task, timeout=_LOCK_PROOF_TIMEOUT_SECONDS)

    assert response.status_code == 200, response.text
    assert len(minted) == 1
    assert response.json() == {"agent_token": minted[0].token}
    stored = (
        await database.session.execute(
            sa.select(HostToken).where(HostToken.host_id == database.host_id)
        )
    ).scalar_one()
    assert stored.token_hash == minted[0].token_hash
    assert stored.last_four == minted[0].last_four


async def test_a_patch_claims_the_host_row_before_it_writes(
    client: httpx.AsyncClient,
    database: _Database,
    admin_headers: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An edit holds the host row lock from its read until its commit.

    The label replacement is paused after ``_get_host`` claimed the row and before the
    transaction commits. An independent connection asking for the same row ``FOR UPDATE
    NOWAIT`` is refused SQLSTATE ``55P03``, the lock a concurrent delete must wait on;
    without the claim the probe would take the row, the delete would commit and the
    edit's writes would meet a row the cascade had removed (plan 0.7.3, 0.14.1).
    """
    entered = asyncio.Event()
    release = asyncio.Event()
    original_replace_labels = routes_hosts._replace_labels

    async def _gated_replace_labels(
        session: AsyncSession, host: Host, labels: Mapping[str, str]
    ) -> None:
        """Signal the pause, wait to be released, then replace the labels for real."""
        entered.set()
        await asyncio.wait_for(release.wait(), timeout=_LOCK_PROOF_TIMEOUT_SECONDS)
        await original_replace_labels(session, host, labels)

    monkeypatch.setattr(routes_hosts, "_replace_labels", _gated_replace_labels)

    task = asyncio.create_task(
        client.request(
            "PATCH",
            f"/api/v1/hosts/{database.host_id}",
            json={"name": "sim-host-b", "labels": {"env": "prod"}},
            headers=admin_headers,
        )
    )
    try:
        await asyncio.wait_for(entered.wait(), timeout=_LOCK_PROOF_TIMEOUT_SECONDS)
        await _assert_host_row_locked(database, database.host_id)
    finally:
        release.set()
        response = await asyncio.wait_for(task, timeout=_LOCK_PROOF_TIMEOUT_SECONDS)

    assert response.status_code == 200, response.text
    host = response.json()["host"]
    assert (host["name"], host["labels"]) == ("sim-host-b", {"env": "prod"})
    # The edit committed: the row carries the new name and the new label rows.
    assert (
        await database.session.scalar(sa.select(Host.name).where(Host.id == database.host_id))
        == "sim-host-b"
    )
    labels = (
        await database.session.execute(
            sa.select(HostLabel.key, HostLabel.value).where(HostLabel.host_id == database.host_id)
        )
    ).all()
    assert dict(labels) == {"env": "prod"}


# ------------------------------------- host-subresource writes: the row-lock claim
#
# The five host-subresource writers — create_log_source, update_log_source,
# create_service_check, update_service_check and delete_service_check — insert, update or
# delete rows of ``log_sources`` and ``service_checks``, which a host delete removes through
# their ``hosts.id ON DELETE CASCADE`` foreign keys. Each claims the host row ``FOR UPDATE``
# before its read of it, the claim ``delete_host`` makes, so a delete that would remove those
# rows runs either before the writer or after it: before it, the writer's locked read finds
# no row and answers ``404 not_found``; after it, the writer commits first and the delete
# then waits for that commit. Without the claim a delete committing between the unlocked
# read and the writer's flush leaves its statement with no row — StaleDataError for an
# update or delete, a foreign-key IntegrityError for an insert — answered ``500
# internal_error`` instead of the ``404 not_found`` a host that is gone answers (plan 0.7.3,
# 0.14.1).


class _GatedCommitSession:
    """A session double whose ``commit`` pauses until the test releases it.

    The handler has read the host and staged its writes when it reaches the commit, and its
    transaction — with any row lock the read took — is still open, so an independent
    connection can probe the lock before the write lands. Everything else is delegated to the
    real session, whose commit runs once the test releases the pause. ``pause_at`` names the
    commit that pauses: a handler that commits once pauses there (the default), and a handler
    that releases a lookup before its write pauses at the later commit that carries the write.
    """

    def __init__(
        self,
        session: AsyncSession,
        entered: asyncio.Event,
        release: asyncio.Event,
        *,
        pause_at: int = 1,
    ) -> None:
        self._session = session
        self._entered = entered
        self._release = release
        self._pause_at = pause_at
        self._commits = 0

    def __getattr__(self, name: str) -> Any:
        """Delegate everything else — ``execute``, ``add``, ``delete`` — untouched."""
        return getattr(self._session, name)

    async def commit(self) -> None:
        """Signal the pause on the named commit, wait to be released, then commit."""
        self._commits += 1
        if self._commits == self._pause_at:
            self._entered.set()
            await asyncio.wait_for(self._release.wait(), timeout=_LOCK_PROOF_TIMEOUT_SECONDS)
        await self._session.commit()


def _gate_request_commits(
    app_instance: FastAPI, session: AsyncSession, *, pause_at: int = 1
) -> tuple[asyncio.Event, asyncio.Event]:
    """Point the request session at one whose ``commit`` pauses for the test.

    Answers the two events the pause is driven by: ``entered`` is set when a handler reaches
    the commit ``pause_at`` names, and ``release`` lets that commit run for real.
    """
    entered = asyncio.Event()
    release = asyncio.Event()
    gated = _GatedCommitSession(session, entered, release, pause_at=pause_at)

    async def _gated_session() -> AsyncIterator[AsyncSession]:
        yield gated

    app_instance.dependency_overrides[get_session] = _gated_session
    return entered, release


async def _prove_the_host_row_is_claimed(
    app_instance: FastAPI,
    database: _Database,
    send: Callable[[], Awaitable[httpx.Response]],
) -> httpx.Response:
    """Run ``send`` paused at its commit and prove the host row is locked until then.

    The request's session is replaced with one whose ``commit`` waits for the test, so the
    handler stands between ``_get_host`` and its commit with nothing written yet. An
    independent connection asking for the same host row ``FOR UPDATE NOWAIT`` is refused
    SQLSTATE ``55P03`` while it stands there — the lock a concurrent delete must wait on;
    without the claim the probe would take the row, the delete would commit and the handler's
    write would meet a row the cascade had removed (plan 0.7.3, 0.14.1).
    """
    entered, release = _gate_request_commits(app_instance, database.session)
    task = asyncio.create_task(send())
    try:
        await asyncio.wait_for(entered.wait(), timeout=_LOCK_PROOF_TIMEOUT_SECONDS)
        await _assert_host_row_locked(database, database.host_id)
    finally:
        release.set()
        response = await asyncio.wait_for(task, timeout=_LOCK_PROOF_TIMEOUT_SECONDS)
    return response


async def test_creating_a_log_source_claims_the_host_row_before_it_writes(
    client: httpx.AsyncClient,
    app_instance: FastAPI,
    database: _Database,
    admin_headers: dict[str, str],
) -> None:
    """A log-source insert holds the host row lock from its read until its commit."""
    response = await _prove_the_host_row_is_claimed(
        app_instance,
        database,
        lambda: client.request(
            "POST",
            f"/api/v1/hosts/{database.host_id}/log-sources",
            json={"name": "app", "path": "/var/log/app.log", "allowed_root": "/var/log"},
            headers=admin_headers,
        ),
    )

    assert response.status_code == 201, response.text
    assert list(response.json()) == ["source"]
    assert await _count_host_rows(database, LogSource, LogSource.host_id, database.host_id) == 1


async def test_updating_a_log_source_claims_the_host_row_before_it_writes(
    client: httpx.AsyncClient,
    app_instance: FastAPI,
    database: _Database,
    admin_headers: dict[str, str],
) -> None:
    """A log-source update holds the host row lock from its read until its commit."""
    source_id = await _log_source(database)

    response = await _prove_the_host_row_is_claimed(
        app_instance,
        database,
        lambda: client.request(
            "PATCH",
            f"/api/v1/hosts/{database.host_id}/log-sources/{source_id}",
            json={"enabled": False},
            headers=admin_headers,
        ),
    )

    assert response.status_code == 200, response.text
    assert list(response.json()) == ["source"]
    enabled = await database.session.scalar(
        sa.select(LogSource.enabled).where(LogSource.id == source_id)
    )
    assert enabled is False


async def test_creating_a_service_check_claims_the_host_row_before_it_writes(
    client: httpx.AsyncClient,
    app_instance: FastAPI,
    database: _Database,
    admin_headers: dict[str, str],
) -> None:
    """A service-check insert holds the host row lock from its read until its commit."""
    response = await _prove_the_host_row_is_claimed(
        app_instance,
        database,
        lambda: client.request(
            "POST",
            f"/api/v1/hosts/{database.host_id}/service-checks",
            json={"kind": "tcp", "target": "10.0.0.5", "port": 5432},
            headers=admin_headers,
        ),
    )

    assert response.status_code == 201, response.text
    assert list(response.json()) == ["check"]
    assert (
        await _count_host_rows(database, ServiceCheck, ServiceCheck.host_id, database.host_id) == 1
    )


async def test_updating_a_service_check_claims_the_host_row_before_it_writes(
    client: httpx.AsyncClient,
    app_instance: FastAPI,
    database: _Database,
    admin_headers: dict[str, str],
) -> None:
    """A service-check update holds the host row lock from its read until its commit."""
    check_id = await _service_check(database)

    response = await _prove_the_host_row_is_claimed(
        app_instance,
        database,
        lambda: client.request(
            "PATCH",
            f"/api/v1/hosts/{database.host_id}/service-checks/{check_id}",
            json={"interval_seconds": 120},
            headers=admin_headers,
        ),
    )

    assert response.status_code == 200, response.text
    assert list(response.json()) == ["check"]
    interval = await database.session.scalar(
        sa.select(ServiceCheck.interval_seconds).where(ServiceCheck.id == check_id)
    )
    assert interval == 120


async def test_deleting_a_service_check_claims_the_host_row_before_it_writes(
    client: httpx.AsyncClient,
    app_instance: FastAPI,
    database: _Database,
    admin_headers: dict[str, str],
) -> None:
    """A service-check delete holds the host row lock from its read until its commit."""
    check_id = await _service_check(database)

    response = await _prove_the_host_row_is_claimed(
        app_instance,
        database,
        lambda: client.request(
            "DELETE",
            f"/api/v1/hosts/{database.host_id}/service-checks/{check_id}",
            headers=admin_headers,
        ),
    )

    assert response.status_code == 204, response.text
    assert response.content == b""
    assert (
        await _count_host_rows(database, ServiceCheck, ServiceCheck.host_id, database.host_id) == 0
    )


async def test_a_log_source_insert_overlapping_a_host_delete_answers_201_or_404_never_500(
    app_instance: FastAPI,
    database: _Database,
    admin_headers: dict[str, str],
) -> None:
    """An insert whose host is deleted underneath it answers its source or not_found, never 500."""
    host_id = database.host_id

    _per_request_sessions(app_instance, database)
    async with _per_request_client(app_instance) as http_client:
        created, deleted = await asyncio.gather(
            http_client.request(
                "POST",
                f"/api/v1/hosts/{host_id}/log-sources",
                json={"name": "app", "path": "/var/log/app.log", "allowed_root": "/var/log"},
                headers=admin_headers,
            ),
            http_client.request("DELETE", f"/api/v1/hosts/{host_id}", headers=admin_headers),
        )

    assert deleted.status_code == 204, deleted.text
    assert created.status_code in {201, 404}, (
        f"expected the created source or not_found, got {created.status_code}: {created.text}"
    )
    if created.status_code == 404:
        _assert_host_not_found(created, host_id)
    else:
        assert list(created.json()) == ["source"]

    assert await _count_host_rows(database, Host, Host.id, host_id) == 0
    assert await _count_host_rows(database, LogSource, LogSource.host_id, host_id) == 0


async def test_a_log_source_update_overlapping_a_host_delete_answers_200_or_404_never_500(
    app_instance: FastAPI,
    database: _Database,
    admin_headers: dict[str, str],
) -> None:
    """An update whose host is deleted underneath it answers its source or not_found, never 500."""
    host_id = database.host_id
    source_id = await _log_source(database)

    _per_request_sessions(app_instance, database)
    async with _per_request_client(app_instance) as http_client:
        updated, deleted = await asyncio.gather(
            http_client.request(
                "PATCH",
                f"/api/v1/hosts/{host_id}/log-sources/{source_id}",
                json={"enabled": False},
                headers=admin_headers,
            ),
            http_client.request("DELETE", f"/api/v1/hosts/{host_id}", headers=admin_headers),
        )

    assert deleted.status_code == 204, deleted.text
    assert updated.status_code in {200, 404}, (
        f"expected the updated source or not_found, got {updated.status_code}: {updated.text}"
    )
    if updated.status_code == 404:
        _assert_host_not_found(updated, host_id)
    else:
        assert list(updated.json()) == ["source"]
        assert updated.json()["source"]["enabled"] is False

    assert await _count_host_rows(database, Host, Host.id, host_id) == 0
    assert await _count_host_rows(database, LogSource, LogSource.host_id, host_id) == 0


async def test_a_service_check_insert_overlapping_a_host_delete_answers_201_or_404_never_500(
    app_instance: FastAPI,
    database: _Database,
    admin_headers: dict[str, str],
) -> None:
    """A check insert whose host is deleted underneath it answers its check or 404, never 500."""
    host_id = database.host_id

    _per_request_sessions(app_instance, database)
    async with _per_request_client(app_instance) as http_client:
        created, deleted = await asyncio.gather(
            http_client.request(
                "POST",
                f"/api/v1/hosts/{host_id}/service-checks",
                json={"kind": "tcp", "target": "10.0.0.5", "port": 5432},
                headers=admin_headers,
            ),
            http_client.request("DELETE", f"/api/v1/hosts/{host_id}", headers=admin_headers),
        )

    assert deleted.status_code == 204, deleted.text
    assert created.status_code in {201, 404}, (
        f"expected the created check or not_found, got {created.status_code}: {created.text}"
    )
    if created.status_code == 404:
        _assert_host_not_found(created, host_id)
    else:
        assert list(created.json()) == ["check"]

    assert await _count_host_rows(database, Host, Host.id, host_id) == 0
    assert await _count_host_rows(database, ServiceCheck, ServiceCheck.host_id, host_id) == 0


async def test_a_service_check_update_overlapping_a_host_delete_answers_200_or_404_never_500(
    app_instance: FastAPI,
    database: _Database,
    admin_headers: dict[str, str],
) -> None:
    """A check update whose host is deleted underneath it answers its check or 404, never 500."""
    host_id = database.host_id
    check_id = await _service_check(database)

    _per_request_sessions(app_instance, database)
    async with _per_request_client(app_instance) as http_client:
        updated, deleted = await asyncio.gather(
            http_client.request(
                "PATCH",
                f"/api/v1/hosts/{host_id}/service-checks/{check_id}",
                json={"interval_seconds": 120},
                headers=admin_headers,
            ),
            http_client.request("DELETE", f"/api/v1/hosts/{host_id}", headers=admin_headers),
        )

    assert deleted.status_code == 204, deleted.text
    assert updated.status_code in {200, 404}, (
        f"expected the updated check or not_found, got {updated.status_code}: {updated.text}"
    )
    if updated.status_code == 404:
        _assert_host_not_found(updated, host_id)
    else:
        assert list(updated.json()) == ["check"]
        assert updated.json()["check"]["interval_seconds"] == 120

    assert await _count_host_rows(database, Host, Host.id, host_id) == 0
    assert await _count_host_rows(database, ServiceCheck, ServiceCheck.host_id, host_id) == 0


async def test_a_service_check_delete_overlapping_a_host_delete_answers_204_or_404_never_500(
    app_instance: FastAPI,
    database: _Database,
    admin_headers: dict[str, str],
) -> None:
    """A check delete whose host is deleted underneath it answers 204 or not_found, never 500."""
    host_id = database.host_id
    check_id = await _service_check(database)

    _per_request_sessions(app_instance, database)
    async with _per_request_client(app_instance) as http_client:
        removed, deleted = await asyncio.gather(
            http_client.request(
                "DELETE",
                f"/api/v1/hosts/{host_id}/service-checks/{check_id}",
                headers=admin_headers,
            ),
            http_client.request("DELETE", f"/api/v1/hosts/{host_id}", headers=admin_headers),
        )

    assert deleted.status_code == 204, deleted.text
    assert removed.status_code in {204, 404}, (
        f"expected 204 or not_found, got {removed.status_code}: {removed.text}"
    )
    if removed.status_code == 404:
        _assert_host_not_found(removed, host_id)
    else:
        assert removed.content == b""

    assert await _count_host_rows(database, Host, Host.id, host_id) == 0
    assert await _count_host_rows(database, ServiceCheck, ServiceCheck.host_id, host_id) == 0


# ------------------------------------------------------------------- store outage
#
# While PostgreSQL is unreachable the ``users`` row ``app.api.deps.get_current_user`` reads
# on every authenticated dashboard route cannot be loaded. The driver's connectivity
# failure is classified through ``app.db.session.database_unavailable`` and the request
# answers ``503 storage_unavailable`` in the uniform envelope, never ``500 internal_error``
# (plan 0.3.3, 0.14.1); any other error from the same read still propagates unchanged.


class _OutageSession:
    """A session double whose primary-key read fails the way an unreachable store does.

    The real session is delegated to for everything else, so only the ``users`` row
    ``get_current_user`` reads is made to fail.
    """

    def __init__(self, session: AsyncSession, error: Exception) -> None:
        self._session = session
        self._error = error
        self.gets = 0

    def __getattr__(self, name: str) -> Any:
        """Delegate everything else — ``execute``, ``rollback`` — untouched."""
        return getattr(self._session, name)

    async def get(self, *args: Any, **kwargs: Any) -> Any:
        """Raise the configured failure instead of loading the row."""
        self.gets += 1
        raise self._error


async def test_a_dashboard_route_answers_storage_unavailable_while_postgres_is_unreachable(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    database: _Database,
    app_instance: FastAPI,
) -> None:
    """``GET /hosts`` during an outage answers the 503 envelope, not 500 internal_error."""
    session = _OutageSession(database.session, ConnectionRefusedError(111, "Connection refused"))
    healthy_override = app_instance.dependency_overrides[get_session]

    async def _outage_session() -> AsyncIterator[AsyncSession]:
        yield session

    app_instance.dependency_overrides[get_session] = _outage_session
    try:
        response = await client.request("GET", "/api/v1/hosts", headers=viewer_headers)
    finally:
        app_instance.dependency_overrides[get_session] = healthy_override

    assert session.gets == 1, "the credential check is the one store read that runs"
    assert response.status_code == 503
    error = response.json()["error"]
    assert error["code"] == ErrorCode.storage_unavailable.value
    assert error["details"] == {}
    assert "Connection refused" not in error["message"]


async def test_a_defect_on_the_dashboard_credential_read_is_not_reported_as_an_outage(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    database: _Database,
    app_instance: FastAPI,
) -> None:
    """A programming defect from the same read is not turned into a 503."""
    session = _OutageSession(database.session, RuntimeError("boom"))
    healthy_override = app_instance.dependency_overrides[get_session]

    async def _outage_session() -> AsyncIterator[AsyncSession]:
        yield session

    app_instance.dependency_overrides[get_session] = _outage_session
    try:
        with pytest.raises(RuntimeError):
            await client.request("GET", "/api/v1/hosts", headers=viewer_headers)
    finally:
        app_instance.dependency_overrides[get_session] = healthy_override

    assert session.gets == 1, "the credential check is the one store read that runs"


# ------------------------------------------------ host actions: probe and log backfill
#
# The two host-action routes plan 0.7.5 gives the host's Services and Logs screens and plan
# 0.4.3 gives the agent: the on-demand ``probe.run`` and the operator-initiated ``logs.read``
# backfill. Both are additive to plan 0.7.3's endpoint table. ``probe.run`` is answered by
# one ``request`` frame and writes no audit row ("no per-probe audit row", plan 0.4.3); a
# backfill opens one ``logs.read`` stream and writes exactly one ``host_actions`` row —
# ``ok``, ``denied`` or ``error`` — carrying the source id and the window's bounds and never
# a path or a line.


async def _service_check(
    database: _Database,
    *,
    target: str = "10.0.0.5",
    port: int = 5432,
    host_id: str | None = None,
) -> int:
    """Insert one administrator-defined check and return its id."""
    check_id = await database.session.scalar(
        sa.insert(ServiceCheck)
        .values(
            host_id=host_id or database.host_id,
            kind="tcp",
            target=target,
            port=port,
            interval_seconds=30,
        )
        .returning(ServiceCheck.id)
    )
    await database.session.commit()
    assert check_id is not None
    return int(check_id)


async def _log_source(
    database: _Database,
    *,
    name: str = "app",
    path: str = "/var/log/app.log",
    enabled: bool = True,
    host_id: str | None = None,
) -> int:
    """Insert one log source row and return its id."""
    source_id = await database.session.scalar(
        sa.insert(LogSource)
        .values(
            host_id=host_id or database.host_id,
            name=name,
            path=path,
            allowed_root="/var/log",
            enabled=enabled,
        )
        .returning(LogSource.id)
    )
    await database.session.commit()
    assert source_id is not None
    return int(source_id)


async def _other_host(database: _Database, name: str = "sim-host-b") -> str:
    """Insert a second host and return its id."""
    host_id = await database.session.scalar(sa.insert(Host).values(name=name).returning(Host.id))
    await database.session.commit()
    assert host_id is not None
    return str(host_id)


async def _audit_rows(database: _Database) -> list[HostAction]:
    """Return every ``host_actions`` row, oldest first, re-read from the database."""
    statement = (
        sa.select(HostAction).order_by(HostAction.id).execution_options(populate_existing=True)
    )
    return list((await database.session.execute(statement)).scalars().all())


# ------------------------------------------------------------------------------- probe


async def test_probe_runs_the_requested_checks_and_answers_their_results(
    client: httpx.AsyncClient,
    operator_headers: dict[str, str],
    database: _Database,
    fake_registry: FakeAgentRegistry,
) -> None:
    """200 with ``{host_id, results}``, one ``probe.run`` frame naming the check ids."""
    first = await _service_check(database, target="10.0.0.5", port=5432)
    second = await _service_check(database, target="10.0.0.6", port=6379)
    fake_registry.register(database.host_id)
    fake_registry.expect(
        "probe.run",
        {
            "results": [
                {"name": "tcp", "status": "ok", "latency_ms": 4},
                {
                    "name": "tcp-2",
                    "status": "down",
                    "latency_ms": 2000,
                    "detail": "connect timed out",
                },
            ]
        },
    )

    response = await client.post(
        f"/api/v1/hosts/{database.host_id}/probe",
        json={"check_ids": [first, first, second]},
        headers=operator_headers,
    )

    assert response.status_code == 200
    assert response.json() == {
        "host_id": database.host_id,
        "results": [
            {"name": "tcp", "status": "ok", "latency_ms": 4, "detail": None},
            {
                "name": "tcp-2",
                "status": "down",
                "latency_ms": 2000,
                "detail": "connect timed out",
            },
        ],
    }
    assert len(fake_registry.sent) == 1
    host_id, frame = fake_registry.sent[0]
    assert host_id == database.host_id
    assert frame.type is FrameType.REQUEST
    # The duplicate collapses: the agent is asked for each check once, in request order.
    assert frame.payload == {
        "op": "probe.run",
        "check_ids": [str(first), str(second)],
    }
    assert await _audit_rows(database) == []


@pytest.mark.parametrize(
    "body",
    [
        pytest.param(None, id="no-body"),
        pytest.param({}, id="empty-object"),
        pytest.param({"check_ids": []}, id="empty-check-list"),
    ],
)
async def test_probe_without_check_ids_asks_the_agent_for_every_check(
    client: httpx.AsyncClient,
    operator_headers: dict[str, str],
    database: _Database,
    fake_registry: FakeAgentRegistry,
    body: dict[str, object] | None,
) -> None:
    """An absent or empty ``check_ids`` travels as an empty list — every configured check."""
    fake_registry.register(database.host_id)
    fake_registry.expect(
        "probe.run",
        {"results": [{"name": "http", "status": "ok", "latency_ms": 1}]},
    )

    response = await client.post(
        f"/api/v1/hosts/{database.host_id}/probe",
        json=body,
        headers=operator_headers,
    )

    assert response.status_code == 200
    assert response.json()["results"] == [
        {"name": "http", "status": "ok", "latency_ms": 1, "detail": None}
    ]
    assert len(fake_registry.sent) == 1
    assert fake_registry.sent[0][1].payload == {"op": "probe.run", "check_ids": []}


async def test_probe_refuses_a_check_id_that_is_not_on_that_host(
    client: httpx.AsyncClient,
    operator_headers: dict[str, str],
    database: _Database,
    fake_registry: FakeAgentRegistry,
) -> None:
    """An unknown id and another host's check are both 404 before any frame exists."""
    other_host_id = await _other_host(database)
    foreign_check = await _service_check(database, host_id=other_host_id)
    fake_registry.register(database.host_id)

    for check_id in (999_999, foreign_check):
        response = await client.post(
            f"/api/v1/hosts/{database.host_id}/probe",
            json={"check_ids": [check_id]},
            headers=operator_headers,
        )

        assert response.status_code == 404
        error = response.json()["error"]
        assert error["code"] == "not_found"
        assert error["message"] == "service check not found"
        assert error["details"]["check_ids"] == [check_id]

    assert fake_registry.sent == []
    assert await _audit_rows(database) == []


@pytest.mark.parametrize(
    "answer",
    [
        pytest.param({}, id="missing-results"),
        pytest.param({"results": "ok"}, id="results-not-a-list"),
        pytest.param({"results": ["tcp"]}, id="result-not-an-object"),
        pytest.param(
            {"results": [{"name": "tcp", "status": "healthy"}]},
            id="status-outside-vocabulary",
        ),
        pytest.param(
            {"results": [{"name": "tcp", "status": "ok", "extra": 1}]},
            id="result-extra-member",
        ),
    ],
)
async def test_probe_refuses_a_malformed_agent_answer(
    client: httpx.AsyncClient,
    operator_headers: dict[str, str],
    database: _Database,
    fake_registry: FakeAgentRegistry,
    answer: dict[str, object],
) -> None:
    fake_registry.register(database.host_id)
    fake_registry.expect("probe.run", answer)

    response = await client.post(
        f"/api/v1/hosts/{database.host_id}/probe",
        headers=operator_headers,
    )

    assert response.status_code == 502
    error = response.json()["error"]
    assert error["code"] == "agent_error"
    assert error["message"] == "agent returned a malformed probe result"
    assert await _audit_rows(database) == []


async def test_probe_answers_503_when_the_host_has_no_control_channel(
    client: httpx.AsyncClient,
    operator_headers: dict[str, str],
    database: _Database,
    fake_registry: FakeAgentRegistry,
) -> None:
    fake_registry.expect_offline(database.host_id)

    response = await client.post(
        f"/api/v1/hosts/{database.host_id}/probe",
        headers=operator_headers,
    )

    assert response.status_code == 503
    assert response.json()["error"]["code"] == "agent_offline"
    assert await _audit_rows(database) == []


# -------------------------------------------------------------------------- log backfill


async def test_log_backfill_answers_the_lines_and_audits_one_ok_row(
    client: httpx.AsyncClient,
    operator_headers: dict[str, str],
    database: _Database,
    fake_registry: FakeAgentRegistry,
) -> None:
    """200 with ``{source_id, lines, count, dropped}`` and one ``logs.read`` ok row."""
    source_id = await _log_source(database)
    fake_registry.register(database.host_id)
    fake_registry.script_stream(
        "logs.read",
        [
            {"seq": 1, "ts": "2026-05-04T10:15:30Z", "level": "info", "message": "started"},
            {"seq": 2, "ts": "2026-05-04T10:15:31Z", "level": "error", "message": "boom"},
        ],
        dropped=3,
    )

    response = await client.post(
        f"/api/v1/hosts/{database.host_id}/log-sources/{source_id}/read",
        json={"from_offset": 64, "limit_lines": 5000},
        headers=operator_headers,
    )

    assert response.status_code == 200, response.text
    assert response.json() == {
        "source_id": source_id,
        "lines": [
            {"seq": 1, "ts": "2026-05-04T10:15:30Z", "level": "info", "message": "started"},
            {"seq": 2, "ts": "2026-05-04T10:15:31Z", "level": "error", "message": "boom"},
        ],
        "count": 2,
        "dropped": 3,
    }
    assert len(fake_registry.sent) == 1
    host_id, frame = fake_registry.sent[0]
    assert host_id == database.host_id
    assert frame.type is FrameType.STREAM_OPEN
    # The line bound is clamped to the agent's own ceiling (2000) and no path travels.
    assert frame.payload == {
        "op": "logs.read",
        "source_id": str(source_id),
        "from_offset": 64,
        "limit_lines": 2000,
    }
    rows = await _audit_rows(database)
    assert len(rows) == 1
    row = rows[0]
    assert row.action == "logs.read"
    assert row.result == "ok"
    assert row.host_id == database.host_id
    assert row.user_id is not None
    assert row.error is None
    assert row.duration_ms is not None
    assert row.args_summary == f"from_offset=64, limit_lines=2000, source_id={source_id}"
    assert "/var/log" not in row.args_summary


@pytest.mark.parametrize(
    ("body", "expected_window"),
    [
        pytest.param(None, {"from_offset": 0}, id="no-body"),
        pytest.param({}, {"from_offset": 0}, id="empty-object"),
        pytest.param({"limit_lines": None}, {"from_offset": 0}, id="null-limit"),
        pytest.param(
            {"from_offset": 128, "limit_lines": 50},
            {"from_offset": 128, "limit_lines": 50},
            id="explicit-window",
        ),
        pytest.param({"limit_lines": 1}, {"from_offset": 0, "limit_lines": 1}, id="lowest-limit"),
        pytest.param(
            {"limit_lines": 5000},
            {"from_offset": 0, "limit_lines": 2000},
            id="clamped-limit",
        ),
    ],
)
async def test_log_backfill_frames_the_clamped_window(
    client: httpx.AsyncClient,
    operator_headers: dict[str, str],
    database: _Database,
    fake_registry: FakeAgentRegistry,
    body: dict[str, object] | None,
    expected_window: dict[str, int],
) -> None:
    source_id = await _log_source(database)
    fake_registry.register(database.host_id)
    fake_registry.script_stream(
        "logs.read",
        [{"seq": 1, "ts": "2026-05-04T10:15:30Z", "level": "info", "message": "one"}],
    )

    response = await client.post(
        f"/api/v1/hosts/{database.host_id}/log-sources/{source_id}/read",
        json=body,
        headers=operator_headers,
    )

    assert response.status_code == 200
    assert response.json()["count"] == 1
    assert response.json()["dropped"] == 0
    assert fake_registry.sent[0][1].payload == {
        "op": "logs.read",
        "source_id": str(source_id),
        **expected_window,
    }


@pytest.mark.parametrize(
    "case",
    [
        pytest.param("unknown", id="unknown-source"),
        pytest.param("other-host", id="another-hosts-source"),
        pytest.param("disabled", id="disabled-source"),
    ],
)
async def test_log_backfill_refuses_a_source_the_host_cannot_read(
    client: httpx.AsyncClient,
    operator_headers: dict[str, str],
    database: _Database,
    fake_registry: FakeAgentRegistry,
    case: str,
) -> None:
    """404 not_found with a ``denied`` ``logs.read`` row, and no frame sent."""
    if case == "unknown":
        source_id = 999_999
    elif case == "other-host":
        other_host_id = await _other_host(database)
        source_id = await _log_source(database, host_id=other_host_id)
    else:
        source_id = await _log_source(database, enabled=False)
    fake_registry.register(database.host_id)

    response = await client.post(
        f"/api/v1/hosts/{database.host_id}/log-sources/{source_id}/read",
        headers=operator_headers,
    )

    assert response.status_code == 404
    error = response.json()["error"]
    assert error["code"] == "not_found"
    assert error["message"] == "log source not found"
    assert fake_registry.sent == []
    rows = await _audit_rows(database)
    assert len(rows) == 1
    row = rows[0]
    assert row.action == "logs.read"
    assert row.result == "denied"
    assert row.error == "log source not found"
    assert row.duration_ms == 0
    assert row.args_summary == f"from_offset=0, limit_lines=0, source_id={source_id}"
    assert "/var/log" not in row.args_summary


async def test_log_backfill_audits_an_offline_host_as_an_error(
    client: httpx.AsyncClient,
    operator_headers: dict[str, str],
    database: _Database,
    fake_registry: FakeAgentRegistry,
) -> None:
    source_id = await _log_source(database)
    fake_registry.expect_offline(database.host_id)

    response = await client.post(
        f"/api/v1/hosts/{database.host_id}/log-sources/{source_id}/read",
        headers=operator_headers,
    )

    assert response.status_code == 503
    assert response.json()["error"]["code"] == "agent_offline"
    rows = await _audit_rows(database)
    assert len(rows) == 1
    row = rows[0]
    assert row.action == "logs.read"
    assert row.result == "error"
    assert row.error == "agent offline"
    assert row.duration_ms is not None


async def test_log_backfill_relays_an_agent_stream_error_and_audits_it(
    client: httpx.AsyncClient,
    operator_headers: dict[str, str],
    database: _Database,
    fake_registry: FakeAgentRegistry,
) -> None:
    source_id = await _log_source(database)
    fake_registry.register(database.host_id)
    fake_registry.script_stream("logs.read", [], error="unknown_source")

    response = await client.post(
        f"/api/v1/hosts/{database.host_id}/log-sources/{source_id}/read",
        headers=operator_headers,
    )

    assert response.status_code == 502
    error = response.json()["error"]
    assert error["code"] == "agent_error"
    assert error["message"] == "unknown_source"
    rows = await _audit_rows(database)
    assert len(rows) == 1
    assert rows[0].action == "logs.read"
    assert rows[0].result == "error"
    assert rows[0].error == "unknown_source"


async def test_log_backfill_refuses_a_malformed_line_frame(
    client: httpx.AsyncClient,
    operator_headers: dict[str, str],
    database: _Database,
    fake_registry: FakeAgentRegistry,
) -> None:
    source_id = await _log_source(database)
    fake_registry.register(database.host_id)
    fake_registry.script_stream(
        "logs.read",
        [
            {"seq": 1, "ts": "2026-05-04T10:15:30Z", "level": "info", "message": "ok"},
            {"seq": 2, "level": "info"},
        ],
    )

    response = await client.post(
        f"/api/v1/hosts/{database.host_id}/log-sources/{source_id}/read",
        headers=operator_headers,
    )

    assert response.status_code == 502
    error = response.json()["error"]
    assert error["code"] == "agent_error"
    assert error["message"] == "agent returned a malformed log line"
    rows = await _audit_rows(database)
    assert len(rows) == 1
    assert rows[0].action == "logs.read"
    assert rows[0].result == "error"
    assert rows[0].error == "agent returned a malformed log line"


async def test_a_backfill_that_outlives_the_deadline_is_abandoned_and_audited(
    client: httpx.AsyncClient,
    operator_headers: dict[str, str],
    database: _Database,
    fake_registry: FakeAgentRegistry,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A stream that never ends is abandoned at LOG_BACKFILL_TIMEOUT with an error row."""
    source_id = await _log_source(database)
    fake_registry.register(database.host_id)

    class _HungStream:
        dropped = 0
        closed = False

        async def recv(self) -> Any:
            await asyncio.sleep(3600)
            return None

        async def aclose(self, *, notify_agent: bool = True) -> None:
            del notify_agent
            self.closed = True

    hung = _HungStream()
    monkeypatch.setattr(fake_registry, "open_stream", lambda host_id, frame: hung)
    monkeypatch.setattr(actions, "LOG_BACKFILL_TIMEOUT", 0.01)

    response = await client.post(
        f"/api/v1/hosts/{database.host_id}/log-sources/{source_id}/read",
        headers=operator_headers,
    )

    assert response.status_code == 502
    assert response.json()["error"]["message"] == (
        "the agent did not finish the log backfill before the deadline"
    )
    assert hung.closed is True
    rows = await _audit_rows(database)
    assert len(rows) == 1
    assert rows[0].action == "logs.read"
    assert rows[0].result == "error"
    assert rows[0].error == "the agent did not finish the log backfill before the deadline"


class _HostDeletingCommitSession:
    """A session double whose first commit deletes the host on another connection first.

    It stands where the handler releases its host lookup: the delete commits on an independent
    connection before the request's own commit runs, which is the window between the unlocked
    host read and the backfill's audit write.
    """

    def __init__(self, session: AsyncSession, database: _Database) -> None:
        self._session = session
        self._database = database
        self.commits = 0

    def __getattr__(self, name: str) -> Any:
        """Delegate everything else — ``execute``, ``add``, ``delete`` — untouched."""
        return getattr(self._session, name)

    async def commit(self) -> None:
        """Delete the host on an independent connection before the first commit."""
        self.commits += 1
        if self.commits == 1:
            async with self._database.factory() as deleter:
                await deleter.execute(sa.delete(Host).where(Host.id == self._database.host_id))
                await deleter.commit()
        await self._session.commit()


async def test_a_host_deleted_while_the_backfill_stream_is_open_answers_404(
    client: httpx.AsyncClient,
    operator_headers: dict[str, str],
    database: _Database,
    fake_registry: FakeAgentRegistry,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A host deleted while the agent streams answers 404 not_found and writes no audit row."""
    source_id = await _log_source(database)
    fake_registry.register(database.host_id)

    class _DeletedHostStream:
        dropped = 0
        closed = False

        async def recv(self) -> Any:
            # The delete commits on its own connection while the backfill stream is open: the
            # request's lookup transaction is already released, so nothing here holds the host
            # row. The stream then ends cleanly, as a completed read would.
            async with database.factory() as deleter:
                await deleter.execute(sa.delete(Host).where(Host.id == database.host_id))
                await deleter.commit()
            return None

        async def aclose(self, *, notify_agent: bool = True) -> None:
            del notify_agent
            self.closed = True

    stream = _DeletedHostStream()
    monkeypatch.setattr(fake_registry, "open_stream", lambda host_id, frame: stream)

    response = await client.post(
        f"/api/v1/hosts/{database.host_id}/log-sources/{source_id}/read",
        headers=operator_headers,
    )

    _assert_host_not_found(response, database.host_id)
    assert stream.closed is True
    assert await _count_host_rows(database, Host, Host.id, database.host_id) == 0
    assert await _count_host_rows(database, HostAction, HostAction.host_id, database.host_id) == 0


async def test_a_host_deleted_before_the_source_lookup_answers_404_for_the_host(
    client: httpx.AsyncClient,
    app_instance: FastAPI,
    database: _Database,
    operator_headers: dict[str, str],
    fake_registry: FakeAgentRegistry,
) -> None:
    """A host deleted as the lookup releases answers 404 "host not found", not a source refusal."""
    source_id = await _log_source(database)
    fake_registry.register(database.host_id)

    deleting = _HostDeletingCommitSession(database.session, database)

    async def _deleting_session() -> AsyncIterator[AsyncSession]:
        yield deleting

    app_instance.dependency_overrides[get_session] = _deleting_session

    response = await client.post(
        f"/api/v1/hosts/{database.host_id}/log-sources/{source_id}/read",
        headers=operator_headers,
    )

    _assert_host_not_found(response, database.host_id)
    assert deleting.commits == 1
    assert fake_registry.sent == []
    assert await _count_host_rows(database, Host, Host.id, database.host_id) == 0
    assert await _count_host_rows(database, LogSource, LogSource.host_id, database.host_id) == 0
    assert await _count_host_rows(database, HostAction, HostAction.host_id, database.host_id) == 0


async def test_a_log_backfill_claims_the_host_row_before_it_audits(
    client: httpx.AsyncClient,
    app_instance: FastAPI,
    database: _Database,
    operator_headers: dict[str, str],
    fake_registry: FakeAgentRegistry,
) -> None:
    """The backfill's audit write holds the host row lock until the request commits."""
    source_id = await _log_source(database)
    fake_registry.register(database.host_id)
    fake_registry.script_stream(
        "logs.read",
        [{"seq": 1, "ts": "2026-05-04T10:15:30Z", "level": "info", "message": "one"}],
    )

    # A successful backfill commits three times — the router releases the host lookup, the
    # service releases the source lookup, and the router commits the audit row — so the pause
    # is armed on the third: the commit that carries the pending ``host_actions`` insert,
    # after the claim the audit write takes.
    entered, release = _gate_request_commits(app_instance, database.session, pause_at=3)
    task = asyncio.create_task(
        client.post(
            f"/api/v1/hosts/{database.host_id}/log-sources/{source_id}/read",
            headers=operator_headers,
        )
    )
    try:
        await asyncio.wait_for(entered.wait(), timeout=_LOCK_PROOF_TIMEOUT_SECONDS)
        await _assert_host_row_claimed_for_update(database, database.host_id)
    finally:
        release.set()
        response = await asyncio.wait_for(task, timeout=_LOCK_PROOF_TIMEOUT_SECONDS)

    assert response.status_code == 200, response.text
    rows = await _audit_rows(database)
    assert len(rows) == 1
    assert rows[0].action == "logs.read"
    assert rows[0].result == "ok"


# ------------------------------------------------------------------- roles and bodies


@pytest.mark.parametrize(
    "suffix",
    [
        pytest.param("probe", id="probe"),
        pytest.param("log-sources/{source}/read", id="log-backfill"),
    ],
)
async def test_a_viewer_is_forbidden_on_the_host_action_routes(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    database: _Database,
    fake_registry: FakeAgentRegistry,
    suffix: str,
) -> None:
    source_id = await _log_source(database)
    path = f"/api/v1/hosts/{database.host_id}/" + suffix.format(source=source_id)

    response = await client.post(path, json={}, headers=viewer_headers)

    assert response.status_code == 403
    assert response.json()["error"]["code"] == "forbidden"
    assert fake_registry.sent == []
    assert await _audit_rows(database) == []


@pytest.mark.parametrize(
    ("suffix", "payload"),
    [
        pytest.param("probe", {"check_ids": [0]}, id="probe-zero-check-id"),
        pytest.param("probe", {"check_ids": "1"}, id="probe-check-ids-not-a-list"),
        pytest.param("probe", {"unexpected": 1}, id="probe-extra-member"),
        pytest.param(
            "log-sources/{source}/read", {"from_offset": -1}, id="backfill-negative-offset"
        ),
        pytest.param("log-sources/{source}/read", {"limit_lines": 0}, id="backfill-zero-limit"),
        pytest.param("log-sources/{source}/read", {"unexpected": 1}, id="backfill-extra-member"),
    ],
)
async def test_the_host_action_bodies_are_closed_and_bounded(
    client: httpx.AsyncClient,
    operator_headers: dict[str, str],
    database: _Database,
    fake_registry: FakeAgentRegistry,
    suffix: str,
    payload: dict[str, object],
) -> None:
    source_id = await _log_source(database)
    fake_registry.register(database.host_id)
    path = f"/api/v1/hosts/{database.host_id}/" + suffix.format(source=source_id)

    response = await client.post(path, json=payload, headers=operator_headers)

    assert response.status_code == 422
    assert response.json()["error"]["code"] == "validation_error"
    assert fake_registry.sent == []
    assert await _audit_rows(database) == []


async def test_the_host_action_routes_share_the_per_user_host_action_limit(
    client: httpx.AsyncClient,
    operator_headers: dict[str, str],
    database: _Database,
    fake_registry: FakeAgentRegistry,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The 31st host action in a minute is refused ``429`` with ``Retry-After`` (plan 0.7.3).

    The limiter refills continuously — half a token a second for the thirty-a-minute budget —
    so a burst of thirty requests that takes two seconds over HTTP refills a token as it runs
    and would admit the thirty-first. Its clock is pinned here, the seam the other limit tests
    in this suite use, so only the count decides the answer and a slow host cannot refill a
    token mid-test.
    """
    monkeypatch.setattr(deps_module, "limiter", Limiter(clock=lambda: 1_000.0))
    fake_registry.register(database.host_id)

    for _ in range(30):
        allowed = await client.post(
            f"/api/v1/hosts/{database.host_id}/log-sources/999999/read",
            headers=operator_headers,
        )
        assert allowed.status_code == 404

    refused = await client.post(
        f"/api/v1/hosts/{database.host_id}/probe",
        headers=operator_headers,
    )

    assert refused.status_code == 429
    assert refused.json()["error"]["code"] == "rate_limited"
    assert "Retry-After" in refused.headers
    assert fake_registry.sent == []
