"""Integration tests for ``app.api.routes_audit`` over the shared fixture layer.

The route's read delegates to ``app.services.audit.list_actions``, and
``app.services.audit.record`` is the only writer of ``host_actions`` rows, so nothing but real
rows written through the service, joined on a real schema and read back over real HTTP proves
the trail reaches the wire: the rows come back newest first with ``host_name`` and
``user_email`` joined beside the identifiers, each of the five published filters selects
exactly the rows it names, a half-open ``[from, to)`` window includes its start and excludes
its end, an inverted window is ``422 invalid_range``, a viewer and an operator are refused
``403 forbidden``, a request with no bearer token is ``401 unauthorized`` and an empty trail
is ``200`` with ``[]``.

The harness is the shared one in ``tests/conftest.py``: the schema is the one the Alembic
migrations build and it is truncated around every test, the application is
``app.main.create_app`` driven through ``httpx.ASGITransport``, the hosts and accounts come
from ``make_host``/``make_user``, and the bearer headers are minted by the real
``create_access_token`` through ``auth_headers``. No InfluxDB or agent channel is touched.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from app.services import audit

pytestmark = pytest.mark.integration

NOW = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
HOST_NAME = "sim-host-a"
OTHER_HOST_NAME = "sim-host-b"
OPERATOR_EMAIL = "operator@fleetview.test"
ADMIN_EMAIL = "admin@fleetview.test"
VIEWER_EMAIL = "viewer@fleetview.test"

# A host id in the canonical 26-character ULID shape that names no row in the test schema.
UNKNOWN_HOST_ID = "01BX5ZZKBKACTAV9WEVGEMMVRZ"

# The twelve members of the read contract, in one place so the field-set assertion reads once.
CONTRACT_FIELDS = {
    "id",
    "host_id",
    "host_name",
    "user_id",
    "user_email",
    "action",
    "args_summary",
    "args_digest",
    "result",
    "error",
    "started_at",
    "duration_ms",
}


def _iso(moment: datetime) -> str:
    """Render a UTC instant as the ISO-8601 text a client sends in ``from`` or ``to``."""
    return moment.isoformat().replace("+00:00", "Z")


@dataclass
class _Seeded:
    """The hosts, accounts and the three audit rows one trail test starts from."""

    restart_id: int
    deploy_id: int
    pull_id: int
    host_id: str
    other_host_id: str
    admin_id: int
    operator_id: int
    viewer_id: int
    admin_headers: dict[str, str]
    operator_headers: dict[str, str]
    viewer_headers: dict[str, str]


async def _seed(
    session: AsyncSession,
    make_host: Callable[..., Any],
    make_user: Callable[..., Any],
    auth_headers: Callable[..., Any],
) -> _Seeded:
    """Create the two hosts, the three accounts and three audit rows through the service.

    ``app.services.audit.record`` is the only writer of ``host_actions``, so the rows are
    written through it and committed once. They span two hosts, two actors and the whole
    visible order: an earlier container restart by the administrator, a deploy in the middle
    by the operator, and a later platform-originated refusal on the other host with no user
    at all.
    """
    host, _token = await make_host(name=HOST_NAME)
    other_host, _other_token = await make_host(name=OTHER_HOST_NAME)
    admin = await make_user("admin", email=ADMIN_EMAIL)
    operator = await make_user("operator", email=OPERATOR_EMAIL)
    viewer = await make_user("viewer", email=VIEWER_EMAIL)
    restart_id = await audit.record(
        session,
        actor=admin.id,
        host=host.id,
        action="container.restart",
        args={"container": "web-1"},
        result="ok",
        started_at=NOW - timedelta(minutes=10),
        duration_ms=1_250,
    )
    deploy_id = await audit.record(
        session,
        actor=operator.id,
        host=host.id,
        action="deploy.run",
        args={"target": "api"},
        result="ok",
        started_at=NOW,
        duration_ms=4_000,
    )
    pull_id = await audit.record(
        session,
        actor=None,
        host=other_host.id,
        action="image.pull",
        args={"reference": "nginx:1.27"},
        result="denied",
        error="image is not on the allowlist",
        started_at=NOW + timedelta(minutes=10),
        duration_ms=0,
    )
    await session.commit()
    return _Seeded(
        restart_id=restart_id,
        deploy_id=deploy_id,
        pull_id=pull_id,
        host_id=host.id,
        other_host_id=other_host.id,
        admin_id=admin.id,
        operator_id=operator.id,
        viewer_id=viewer.id,
        admin_headers=await auth_headers(admin),
        operator_headers=await auth_headers(operator),
        viewer_headers=await auth_headers(viewer),
    )


# --------------------------------------------------------------------------- list route


async def test_admin_lists_the_trail_newest_first_with_joined_names(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    make_host: Callable[..., Any],
    make_user: Callable[..., Any],
    auth_headers: Callable[..., Any],
) -> None:
    """The three rows come back newest first with host and user names joined for display."""
    seeded = await _seed(db_session, make_host, make_user, auth_headers)

    response = await client.get("/api/v1/host-actions", headers=seeded.admin_headers)

    assert response.status_code == 200
    rows = response.json()
    assert [row["id"] for row in rows] == [seeded.pull_id, seeded.deploy_id, seeded.restart_id]
    assert all(set(row) == CONTRACT_FIELDS for row in rows)
    pull, deploy, restart = rows
    assert pull["host_id"] == seeded.other_host_id
    assert pull["host_name"] == OTHER_HOST_NAME
    assert pull["user_id"] is None
    assert pull["user_email"] is None
    assert pull["action"] == "image.pull"
    assert pull["args_summary"] == "reference=nginx:1.27"
    assert pull["args_digest"] == audit.args_digest({"reference": "nginx:1.27"})
    assert pull["result"] == "denied"
    assert pull["error"] == "image is not on the allowlist"
    assert datetime.fromisoformat(pull["started_at"]) == NOW + timedelta(minutes=10)
    assert pull["duration_ms"] == 0
    assert deploy["host_id"] == seeded.host_id
    assert deploy["host_name"] == HOST_NAME
    assert deploy["user_id"] == seeded.operator_id
    assert deploy["user_email"] == OPERATOR_EMAIL
    assert deploy["action"] == "deploy.run"
    assert deploy["args_summary"] == "target=api"
    assert deploy["result"] == "ok"
    assert deploy["error"] is None
    assert datetime.fromisoformat(deploy["started_at"]) == NOW
    assert deploy["duration_ms"] == 4_000
    assert restart["user_id"] == seeded.admin_id
    assert restart["user_email"] == ADMIN_EMAIL
    assert restart["action"] == "container.restart"
    assert restart["args_summary"] == "container=web-1"
    assert datetime.fromisoformat(restart["started_at"]) == NOW - timedelta(minutes=10)
    assert restart["duration_ms"] == 1_250


@pytest.mark.parametrize(
    ("filters_key", "expected"),
    [
        pytest.param("host", ["pull"], id="host-id"),
        pytest.param("user", ["deploy"], id="user-id"),
        pytest.param("action", ["restart"], id="action"),
        pytest.param("both", ["deploy"], id="host-and-action-combined"),
        pytest.param("unknown-verb", [], id="unknown-verb-is-empty"),
        pytest.param("unknown-host", [], id="unknown-host-is-empty"),
    ],
)
async def test_the_filters_select_exactly_the_matching_rows(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    make_host: Callable[..., Any],
    make_user: Callable[..., Any],
    auth_headers: Callable[..., Any],
    filters_key: str,
    expected: list[str],
) -> None:
    """Each exact-match filter keeps the rows it names; an unmatched filter is an empty 200."""
    seeded = await _seed(db_session, make_host, make_user, auth_headers)
    ids = {
        "restart": seeded.restart_id,
        "deploy": seeded.deploy_id,
        "pull": seeded.pull_id,
    }
    filters = {
        "host": {"host_id": seeded.other_host_id},
        "user": {"user_id": str(seeded.operator_id)},
        "action": {"action": "container.restart"},
        "both": {"host_id": seeded.host_id, "action": "deploy.run"},
        "unknown-verb": {"action": "never.written"},
        "unknown-host": {"host_id": UNKNOWN_HOST_ID},
    }[filters_key]

    response = await client.get(
        "/api/v1/host-actions", params=filters, headers=seeded.admin_headers
    )

    assert response.status_code == 200
    assert [row["id"] for row in response.json()] == [ids[name] for name in expected]


async def test_a_half_open_window_includes_its_start_and_excludes_its_end(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    make_host: Callable[..., Any],
    make_user: Callable[..., Any],
    auth_headers: Callable[..., Any],
) -> None:
    """The window is ``[from, to)`` on ``started_at``: its start matches, its end does not."""
    seeded = await _seed(db_session, make_host, make_user, auth_headers)

    spanning = await client.get(
        "/api/v1/host-actions",
        params={
            "from": _iso(NOW - timedelta(minutes=10)),
            "to": _iso(NOW + timedelta(minutes=10)),
        },
        headers=seeded.admin_headers,
    )
    assert spanning.status_code == 200
    assert [row["id"] for row in spanning.json()] == [seeded.deploy_id, seeded.restart_id]

    single = await client.get(
        "/api/v1/host-actions",
        params={"from": _iso(NOW), "to": _iso(NOW + timedelta(seconds=1))},
        headers=seeded.admin_headers,
    )
    assert single.status_code == 200
    assert [row["id"] for row in single.json()] == [seeded.deploy_id]


async def test_an_empty_trail_is_200_with_an_empty_list(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    make_user: Callable[..., Any],
    auth_headers: Callable[..., Any],
) -> None:
    """A schema with no audit row answers an empty list, never an error."""
    admin = await make_user("admin", email=ADMIN_EMAIL)

    response = await client.get("/api/v1/host-actions", headers=await auth_headers(admin))

    assert response.status_code == 200
    assert response.json() == []


# --------------------------------------------------------------------------- error paths


async def test_an_inverted_window_is_invalid_range(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    make_host: Callable[..., Any],
    make_user: Callable[..., Any],
    auth_headers: Callable[..., Any],
) -> None:
    """A window that ends before it starts is refused ``422 invalid_range``."""
    seeded = await _seed(db_session, make_host, make_user, auth_headers)

    response = await client.get(
        "/api/v1/host-actions",
        params={"from": _iso(NOW), "to": _iso(NOW - timedelta(seconds=1))},
        headers=seeded.admin_headers,
    )

    assert response.status_code == 422
    body = response.json()
    assert set(body) == {"error"}
    assert body["error"]["code"] == "invalid_range"
    assert body["error"]["message"] == "the requested window ends before it starts"


@pytest.mark.parametrize("role", ["operator", "viewer"])
async def test_operator_and_viewer_are_forbidden(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    make_host: Callable[..., Any],
    make_user: Callable[..., Any],
    auth_headers: Callable[..., Any],
    role: str,
) -> None:
    """Roles below admin are refused ``403 forbidden`` by the route's dependency."""
    seeded = await _seed(db_session, make_host, make_user, auth_headers)
    headers = seeded.operator_headers if role == "operator" else seeded.viewer_headers

    response = await client.get("/api/v1/host-actions", headers=headers)

    assert response.status_code == 403
    assert response.json()["error"]["code"] == "forbidden"


async def test_missing_bearer_token_is_unauthorized(client: httpx.AsyncClient) -> None:
    """A request with no bearer token is refused ``401 unauthorized``."""
    response = await client.get("/api/v1/host-actions")

    assert response.status_code == 401
    assert response.json()["error"]["code"] == "unauthorized"
