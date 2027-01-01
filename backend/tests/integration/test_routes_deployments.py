"""Integration tests for ``app.api.routes_deployments`` over the shared fixture layer.

What is asserted here is the route-level edge contract of the six deployment routes plan
0.7.3 publishes: the two target routes, the history list with its four filters, the deploy
and rollback writes, and the progress socket's registration. The rows behind those answers
are written and read through a real database because the service the router delegates to —
``app.services.deployments`` — commits its deployment row, its audit row and its
``job_runs`` idempotency key inside the request's own transaction, so a fake session could
not tell an idempotent retry from a second row.

**The shared deployment wire contract lives in ``tests/integration/test_deployments.py``.**
That module asserts the six routes over the real routers, the recorded history row, the
frame payloads, the audit trail, the progress socket and the newest-first history with its
host, status and window filters, and it owns the cases this module used to repeat: the
target list and its creation, the admin-only target write, the deploy's ``202`` with its
idempotent retry and its recorded shas, the foreign-host target refusal, the offline-agent
refusal, the viewer's ``403`` on the target and deploy writes, the anonymous ``401`` on the
deploy write, and the rollback without a recorded previous revision. What stays here are the
route-level edges that module does not cover: the refusals of the writes it does not
exercise, the read routes' ``401``, the validation of every filter value, the signed 64-bit
bounds of the path and body models, the three rollback body shapes, the route table, the
push failure that still stores the target once, and the host-action rate limit ahead of the
handler.

Three contracts shape the cases below:

* **Role enforcement is the dependency's.** A request with no bearer token is ``401`` on
  both reads and on the target and rollback writes, a viewer is refused ``403`` on the
  rollback write, and neither refusal leaves a row behind.
* **Filter validation is the API's.** A status outside the lifecycle vocabulary and an
  unparseable or inverted ``from``/``to`` window answer ``422`` in the uniform envelope,
  the rejected text is never echoed, and a naive timestamp is read as UTC. ``from`` also
  takes the relative look-backs (``-1h``) ``app.influx.queries.parse_window`` owns, resolved
  against the wall clock, so the suite proves the narrowing through the real store.
* **Id resolution and the rate limit.** An unknown host, an unknown target and an unknown
  deployment are each ``404 not_found``, while a deployment id outside the signed 64-bit
  range ``deployments.id`` holds is ``422 validation_error`` from FastAPI's path validation
  before the handler runs. The deploy body's ``target_id`` is bounded the same way by the
  request model, so an id ``deployment_targets.id`` cannot hold is ``422`` before the
  handler runs while the inclusive maximum reaches the handler and answers ``404
  not_found``. A rollback accepts an omitted body, ``{}`` or an explicit key, and the
  thirty-first host action in a minute is ``429`` before any row is read.

**Harness.** Everything comes from ``tests/conftest.py``. The schema is the one the Alembic
migrations build — so the partial alert index, the partition helper and the ``tsvector``
trigger are production's — and it is truncated around every test. The application is
``app.main.create_app`` driven through ``httpx.ASGITransport`` over its own lifespan, so the
uniform error envelope and the ``Retry-After`` header come from the application's own
handlers rather than a copy of them, and every access token is minted by the real
``create_access_token`` against the conftest environment. The request session and
``session_scope()`` are the test's session, so a run's own write lands where the assertion
reads it, and ``fake_registry`` is the agent at the channel boundary, so a scripted stream
is a list of frames the service actually built. ``app.services.deployments`` keeps its
in-flight tasks and per-deployment broadcasts in process memory. The conftest singleton
reset cancels and clears that state around every test as well; a module-local autouse
fixture clears that state itself so these cases do not depend on that fixture, and cancels
anything a failing test left in flight.

The progress socket is driven in ``tests/integration/test_deployments.py``, which owns its
contract; what is asserted here is that the socket is registered at the documented path
under ``/api/v1``.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest
import sqlalchemy as sa
from fastapi import FastAPI
from fastapi.routing import APIWebSocketRoute
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.agent_hub.protocol import FrameType
from app.api import routes_deployments, routes_hosts
from app.api.deps import HOST_ACTION_LIMIT, rate_limit_key
from app.db import models
from app.db.session import get_session
from app.schemas.common import new_ulid
from app.security.ratelimit import limiter
from app.services import deployments
from tests.conftest import TEST_JWT_SECRET, FakeAgentRegistry

pytestmark = pytest.mark.integration

NOW = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)

# The idempotency keys a deployment write carries: a ULID and a UUID v4, the only two
# shapes ``app.schemas.deployments`` accepts.
REQUEST_ID = "01JQ8Z6T9K4M2X5V7B1C3D5E7H"
EXPLICIT_REQUEST_ID = "6f1a2b3c-4d5e-4f60-8a9b-0c1d2e3f4a5b"

COMMIT_ONE = "1" * 40
COMMIT_TWO = "2" * 40

# The two deployment writes whose anonymous ``401`` tests/integration/test_deployments.py
# does not assert: it refuses the anonymous deploy write itself, so only the target write
# and the rollback write are held here.
_UNAUTHENTICATED_WRITES = ("post-target", "post-rollback")


# ---------------------------------------------------------------------- module fixtures


@pytest.fixture(autouse=True)
async def _fresh_deployment_state(app_instance: FastAPI) -> AsyncIterator[None]:
    """Start and end every test with no run in flight and no broadcast left over.

    ``app.services.deployments`` keeps its runs' tasks and per-deployment broadcasts in
    process memory, and ``db_clean`` truncates with ``RESTART IDENTITY``, so a deployment
    id is reused by the next test. A broadcast left behind would answer a later
    deployment's subscriber with a run that no longer exists, so the state is cleared
    around every test — ``tests/conftest.py``'s singleton reset does so too — and anything
    still in flight is cancelled through the module's own shutdown hook. ``app_instance`` is
    requested so the session factory that hook opens is still the test's while the teardown
    runs.
    """
    deployments.reset_deployments_state()
    try:
        yield
    finally:
        if deployments.running_deployments():
            await deployments.cancel_all()
        deployments.reset_deployments_state()


# ------------------------------------------------------------------------------- helpers


def _result_payload(
    status: str, *, from_sha: str | None = None, to_sha: str | None = None
) -> dict[str, Any]:
    """Return the agent's terminal result payload for a run."""
    payload: dict[str, Any] = {"status": status}
    if from_sha is not None:
        payload["from_sha"] = from_sha
    if to_sha is not None:
        payload["to_sha"] = to_sha
    return payload


def _deployment_row(
    host: models.Host,
    target: models.DeploymentTarget,
    *,
    requested_by: int,
    status: str = "succeeded",
    started_at: datetime = NOW,
    from_sha: str | None = COMMIT_ONE,
    to_sha: str | None = COMMIT_TWO,
    kind: str = "deploy",
) -> models.Deployment:
    """Return a deployment row for ``host``'s ``target``, ready to add to a session."""
    return models.Deployment(
        host_id=host.id,
        target_id=int(target.id),
        requested_by=requested_by,
        kind=kind,
        from_sha=from_sha,
        to_sha=to_sha,
        status=status,
        started_at=started_at,
        finished_at=started_at,
        output_excerpt="fetch origin",
    )


async def _stored_deployments(session: AsyncSession) -> list[models.Deployment]:
    """Read every deployment row, ordered by id, re-read from the database.

    ``populate_existing`` makes the statement overwrite whatever the shared session holds
    in its identity map, so a run task's commit is what the assertion reads rather than the
    snapshot the test loaded a moment earlier.
    """
    statement = (
        select(models.Deployment)
        .order_by(models.Deployment.id)
        .execution_options(populate_existing=True)
    )
    return list((await session.execute(statement)).scalars())


async def _stored_run_keys(session: AsyncSession) -> list[str]:
    """Read the idempotency keys the deployment runs claimed, ordered by id."""
    statement = (
        select(models.JobRun.run_key)
        .where(models.JobRun.job == deployments.JOB_NAME)
        .order_by(models.JobRun.id)
    )
    return list((await session.execute(statement)).scalars())


async def _stored_deployment_targets(
    session: AsyncSession, host_id: str
) -> list[models.DeploymentTarget]:
    """Read one host's deployment targets, ordered by id, re-read from the database."""
    statement = (
        select(models.DeploymentTarget)
        .where(models.DeploymentTarget.host_id == host_id)
        .order_by(models.DeploymentTarget.id)
        .execution_options(populate_existing=True)
    )
    return list((await session.execute(statement)).scalars())


async def _settle_runs() -> None:
    """Await every in-flight run task, so its outcome has landed."""
    for _ in range(100):
        pending = [task for task in deployments._tasks.values() if not task.done()]
        if not pending:
            return
        await asyncio.gather(*pending, return_exceptions=True)
    raise AssertionError("a deployment task never finished")


def _deployment_write(host_id: str, kind: str) -> tuple[str, str, dict[str, object] | None]:
    """Return the method, path and body one deployment write of ``kind`` sends."""
    if kind == "post-target":
        return (
            "POST",
            f"/api/v1/hosts/{host_id}/deployment-targets",
            {
                "repo_path": "/srv/app",
                "remote": "origin",
                "branch": "main",
                "service_kind": "systemd",
                "service_name": "fleetview-demo.service",
            },
        )
    return ("POST", "/api/v1/deployments/999999/rollback", None)


# -------------------------------------------------------------------------- read refusals


@pytest.mark.parametrize(
    "path",
    [
        pytest.param("/api/v1/deployments", id="history"),
        pytest.param("/api/v1/hosts/{host_id}/deployment-targets", id="targets"),
    ],
)
async def test_a_deployment_read_without_a_bearer_token_is_unauthorized(
    client: httpx.AsyncClient, make_host: Any, path: str
) -> None:
    """Both reads are authenticated: a caller with no token is refused ``401``."""
    host, _token = await make_host()

    response = await client.get(path.format(host_id=host.id))

    assert response.status_code == 401
    assert response.json()["error"]["code"] == "unauthorized"


# ------------------------------------------------------------------------- write refusals


async def test_a_viewer_is_forbidden_on_the_rollback_write(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    viewer_headers: dict[str, str],
    make_host: Any,
    make_deployment_target: Any,
) -> None:
    """A viewer is refused ``403`` on the rollback write and leaves no row behind.

    The viewer's ``403`` on the target write and on the deploy write is asserted in
    ``tests/integration/test_deployments.py``; the rollback write is the third write the
    role matrix refuses and the one that module does not exercise.
    """
    host, _token = await make_host()
    target = await make_deployment_target(host)
    method, path, payload = _deployment_write(host.id, "post-rollback")

    response = await client.request(method, path, json=payload, headers=viewer_headers)

    assert response.status_code == 403
    assert response.json()["error"]["code"] == "forbidden"
    assert await _stored_deployments(db_session) == []
    targets = await _stored_deployment_targets(db_session, host.id)
    assert [int(row.id) for row in targets] == [int(target.id)]


@pytest.mark.parametrize("write", _UNAUTHENTICATED_WRITES)
async def test_a_deployment_write_without_a_bearer_token_is_unauthorized(
    client: httpx.AsyncClient, make_host: Any, write: str
) -> None:
    """No credential is one ``401 unauthorized`` refusal, never a write."""
    host, _token = await make_host()
    method, path, payload = _deployment_write(host.id, write)

    response = await client.request(method, path, json=payload)

    assert response.status_code == 401
    assert response.json()["error"]["code"] == "unauthorized"


# ------------------------------------------------------------------------------- history


async def test_the_history_filters_by_status_and_refuses_an_unknown_one(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    viewer_headers: dict[str, str],
    make_host: Any,
    make_deployment_target: Any,
    users: Any,
) -> None:
    """``?status=`` filters the page and a status outside the vocabulary is ``422``."""
    operator = await users.operator()
    host, _token = await make_host()
    target = await make_deployment_target(host)
    db_session.add_all(
        [
            _deployment_row(host, target, requested_by=operator.id, status="succeeded"),
            _deployment_row(host, target, requested_by=operator.id, status="failed", to_sha=None),
            _deployment_row(host, target, requested_by=operator.id, status="running", to_sha=None),
        ]
    )
    await db_session.commit()

    filtered = await client.get("/api/v1/deployments?status=failed", headers=viewer_headers)
    assert filtered.status_code == 200
    assert [row["status"] for row in filtered.json()] == ["failed"]

    refused = await client.get("/api/v1/deployments?status=bogus", headers=viewer_headers)
    assert refused.status_code == 422
    assert refused.json()["error"]["code"] == "validation_error"
    assert "bogus" not in refused.text


async def test_a_relative_from_look_back_narrows_the_history(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    viewer_headers: dict[str, str],
    make_host: Any,
    make_deployment_target: Any,
    users: Any,
) -> None:
    """``from=-1h`` bounds the window an hour before now, so only the recent row is returned."""
    operator = await users.operator()
    host, _token = await make_host()
    target = await make_deployment_target(host)
    now = datetime.now(UTC)
    older = _deployment_row(
        host, target, requested_by=operator.id, started_at=now - timedelta(hours=3)
    )
    recent = _deployment_row(
        host, target, requested_by=operator.id, started_at=now - timedelta(minutes=10)
    )
    db_session.add_all([older, recent])
    await db_session.commit()

    response = await client.get("/api/v1/deployments?from=-1h", headers=viewer_headers)

    assert response.status_code == 200
    assert [row["id"] for row in response.json()] == [int(recent.id)]


@pytest.mark.parametrize(
    ("rejected", "message", "details"),
    [
        pytest.param(
            "-731d",
            "the from look-back must be greater than zero and at most 730 days",
            {"parameter": "from", "max_days": 730},
            id="past-the-look-back-ceiling",
        ),
        pytest.param(
            "-0h",
            "the from look-back must be greater than zero and at most 730 days",
            {"parameter": "from", "max_days": 730},
            id="zero-look-back",
        ),
        pytest.param(
            "-1w",
            "the from parameter is not an ISO-8601 timestamp",
            {"parameter": "from"},
            id="unit-outside-the-look-back-vocabulary",
        ),
    ],
)
async def test_a_look_back_out_of_range_is_invalid_range(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    rejected: str,
    message: str,
    details: dict[str, object],
) -> None:
    """A look-back past the ceiling, zero, or in an unknown unit is ``422`` and never echoed."""
    response = await client.get(f"/api/v1/deployments?from={rejected}", headers=viewer_headers)

    assert response.status_code == 422
    error = response.json()["error"]
    assert error["code"] == "invalid_range"
    assert error["message"] == message
    assert error["details"] == details
    assert rejected not in response.text


async def test_a_naive_window_timestamp_is_read_as_utc(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    viewer_headers: dict[str, str],
    make_host: Any,
    make_deployment_target: Any,
    users: Any,
) -> None:
    """A bare local timestamp is UTC, the rule ``app.influx.queries.parse_window`` applies."""
    operator = await users.operator()
    host, _token = await make_host()
    target = await make_deployment_target(host)
    row = _deployment_row(host, target, requested_by=operator.id, started_at=NOW)
    db_session.add(row)
    await db_session.commit()

    before = await client.get(
        "/api/v1/deployments?from=2026-05-04T10:15:31", headers=viewer_headers
    )
    assert before.status_code == 200
    assert before.json() == []

    exact = await client.get(
        "/api/v1/deployments?from=2026-05-04T10:15:30&to=2026-05-04T10:15:30",
        headers=viewer_headers,
    )
    assert exact.status_code == 200
    assert [item["id"] for item in exact.json()] == [int(row.id)]


async def test_a_blank_filter_is_read_as_absent(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    viewer_headers: dict[str, str],
    make_host: Any,
    make_deployment_target: Any,
    users: Any,
) -> None:
    """``?host_id=&status=&from=&to=`` names no filter, so the whole page is answered."""
    operator = await users.operator()
    host, _token = await make_host()
    target = await make_deployment_target(host)
    row = _deployment_row(host, target, requested_by=operator.id, status="succeeded")
    db_session.add(row)
    await db_session.commit()

    response = await client.get(
        "/api/v1/deployments?host_id=&status=&from=&to=", headers=viewer_headers
    )

    assert response.status_code == 200
    assert [item["id"] for item in response.json()] == [int(row.id)]


@pytest.mark.parametrize("parameter", ["from", "to"])
async def test_an_unparseable_window_parameter_is_invalid_range(
    client: httpx.AsyncClient, viewer_headers: dict[str, str], parameter: str
) -> None:
    """A window end that is not a timestamp is ``422 invalid_range`` and never echoed."""
    rejected = "not-a-timestamp"

    response = await client.get(
        f"/api/v1/deployments?{parameter}={rejected}", headers=viewer_headers
    )

    assert response.status_code == 422
    body = response.json()
    assert body["error"]["code"] == "invalid_range"
    assert body["error"]["details"] == {"parameter": parameter}
    assert rejected not in response.text


async def test_an_inverted_window_is_invalid_range(
    client: httpx.AsyncClient, viewer_headers: dict[str, str]
) -> None:
    """A window that ends before it starts is refused, not answered with an empty page."""
    response = await client.get(
        "/api/v1/deployments?from=2026-05-05T00:00:00Z&to=2026-05-04T00:00:00Z",
        headers=viewer_headers,
    )

    assert response.status_code == 422
    assert response.json()["error"]["code"] == "invalid_range"
    assert response.json()["error"]["message"] == "the requested window ends before it starts"


# ------------------------------------------------------------------------------- deploys


async def test_a_deploy_naming_an_unknown_target_is_not_found(
    client: httpx.AsyncClient,
    operator_headers: dict[str, str],
    make_host: Any,
    make_deployment_target: Any,
) -> None:
    """A target id that names no target is ``404 not_found`` with the id in the details."""
    host, _token = await make_host()
    await make_deployment_target(host)

    response = await client.post(
        "/api/v1/deployments",
        json={
            "host_id": host.id,
            "target_id": 9_999_999,
            "request_id": REQUEST_ID,
        },
        headers=operator_headers,
    )

    assert response.status_code == 404
    assert response.json()["error"]["code"] == "not_found"
    assert response.json()["error"]["details"] == {"target_id": 9_999_999}


async def test_a_deploy_naming_an_unknown_host_is_not_found(
    client: httpx.AsyncClient,
    operator_headers: dict[str, str],
    make_host: Any,
    make_deployment_target: Any,
) -> None:
    """A host id that names no host is ``404 not_found`` with the id in the details."""
    host, _token = await make_host()
    target = await make_deployment_target(host)
    unknown = new_ulid()

    response = await client.post(
        "/api/v1/deployments",
        json={
            "host_id": unknown,
            "target_id": int(target.id),
            "request_id": REQUEST_ID,
        },
        headers=operator_headers,
    )

    assert response.status_code == 404
    assert response.json()["error"]["code"] == "not_found"
    assert response.json()["error"]["details"] == {"host_id": unknown}


async def test_a_malformed_host_id_on_the_target_list_is_422_invalid_host_id(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
) -> None:
    """A path id that is not a 26-character uppercase ULID is ``422 invalid_host_id``.

    The target list is a host-scoped read, so its path id passes the same gate every host
    route uses (plan 0.7.2): one fixed message, no echo of the rejected text, and the same
    answer a malformed ``host_ids`` selection gives.
    """
    malformed = "not-an-ulid"

    response = await client.get(
        f"/api/v1/hosts/{malformed}/deployment-targets", headers=viewer_headers
    )

    assert response.status_code == 422
    assert response.json() == {
        "error": {
            "code": "invalid_host_id",
            "message": "host_id must be a 26-character uppercase ULID",
            "details": {},
        }
    }
    assert malformed not in response.text


@pytest.mark.parametrize("target_id", [0, 1 << 63, 2**64])
async def test_a_deploy_target_id_outside_the_signed_64_bit_range_is_refused_422(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    operator_headers: dict[str, str],
    make_host: Any,
    make_deployment_target: Any,
    target_id: int,
) -> None:
    """A body id the ``deployment_targets.id`` bigint cannot hold is ``422 validation_error``.

    The bound belongs to the request model, so FastAPI refuses the body before the handler
    runs: the driver never sees a bind it would reject and the request answers ``422``
    rather than ``500``. No value names a row, none is echoed back, and no deployment row
    is written.
    """
    host, _token = await make_host()
    await make_deployment_target(host)

    response = await client.post(
        "/api/v1/deployments",
        json={
            "host_id": host.id,
            "target_id": target_id,
            "request_id": REQUEST_ID,
        },
        headers=operator_headers,
    )

    assert response.status_code == 422
    error = response.json()["error"]
    assert error["code"] == "validation_error"
    assert error["message"] == "the request failed validation"
    assert "target_id" in error["details"]["fields"]
    assert str(target_id) not in response.text
    assert await _stored_deployments(db_session) == []


async def test_a_deploy_target_id_at_the_signed_64_bit_maximum_reaches_the_handler(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    operator_headers: dict[str, str],
    make_host: Any,
    make_deployment_target: Any,
) -> None:
    """The signed 64-bit maximum is inclusive: it is in range, so the handler answers ``404``.

    ``deployment_targets.id`` holds ``2**63 - 1``, so the body is accepted and the lookup
    runs; the id names no target — the identity sequence is far below it — and the route
    answers ``404 not_found`` carrying the id rather than refusing it ``422``.
    """
    host, _token = await make_host()
    await make_deployment_target(host)
    max_id = (1 << 63) - 1

    response = await client.post(
        "/api/v1/deployments",
        json={
            "host_id": host.id,
            "target_id": max_id,
            "request_id": REQUEST_ID,
        },
        headers=operator_headers,
    )

    assert response.status_code == 404
    assert response.json()["error"]["code"] == "not_found"
    assert response.json()["error"]["details"] == {"target_id": max_id}
    assert await _stored_deployments(db_session) == []


# ---------------------------------------------------------------------------- rollbacks


async def test_a_rollback_accepts_an_omitted_body_an_empty_object_and_an_explicit_key(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    operator_headers: dict[str, str],
    make_host: Any,
    make_deployment_target: Any,
    users: Any,
    fake_registry: FakeAgentRegistry,
) -> None:
    """All three documented body shapes answer ``202`` with the new rollback row's id.

    A rollback is a new ``kind='rollback'`` row whose shas reverse the deployment it names;
    the deployment it reverses keeps its own record (plan 0.7.2). Two bodyless clicks on one
    deployment derive the same key, so the second answers the row the first created.
    """
    operator = await users.operator()
    host, _token = await make_host()
    target = await make_deployment_target(host)
    rows = [
        _deployment_row(
            host, target, requested_by=operator.id, started_at=NOW - timedelta(minutes=3)
        ),
        _deployment_row(
            host, target, requested_by=operator.id, started_at=NOW - timedelta(minutes=2)
        ),
        _deployment_row(
            host, target, requested_by=operator.id, started_at=NOW - timedelta(minutes=1)
        ),
    ]
    db_session.add_all(rows)
    await db_session.commit()
    omitted, empty_body, explicit = (int(row.id) for row in rows)
    fake_registry.register(host.id)

    fake_registry.script_stream(
        "deploy.rollback",
        [_result_payload("succeeded", from_sha=COMMIT_TWO, to_sha=COMMIT_ONE)],
    )
    no_body = await client.post(f"/api/v1/deployments/{omitted}/rollback", headers=operator_headers)
    await _settle_runs()
    assert no_body.status_code == 202
    rollback_id = no_body.json()["deployment_id"]
    assert list(no_body.json()) == ["deployment_id"]
    assert rollback_id not in {omitted, empty_body, explicit}

    fake_registry.script_stream(
        "deploy.rollback",
        [_result_payload("succeeded", from_sha=COMMIT_TWO, to_sha=COMMIT_ONE)],
    )
    first_empty = await client.post(
        f"/api/v1/deployments/{empty_body}/rollback", json={}, headers=operator_headers
    )
    await _settle_runs()
    assert first_empty.status_code == 202
    repeated_empty = await client.post(
        f"/api/v1/deployments/{empty_body}/rollback", json={}, headers=operator_headers
    )
    assert repeated_empty.status_code == 202
    assert repeated_empty.json() == first_empty.json()

    fake_registry.script_stream(
        "deploy.rollback",
        [_result_payload("succeeded", from_sha=COMMIT_TWO, to_sha=COMMIT_ONE)],
    )
    first_explicit = await client.post(
        f"/api/v1/deployments/{explicit}/rollback",
        json={"request_id": EXPLICIT_REQUEST_ID},
        headers=operator_headers,
    )
    await _settle_runs()
    assert first_explicit.status_code == 202
    repeated_explicit = await client.post(
        f"/api/v1/deployments/{explicit}/rollback",
        json={"request_id": EXPLICIT_REQUEST_ID},
        headers=operator_headers,
    )
    assert repeated_explicit.status_code == 202
    assert repeated_explicit.json() == first_explicit.json()

    stored = {int(row.id): row for row in await _stored_deployments(db_session)}
    created = stored[rollback_id]
    assert created.kind == "rollback"
    assert (created.from_sha, created.to_sha) == (COMMIT_TWO, COMMIT_ONE)
    assert created.status == "succeeded"
    reversed_row = stored[omitted]
    assert (reversed_row.kind, reversed_row.status) == ("deploy", "succeeded")
    assert (reversed_row.from_sha, reversed_row.to_sha) == (COMMIT_ONE, COMMIT_TWO)
    assert len(stored) == 6
    # The bodyless rollbacks claimed the derived key the docs publish, one per deployment.
    run_keys = await _stored_run_keys(db_session)
    assert f"rollback:{omitted}" in run_keys
    assert f"rollback:{empty_body}" in run_keys
    assert EXPLICIT_REQUEST_ID in run_keys


@pytest.mark.parametrize("deployment_id", [0, 1 << 63])
async def test_a_rollback_id_outside_the_signed_64_bit_range_is_refused_422(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    operator_headers: dict[str, str],
    deployment_id: int,
) -> None:
    """A path id the ``deployments.id`` bigint cannot hold is ``422 validation_error``.

    The bound belongs to the path parameter, so FastAPI refuses the id before the handler
    runs: the driver never sees a bind it would reject and the request answers ``422``
    rather than ``500``. Neither value names a row and none is echoed back.
    """
    response = await client.post(
        f"/api/v1/deployments/{deployment_id}/rollback", headers=operator_headers
    )

    assert response.status_code == 422
    error = response.json()["error"]
    assert error["code"] == "validation_error"
    assert error["message"] == "the request failed validation"
    assert set(error["details"]["fields"]) == {"id"}
    assert str(deployment_id) not in response.text
    assert await _stored_deployments(db_session) == []


@pytest.mark.parametrize("deployment_id", [999999, (1 << 63) - 1])
async def test_rollback_of_an_unknown_deployment_is_not_found(
    client: httpx.AsyncClient, operator_headers: dict[str, str], deployment_id: int
) -> None:
    """A deployment id that names no row is ``404 not_found`` with the id in the details.

    The signed 64-bit maximum is inclusive: it is in range for ``deployments.id``, so the
    handler runs and answers ``404`` rather than FastAPI refusing it ``422``.
    """
    response = await client.post(
        f"/api/v1/deployments/{deployment_id}/rollback", headers=operator_headers
    )

    assert response.status_code == 404
    assert response.json()["error"]["code"] == "not_found"
    assert response.json()["error"]["details"] == {"deployment_id": deployment_id}


# ------------------------------------------------------------------------------ openapi


async def test_openapi_lists_the_deployment_routes_and_the_socket(
    app_instance: FastAPI,
) -> None:
    """The five HTTP operations and the progress socket are mounted under ``/api/v1``."""
    paths = app_instance.openapi()["paths"]
    expected = {
        "/api/v1/hosts/{id}/deployment-targets": {"get", "post"},
        "/api/v1/deployments": {"get", "post"},
        "/api/v1/deployments/{id}/rollback": {"post"},
    }
    for template, methods in expected.items():
        assert template in paths
        assert methods <= set(paths[template])

    sockets = [
        route for route in routes_deployments.router.routes if isinstance(route, APIWebSocketRoute)
    ]
    assert [route.path for route in sockets] == ["/deployments/{id}/stream"]
    assert app_instance.url_path_for("stream_deployment", id=7) == "/api/v1/deployments/7/stream"


# ------------------------------------------------------------- push failures keep a store


async def test_a_config_sync_push_failure_still_stores_the_target_once(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    caplog: pytest.LogCaptureFixture,
    admin_headers: dict[str, str],
    make_host: Any,
    make_deployment_target: Any,
    fake_registry: FakeAgentRegistry,
) -> None:
    """A push the agent refuses or never answers leaves ``201`` and exactly one row.

    The real ``app.api.routes_hosts.push_config_sync`` runs here; the agent at the channel
    boundary is scripted to refuse the push with the ``agent_error`` a push timeout or an
    agent refusal produces. The row is committed before the push, so the request answers
    ``201`` with the stored target: a caller is never handed a failed write for a target
    that exists, and a retry cannot insert a second identical row. The failure reaches the
    log as one warning naming the host and the code, carrying neither the pushed payload nor
    a token (plan 0.14.1, 0.4.2).
    """
    host, _token = await make_host()
    existing = await make_deployment_target(host)
    fake_registry.register(host.id)
    fake_registry.expect_error("config.sync", "agent did not answer within 5.0s")

    with caplog.at_level(logging.WARNING):
        created = await client.post(
            f"/api/v1/hosts/{host.id}/deployment-targets",
            json={
                "repo_path": "/srv/app-release",
                "remote": "origin",
                "branch": "main",
                "service_kind": "systemd",
                "service_name": "fleetview-demo.service",
            },
            headers=admin_headers,
        )

    assert created.status_code == 201
    body = created.json()
    assert list(body) == ["target"]
    target = body["target"]
    assert list(target) == [
        "id",
        "repo_path",
        "remote",
        "branch",
        "service_kind",
        "service_name",
        "compose_file",
        "rejection_reason",
    ]
    assert {key: value for key, value in target.items() if key != "id"} == {
        "repo_path": "/srv/app-release",
        "remote": "origin",
        "branch": "main",
        "service_kind": "systemd",
        "service_name": "fleetview-demo.service",
        "compose_file": None,
        "rejection_reason": None,
    }
    assert [host_id for host_id, _frame in fake_registry.sent] == [host.id]
    assert [frame.type for _host_id, frame in fake_registry.sent] == [FrameType.CONFIG_SYNC]

    stored = await _stored_deployment_targets(db_session, host.id)
    assert [int(row.id) for row in stored] == [int(existing.id), target["id"]]
    assert len([row for row in stored if int(row.id) != int(existing.id)]) == 1

    warnings = [
        record
        for record in caplog.records
        if record.levelno == logging.WARNING and record.name == routes_hosts.logger.name
    ]
    assert len(warnings) == 1
    message = warnings[0].getMessage()
    assert host.id in message
    assert "agent_error" in message
    for pushed_value in ("/srv/app-release", "fleetview-demo.service", "repo_path"):
        assert pushed_value not in message
    assert "token" not in message.lower()
    assert TEST_JWT_SECRET not in message


async def test_a_refused_deployment_target_is_marked_on_the_list_and_cleared_later(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    make_host: Any,
    make_deployment_target: Any,
    fake_registry: FakeAgentRegistry,
) -> None:
    """A target the host's agent refused is marked on the list, its accepted sibling null.

    The agent anchors every pushed ``repo_path`` and ``compose_file`` to the deployment
    paths its local ``agent.yaml`` grants and reports the entries it refused in its
    ``response`` frame (plan 0.4.3). The create answer carries the newly stored row with
    no refusal of its own, the list marks the refused row with the agent's refusal text,
    and a later push the agent accepts clears the mark.
    """
    host, _token = await make_host()
    existing = await make_deployment_target(host)
    fake_registry.register(host.id)
    reason = (
        'deployment_targets[0].repo_path "/srv/app" is outside the locally granted roots '
        '["/srv/deploy"]'
    )

    fake_registry.expect(
        "config.sync",
        {
            "applied": True,
            "log_sources": 0,
            "deployment_targets": 2,
            "service_checks": 0,
            "rejected": [
                {
                    "list": "deployment_targets",
                    "index": 0,
                    "id": str(existing.id),
                    "reason": reason,
                }
            ],
        },
    )
    created = await client.post(
        f"/api/v1/hosts/{host.id}/deployment-targets",
        json={
            "repo_path": "/srv/deploy",
            "remote": "origin",
            "branch": "main",
            "service_kind": "systemd",
            "service_name": "fleetview-demo.service",
        },
        headers=admin_headers,
    )
    assert created.status_code == 201, created.text
    target = created.json()["target"]
    assert target["rejection_reason"] is None

    listed = await client.get(
        f"/api/v1/hosts/{host.id}/deployment-targets",
        headers=admin_headers,
    )
    assert listed.status_code == 200
    rows = {row["id"]: row for row in listed.json()}
    assert rows[int(existing.id)]["rejection_reason"] == reason
    assert rows[int(target["id"])]["rejection_reason"] is None

    fake_registry.expect("config.sync", {"applied": True, "deployment_targets": 2})
    second = await client.post(
        f"/api/v1/hosts/{host.id}/deployment-targets",
        json={
            "repo_path": "/srv/deploy",
            "remote": "origin",
            "branch": "release",
            "service_kind": "systemd",
            "service_name": "fleetview-demo.service",
        },
        headers=admin_headers,
    )
    assert second.status_code == 201, second.text
    listed_after = await client.get(
        f"/api/v1/hosts/{host.id}/deployment-targets",
        headers=admin_headers,
    )
    assert [row["rejection_reason"] for row in listed_after.json()] == [None, None, None]


# ---------------------------------------------------- rollback host-action rate limit


async def test_a_rollback_under_the_host_action_limit_is_accepted(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    operator_headers: dict[str, str],
    make_host: Any,
    make_deployment_target: Any,
    users: Any,
    fake_registry: FakeAgentRegistry,
) -> None:
    """An operator inside their 30-a-minute budget still rolls back and gets ``202``.

    The host-action limit plan 0.7.3 publishes is a dependency of the rollback route
    rather than a check in its body, so the rollback the contract describes — a new
    ``kind='rollback'`` row whose id is the answer — is unchanged for a caller who has
    spent none of their budget.
    """
    operator = await users.operator()
    host, _token = await make_host()
    target = await make_deployment_target(host)
    row = _deployment_row(
        host, target, requested_by=operator.id, started_at=NOW - timedelta(minutes=1)
    )
    db_session.add(row)
    await db_session.commit()
    reversed_id = int(row.id)
    fake_registry.register(host.id)
    fake_registry.script_stream(
        "deploy.rollback",
        [_result_payload("succeeded", from_sha=COMMIT_TWO, to_sha=COMMIT_ONE)],
    )

    response = await client.post(
        f"/api/v1/deployments/{reversed_id}/rollback", headers=operator_headers
    )
    await _settle_runs()

    assert response.status_code == 202
    rollback_id = response.json()["deployment_id"]
    stored = {
        int(stored_row.id): stored_row for stored_row in await _stored_deployments(db_session)
    }
    assert set(stored) == {reversed_id, rollback_id}
    assert stored[rollback_id].kind == "rollback"
    assert (stored[rollback_id].from_sha, stored[rollback_id].to_sha) == (COMMIT_TWO, COMMIT_ONE)
    assert stored[reversed_id].kind == "deploy"
    assert len(fake_registry.handles) == 1


async def test_a_rollback_past_the_host_action_limit_is_rate_limited_before_any_row_is_read(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    operator_headers: dict[str, str],
    make_host: Any,
    make_deployment_target: Any,
    users: Any,
    fake_registry: FakeAgentRegistry,
) -> None:
    """The thirty-first host action in a minute is ``429``; nothing is read or written.

    ``app.api.deps.rate_limit(key='user')`` spends the operator's host-action bucket,
    ``deps.rate_limit_key('user', operator.id, *HOST_ACTION_LIMIT)``, so thirty calls on
    that key are exactly the operator's own allowance. The refusal is the uniform envelope
    with ``rate_limited``, the whole-second wait in ``details['retry_after']`` and the same
    number in the ``Retry-After`` header; no rollback row is written and an id that names no
    row is refused the same way, which is what "before any row is read" means.
    """
    operator = await users.operator()
    host, _token = await make_host()
    target = await make_deployment_target(host)
    row = _deployment_row(
        host, target, requested_by=operator.id, started_at=NOW - timedelta(minutes=1)
    )
    db_session.add(row)
    await db_session.commit()
    reversed_id = int(row.id)
    fake_registry.register(host.id)
    fake_registry.script_stream(
        "deploy.rollback",
        [_result_payload("succeeded", from_sha=COMMIT_TWO, to_sha=COMMIT_ONE)],
    )
    limit, window = HOST_ACTION_LIMIT
    action_key = rate_limit_key("user", operator.id, limit, window)
    for _ in range(limit):
        limiter.check(action_key, limit, window)

    response = await client.post(
        f"/api/v1/deployments/{reversed_id}/rollback", headers=operator_headers
    )
    await _settle_runs()

    assert response.status_code == 429
    error = response.json()["error"]
    assert error["code"] == "rate_limited"
    retry_after = error["details"]["retry_after"]
    assert isinstance(retry_after, int)
    assert retry_after >= 1
    assert response.headers["Retry-After"] == str(retry_after)
    assert [int(stored_row.id) for stored_row in await _stored_deployments(db_session)] == [
        reversed_id
    ]
    assert fake_registry.sent == []

    unknown = await client.post("/api/v1/deployments/999999/rollback", headers=operator_headers)
    assert unknown.status_code == 429
    assert unknown.json()["error"]["code"] == "rate_limited"


# ------------------------------------- deployment-target write: the host-row claim
#
# ``create_deployment_target`` inserts a ``deployment_targets`` row whose ``host_id`` is a
# ``hosts.id ON DELETE CASCADE`` foreign key, so a host delete committing between the
# handler's read of the host and its commit leaves the insert with no parent row:
# PostgreSQL refuses it with a foreign-key violation (SQLSTATE 23503), SQLAlchemy raises
# IntegrityError and the API answers ``500 internal_error`` instead of the ``404 not_found``
# a host that is gone answers. The handler claims the host row ``FOR UPDATE`` before it
# inserts, the claim ``delete_host`` and the host-subresource writers of
# ``app.api.routes_hosts`` make, so a delete and a target write of the same host run one
# after the other (plan 0.7.3, 0.14.1).

# How long a paused handler is held and how long the lock probe may take, in seconds. A
# bound rather than a wait: the handshake releases the handler as soon as the probe has been
# answered, so a healthy run pays nothing and a broken one fails rather than hanging.
_LOCK_PROOF_TIMEOUT_SECONDS = 5.0

# The target a create posts: the checkout and the unit the simulated hosts run (plan 0.10.1).
_TARGET_BODY: dict[str, Any] = {
    "repo_path": "/srv/app-release",
    "remote": "origin",
    "branch": "main",
    "service_kind": "systemd",
    "service_name": "fleetview-demo.service",
}


class _GatedCommitSession:
    """A session double whose ``commit`` pauses until the test releases it.

    The handler has read the host under its row lock and staged the insert when it reaches
    the commit, so its transaction is still open and an independent connection can probe the
    lock before the write lands. Everything else is delegated to the real session, whose
    commit runs once the test releases the pause.
    """

    def __init__(
        self, session: AsyncSession, entered: asyncio.Event, release: asyncio.Event
    ) -> None:
        self._session = session
        self._entered = entered
        self._release = release

    def __getattr__(self, name: str) -> Any:
        """Delegate everything else — ``execute``, ``add``, ``flush`` — untouched."""
        return getattr(self._session, name)

    async def commit(self) -> None:
        """Signal the pause, wait to be released, then commit the real session."""
        self._entered.set()
        await asyncio.wait_for(self._release.wait(), timeout=_LOCK_PROOF_TIMEOUT_SECONDS)
        await self._session.commit()


def _pin_one_session_per_request(app_instance: FastAPI, engine: AsyncEngine) -> None:
    """Point the request dependency at one fresh session per request.

    The shared application hands every request the test's single session, which would put
    two overlapping requests on one connection and one transaction and so serialize them
    before either could race the other.
    """
    factory = async_sessionmaker(bind=engine, expire_on_commit=False)

    async def _per_request_session() -> AsyncIterator[AsyncSession]:
        """Yield one session per request, rolled back on any exception as ``get_session``."""
        async with factory() as session:
            try:
                yield session
            except BaseException:
                await session.rollback()
                raise

    app_instance.dependency_overrides[get_session] = _per_request_session


async def _assert_host_row_locked(engine: AsyncEngine, host_id: str) -> None:
    """Prove another transaction holds the host row lock: ``FOR UPDATE NOWAIT`` is refused.

    PostgreSQL answers SQLSTATE ``55P03`` (lock not available) instead of waiting, so the
    probe makes the proof without depending on a timeout. SQLAlchemy wraps the driver's
    error, so the SQLSTATE is read from the wrapped error rather than matched on one
    exception class.
    """
    with pytest.raises(sa.exc.DBAPIError) as refusal:
        async with engine.connect() as probe:
            await probe.execute(
                sa.text("SELECT id FROM hosts WHERE id = :host_id FOR UPDATE NOWAIT"),
                {"host_id": host_id},
            )
    wrapped = refusal.value.orig
    sqlstate = getattr(wrapped, "sqlstate", None) or getattr(wrapped, "pgcode", None)
    assert sqlstate == "55P03", f"expected a lock conflict, got {refusal.value!r}"


async def test_creating_a_deployment_target_claims_the_host_row_before_it_writes(
    client: httpx.AsyncClient,
    app_instance: FastAPI,
    db_session: AsyncSession,
    db_engine: AsyncEngine,
    admin_headers: dict[str, str],
    make_host: Any,
) -> None:
    """A target insert holds the host row lock from its read until its commit.

    The request session is replaced with one whose ``commit`` waits for the test, so the
    handler stands between its read of the host and its commit with nothing written yet. An
    independent connection asking for the same host row ``FOR UPDATE NOWAIT`` is refused
    SQLSTATE ``55P03`` while it stands there — the lock a concurrent delete must wait on;
    without the claim the probe would take the row, the delete would commit and the insert
    would meet a host row the cascade had removed (plan 0.7.3, 0.14.1).
    """
    host, _token = await make_host()
    entered = asyncio.Event()
    release = asyncio.Event()
    gated = _GatedCommitSession(db_session, entered, release)

    async def _gated_session() -> AsyncIterator[AsyncSession]:
        yield gated

    app_instance.dependency_overrides[get_session] = _gated_session
    task = asyncio.create_task(
        client.post(
            f"/api/v1/hosts/{host.id}/deployment-targets",
            json=_TARGET_BODY,
            headers=admin_headers,
        )
    )
    try:
        await asyncio.wait_for(entered.wait(), timeout=_LOCK_PROOF_TIMEOUT_SECONDS)
        await _assert_host_row_locked(db_engine, host.id)
    finally:
        release.set()
        response = await asyncio.wait_for(task, timeout=_LOCK_PROOF_TIMEOUT_SECONDS)

    assert response.status_code == 201, response.text
    assert list(response.json()) == ["target"]
    stored = await _stored_deployment_targets(db_session, host.id)
    assert [int(row.id) for row in stored] == [int(response.json()["target"]["id"])]


async def test_a_deployment_target_write_overlapping_a_host_delete_answers_201_or_404_never_500(
    app_instance: FastAPI,
    db_session: AsyncSession,
    db_engine: AsyncEngine,
    admin_headers: dict[str, str],
    make_host: Any,
) -> None:
    """A target write whose host is deleted underneath it answers 201 or 404, never a 500.

    The target insert and the host delete run on sessions of their own so the two really
    overlap. Claiming the host row ``FOR UPDATE`` orders them: the delete either commits
    first, which leaves the create's locked read with no row to answer ``404 not_found``, or
    the create commits first and the delete then removes the host and its cascade. Either
    way the delete answers ``204``, the create answers its ``201`` or the uniform
    ``not_found`` envelope, and no orphan target row survives the cascade (plan 0.7.3,
    0.14.1).
    """
    host, _token = await make_host()
    _pin_one_session_per_request(app_instance, db_engine)

    transport = httpx.ASGITransport(app=app_instance)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as http_client:
        created, deleted = await asyncio.gather(
            http_client.post(
                f"/api/v1/hosts/{host.id}/deployment-targets",
                json=_TARGET_BODY,
                headers=admin_headers,
            ),
            http_client.delete(f"/api/v1/hosts/{host.id}", headers=admin_headers),
        )

    assert deleted.status_code == 204, deleted.text
    assert created.status_code in {201, 404}, (
        f"expected a stored target or not_found, got {created.status_code}: {created.text}"
    )
    if created.status_code == 404:
        error = created.json()["error"]
        assert error["code"] == "not_found"
        assert error["message"] == "host not found"
        assert error["details"] == {"host_id": host.id}
    else:
        assert list(created.json()) == ["target"]

    # The delete committed its cascade whichever request went first: no host row and no
    # target row remain.
    assert (
        await db_session.scalar(
            sa.select(sa.func.count()).select_from(models.Host).where(models.Host.id == host.id)
        )
        == 0
    )
    assert (
        await db_session.scalar(
            sa.select(sa.func.count())
            .select_from(models.DeploymentTarget)
            .where(models.DeploymentTarget.host_id == host.id)
        )
        == 0
    )


# ------------------------------------------------- deployment write: the host-row claim
#
# ``create_deployment`` hands the host it reads to ``app.services.deployments.start_deploy``,
# which inserts a ``deployments`` row and a ``host_actions`` audit row — both ``hosts.id ON
# DELETE CASCADE`` children — and commits; the refusal paths it can answer write and commit
# an audit row of their own. A host delete committing between the handler's read of the host
# and that commit leaves the insert with no parent row: PostgreSQL refuses it with a
# foreign-key violation (SQLSTATE 23503), SQLAlchemy raises IntegrityError and the API
# answers ``500 internal_error`` instead of the ``404 not_found`` a host that is gone answers.
# The handler claims the host row ``FOR UPDATE`` before the target is resolved, the claim
# ``delete_host`` makes, so a delete and a deploy of the same host run one after the other
# (plan 0.7.3, 0.14.1).


def _deploy_body(host_id: str, target_id: int) -> dict[str, Any]:
    """Return the body ``POST /api/v1/deployments`` takes for one host's target."""
    return {"host_id": host_id, "target_id": target_id, "request_id": REQUEST_ID}


async def _stored_host_actions(session: AsyncSession, host_id: str) -> list[models.HostAction]:
    """Read one host's audit rows, ordered by id, re-read from the database."""
    statement = (
        select(models.HostAction)
        .where(models.HostAction.host_id == host_id)
        .order_by(models.HostAction.id)
        .execution_options(populate_existing=True)
    )
    return list((await session.execute(statement)).scalars())


class _GatedDeploySession:
    """A session double that pauses the deploy handler at two points the test names.

    ``lookup`` is an ``(entered, release)`` pair the handler stands at while resolving the
    request's ``deployment_targets`` row: ``create_deployment`` has claimed the host by then
    and ``app.services.deployments.start_deploy`` has written nothing yet. ``commit`` is the
    pair it stands at before committing the handler's transaction. A released pair stays
    open, and every other attribute — ``execute``, ``add``, ``flush``, ``begin_nested`` — is
    delegated to the real session untouched.
    """

    def __init__(
        self,
        session: AsyncSession,
        *,
        lookup: tuple[asyncio.Event, asyncio.Event],
        commit: tuple[asyncio.Event, asyncio.Event],
    ) -> None:
        self._session = session
        self._lookup = lookup
        self._commit = commit

    def __getattr__(self, name: str) -> Any:
        """Delegate every method the test does not gate."""
        return getattr(self._session, name)

    async def get(self, entity: Any, ident: Any, **kwargs: Any) -> Any:
        """Stand at the target lookup, then return the real session's row or ``None``."""
        if entity is models.DeploymentTarget:
            await self._pause(self._lookup)
        return await self._session.get(entity, ident, **kwargs)

    async def commit(self) -> None:
        """Stand at the commit, then commit the real session."""
        await self._pause(self._commit)
        await self._session.commit()

    @staticmethod
    async def _pause(gate: tuple[asyncio.Event, asyncio.Event]) -> None:
        """Signal that the handler reached ``gate``, then wait for the test to release it."""
        entered, release = gate
        entered.set()
        await asyncio.wait_for(release.wait(), timeout=_LOCK_PROOF_TIMEOUT_SECONDS)


async def test_creating_a_deployment_claims_the_host_row_before_it_writes(
    client: httpx.AsyncClient,
    app_instance: FastAPI,
    db_session: AsyncSession,
    db_engine: AsyncEngine,
    operator_headers: dict[str, str],
    make_host: Any,
    make_deployment_target: Any,
    fake_registry: FakeAgentRegistry,
) -> None:
    """A deploy holds the host row lock from its read until its commit.

    The request session pauses the handler twice: at the target lookup, after the host read
    and before any row is written, and at the commit ``app.services.deployments.start_deploy``
    makes, with the deployment row and its audit row flushed but nothing committed yet. At
    both points an independent connection asking for the same host row ``FOR UPDATE NOWAIT``
    is refused SQLSTATE ``55P03``, the lock a concurrent delete must wait on. The pause before
    the write is the one that proves the handler's own claim: the flushed rows take a
    key-share lock on their host row through their foreign keys, whereas a handler that read
    the host without the claim would hold nothing there — the probe would take the row, a
    concurrent delete would commit, and the inserts would meet a host row the cascade had
    removed (plan 0.7.3, 0.14.1).
    """
    host, _token = await make_host()
    target = await make_deployment_target(host)
    fake_registry.register(host.id)
    fake_registry.script_stream(
        "deploy.run", [_result_payload("succeeded", from_sha=COMMIT_ONE, to_sha=COMMIT_TWO)]
    )
    lookup_entered, lookup_release = asyncio.Event(), asyncio.Event()
    commit_entered, commit_release = asyncio.Event(), asyncio.Event()
    gated = _GatedDeploySession(
        db_session,
        lookup=(lookup_entered, lookup_release),
        commit=(commit_entered, commit_release),
    )

    async def _gated_session() -> AsyncIterator[AsyncSession]:
        yield gated

    app_instance.dependency_overrides[get_session] = _gated_session
    task = asyncio.create_task(
        client.post(
            "/api/v1/deployments",
            json=_deploy_body(host.id, int(target.id)),
            headers=operator_headers,
        )
    )
    try:
        await asyncio.wait_for(lookup_entered.wait(), timeout=_LOCK_PROOF_TIMEOUT_SECONDS)
        await _assert_host_row_locked(db_engine, host.id)
        lookup_release.set()
        await asyncio.wait_for(commit_entered.wait(), timeout=_LOCK_PROOF_TIMEOUT_SECONDS)
        await _assert_host_row_locked(db_engine, host.id)
    finally:
        lookup_release.set()
        commit_release.set()
        response = await asyncio.wait_for(task, timeout=_LOCK_PROOF_TIMEOUT_SECONDS)

    assert response.status_code == 202, response.text
    accepted = response.json()
    assert accepted == {"deployment_id": accepted["deployment_id"], "status": "running"}
    await _settle_runs()

    stored = await _stored_deployments(db_session)
    assert [(int(row.id), row.host_id, row.status) for row in stored] == [
        (int(accepted["deployment_id"]), host.id, "succeeded")
    ]
    actions = await _stored_host_actions(db_session, host.id)
    assert [(row.action, row.result) for row in actions] == [("deploy.run", "ok")]


async def test_a_deploy_write_overlapping_a_host_delete_answers_202_or_404_never_500(
    app_instance: FastAPI,
    db_session: AsyncSession,
    db_engine: AsyncEngine,
    operator_headers: dict[str, str],
    admin_headers: dict[str, str],
    make_host: Any,
    make_deployment_target: Any,
    fake_registry: FakeAgentRegistry,
) -> None:
    """A deploy whose host is deleted underneath it answers 202 or 404, never a 500.

    The deploy and the host delete run on sessions of their own so the two really overlap.
    Claiming the host row ``FOR UPDATE`` orders them: the delete either commits first, which
    leaves the deploy's locked read with no row to answer ``404 not_found``, or the deploy
    commits first and the delete then removes the host and its cascade. Either way the delete
    answers ``204``, the deploy answers its ``202`` or the uniform ``not_found`` envelope,
    and no host, deployment, target or audit row survives the cascade (plan 0.7.3, 0.14.1).
    """
    host, _token = await make_host()
    target = await make_deployment_target(host)
    fake_registry.register(host.id)
    fake_registry.script_stream(
        "deploy.run", [_result_payload("succeeded", from_sha=COMMIT_ONE, to_sha=COMMIT_TWO)]
    )
    _pin_one_session_per_request(app_instance, db_engine)

    transport = httpx.ASGITransport(app=app_instance)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as http_client:
        created, deleted = await asyncio.gather(
            http_client.post(
                "/api/v1/deployments",
                json=_deploy_body(host.id, int(target.id)),
                headers=operator_headers,
            ),
            http_client.delete(f"/api/v1/hosts/{host.id}", headers=admin_headers),
        )
    await _settle_runs()

    assert deleted.status_code == 204, deleted.text
    assert created.status_code in {202, 404}, (
        f"expected a started deploy or not_found, got {created.status_code}: {created.text}"
    )
    if created.status_code == 404:
        error = created.json()["error"]
        assert error["code"] == "not_found"
        assert error["message"] == "host not found"
        assert error["details"] == {"host_id": host.id}
    else:
        accepted = created.json()
        assert accepted == {"deployment_id": accepted["deployment_id"], "status": "running"}

    # The delete committed its cascade whichever request went first: no host row and none of
    # the host-scoped rows the deploy wrote remain.
    assert (
        await db_session.scalar(
            sa.select(sa.func.count()).select_from(models.Host).where(models.Host.id == host.id)
        )
        == 0
    )
    for model in (models.Deployment, models.DeploymentTarget, models.HostAction):
        assert (
            await db_session.scalar(
                sa.select(sa.func.count()).select_from(model).where(model.host_id == host.id)
            )
            == 0
        )


# ------------------------------------------------- rollback write: the host-row claim
#
# ``rollback_deployment`` reads the deployment row unlocked, only to find its host, and
# hands it to ``app.services.deployments.rollback``, which inserts a ``kind='rollback'``
# ``deployments`` row and a ``host_actions`` audit row — both ``hosts.id ON DELETE CASCADE``
# children — and commits; its ``agent_offline`` refusal path writes and commits a failed
# attempt and a denied audit row of its own. A host delete committing between the read of
# the deployment and that commit leaves the insert with no parent row: PostgreSQL refuses
# it with a foreign-key violation (SQLSTATE 23503), SQLAlchemy raises IntegrityError and the
# API answers ``500 internal_error`` instead of the ``404 not_found`` a host that is gone
# answers. The handler claims the host row ``FOR UPDATE`` before it calls the service, the
# claim ``delete_host`` makes, so a delete of a host and a rollback of one of its
# deployments run one after the other (plan 0.7.3, 0.14.1). The deployment row itself is not
# locked: the delete claims the host first and then deletes the host's deployments, so a
# lock taken on the deployment here would invert that order.


def _is_run_key_lookup(statement: Any) -> bool:
    """Return whether ``statement`` selects the ``job_runs`` idempotency row."""
    if not isinstance(statement, sa.Select):
        return False
    return [description["entity"] for description in statement.column_descriptions] == [
        models.JobRun
    ]


class _GatedRollbackSession:
    """A session double that pauses the rollback handler at two points the test names.

    ``lookup`` is the ``(entered, release)`` pair the handler stands at while
    ``app.services.deployments._deployment_for_request`` reads the ``job_runs`` idempotency
    row: ``rollback_deployment`` has claimed the host by then and nothing has been written
    yet. ``commit`` is the pair it stands at before committing the handler's transaction,
    with the rollback row and its audit row flushed but nothing committed yet. A released
    pair stays open, and every other attribute — ``get``, ``add``, ``flush``,
    ``begin_nested`` — is delegated to the real session untouched.
    """

    def __init__(
        self,
        session: AsyncSession,
        *,
        lookup: tuple[asyncio.Event, asyncio.Event],
        commit: tuple[asyncio.Event, asyncio.Event],
    ) -> None:
        self._session = session
        self._lookup = lookup
        self._commit = commit
        self._paused_at_lookup = False

    def __getattr__(self, name: str) -> Any:
        """Delegate every method the test does not gate."""
        return getattr(self._session, name)

    async def execute(self, statement: Any, *args: Any, **kwargs: Any) -> Any:
        """Stand at the idempotency lookup once, then run the real session's statement."""
        if not self._paused_at_lookup and _is_run_key_lookup(statement):
            self._paused_at_lookup = True
            await self._pause(self._lookup)
        return await self._session.execute(statement, *args, **kwargs)

    async def commit(self) -> None:
        """Stand at the commit, then commit the real session."""
        await self._pause(self._commit)
        await self._session.commit()

    @staticmethod
    async def _pause(gate: tuple[asyncio.Event, asyncio.Event]) -> None:
        """Signal that the handler reached ``gate``, then wait for the test to release it."""
        entered, release = gate
        entered.set()
        await asyncio.wait_for(release.wait(), timeout=_LOCK_PROOF_TIMEOUT_SECONDS)


async def test_rolling_back_a_deployment_claims_the_host_row_before_it_writes(
    client: httpx.AsyncClient,
    app_instance: FastAPI,
    db_session: AsyncSession,
    db_engine: AsyncEngine,
    operator_headers: dict[str, str],
    make_host: Any,
    make_deployment_target: Any,
    users: Any,
    fake_registry: FakeAgentRegistry,
) -> None:
    """A rollback holds the host row lock from its claim until its commit.

    The request session pauses the handler twice: at the ``job_runs`` idempotency lookup
    inside ``app.services.deployments._deployment_for_request``, after the handler's host
    claim and before any row is written, and at the commit
    ``app.services.deployments.rollback`` makes, with the rollback row and its audit row
    flushed but nothing committed yet. At both points an independent connection asking for
    the same host row ``FOR UPDATE NOWAIT`` is refused SQLSTATE ``55P03``, the lock a
    concurrent delete must wait on. The pause before the write is the one that proves the
    handler's own claim: the flushed rows take a key-share lock on their host row through
    their foreign keys, whereas a handler that read the deployment without claiming its host
    would hold nothing there — the probe would take the row, a concurrent delete would
    commit, and the inserts would meet a host row the cascade had removed (plan 0.7.3,
    0.14.1).
    """
    operator = await users.operator()
    host, _token = await make_host()
    target = await make_deployment_target(host)
    deployment = _deployment_row(host, target, requested_by=operator.id)
    db_session.add(deployment)
    await db_session.commit()
    reversed_id = int(deployment.id)
    fake_registry.register(host.id)
    fake_registry.script_stream(
        "deploy.rollback",
        [_result_payload("succeeded", from_sha=COMMIT_TWO, to_sha=COMMIT_ONE)],
    )
    lookup_entered, lookup_release = asyncio.Event(), asyncio.Event()
    commit_entered, commit_release = asyncio.Event(), asyncio.Event()
    gated = _GatedRollbackSession(
        db_session,
        lookup=(lookup_entered, lookup_release),
        commit=(commit_entered, commit_release),
    )

    async def _gated_session() -> AsyncIterator[AsyncSession]:
        yield gated

    app_instance.dependency_overrides[get_session] = _gated_session
    task = asyncio.create_task(
        client.post(f"/api/v1/deployments/{reversed_id}/rollback", headers=operator_headers)
    )
    try:
        await asyncio.wait_for(lookup_entered.wait(), timeout=_LOCK_PROOF_TIMEOUT_SECONDS)
        await _assert_host_row_locked(db_engine, host.id)
        lookup_release.set()
        await asyncio.wait_for(commit_entered.wait(), timeout=_LOCK_PROOF_TIMEOUT_SECONDS)
        await _assert_host_row_locked(db_engine, host.id)
    finally:
        lookup_release.set()
        commit_release.set()
        response = await asyncio.wait_for(task, timeout=_LOCK_PROOF_TIMEOUT_SECONDS)

    assert response.status_code == 202, response.text
    rollback_id = response.json()["deployment_id"]
    assert response.json() == {"deployment_id": rollback_id}
    assert rollback_id != reversed_id
    await _settle_runs()

    stored = {int(row.id): row for row in await _stored_deployments(db_session)}
    created = stored[rollback_id]
    assert (created.kind, created.status) == ("rollback", "succeeded")
    assert (created.from_sha, created.to_sha) == (COMMIT_TWO, COMMIT_ONE)
    reversed_row = stored[reversed_id]
    assert (reversed_row.kind, reversed_row.status) == ("deploy", "succeeded")
    actions = await _stored_host_actions(db_session, host.id)
    assert [(row.action, row.result) for row in actions] == [("deploy.rollback", "ok")]


class _PostReadGatedSession:
    """A session double that pauses the rollback handler just after its deployment read.

    The handler stands at the pause with the reversed deployment row loaded and no host
    claim taken yet — the window a concurrent delete of that host commits into, which is
    the interleaving the finding describes. Everything else is delegated to the real
    session untouched.
    """

    def __init__(self, session: AsyncSession, pause: tuple[asyncio.Event, asyncio.Event]) -> None:
        self._session = session
        self._pause = pause
        self._paused = False

    def __getattr__(self, name: str) -> Any:
        """Delegate every method the test does not gate."""
        return getattr(self._session, name)

    async def get(self, entity: Any, ident: Any, **kwargs: Any) -> Any:
        """Read the row, then stand at the pause once for the route's deployment read."""
        row = await self._session.get(entity, ident, **kwargs)
        if not self._paused and entity is models.Deployment:
            self._paused = True
            entered, release = self._pause
            entered.set()
            await asyncio.wait_for(release.wait(), timeout=_LOCK_PROOF_TIMEOUT_SECONDS)
        return row


async def test_a_rollback_whose_host_is_deleted_after_its_read_answers_404_not_500(
    client: httpx.AsyncClient,
    app_instance: FastAPI,
    db_session: AsyncSession,
    db_engine: AsyncEngine,
    operator_headers: dict[str, str],
    admin_headers: dict[str, str],
    make_host: Any,
    make_deployment_target: Any,
    users: Any,
    fake_registry: FakeAgentRegistry,
) -> None:
    """A delete committing between the rollback's read and its write answers 404, never 500.

    The rollback request is paused immediately after it has read the reversed deployment row,
    while the host is still there, and the host is then deleted to completion through the
    real route. This is the interleaving the finding reports: the handler already holds the
    deployment and writes the rollback row and its audit row afterwards. The host claim
    taken before the service is called finds the row gone and answers the uniform
    ``404 not_found`` envelope; without it the insert would meet a host row the cascade had
    removed and answer ``500 internal_error`` (plan 0.7.3, 0.14.1). The rollback and the
    delete run on sessions of their own — the first request gets the gated session, the
    delete a fresh one — so the two really overlap.
    """
    operator = await users.operator()
    host, _token = await make_host()
    target = await make_deployment_target(host)
    deployment = _deployment_row(host, target, requested_by=operator.id)
    db_session.add(deployment)
    await db_session.commit()
    reversed_id = int(deployment.id)
    fake_registry.register(host.id)
    fake_registry.script_stream(
        "deploy.rollback",
        [_result_payload("succeeded", from_sha=COMMIT_TWO, to_sha=COMMIT_ONE)],
    )
    read_entered, read_release = asyncio.Event(), asyncio.Event()
    gated = _PostReadGatedSession(db_session, (read_entered, read_release))
    factory = async_sessionmaker(bind=db_engine, expire_on_commit=False)
    handed_out = False

    async def _sessions() -> AsyncIterator[AsyncSession]:
        """Hand the rollback request the gated session and the delete one of its own."""
        nonlocal handed_out
        if not handed_out:
            handed_out = True
            yield gated
            return
        async with factory() as session:
            try:
                yield session
            except BaseException:
                await session.rollback()
                raise

    app_instance.dependency_overrides[get_session] = _sessions
    task = asyncio.create_task(
        client.post(f"/api/v1/deployments/{reversed_id}/rollback", headers=operator_headers)
    )
    try:
        await asyncio.wait_for(read_entered.wait(), timeout=_LOCK_PROOF_TIMEOUT_SECONDS)
        deleted = await client.delete(f"/api/v1/hosts/{host.id}", headers=admin_headers)
    finally:
        read_release.set()
        response = await asyncio.wait_for(task, timeout=_LOCK_PROOF_TIMEOUT_SECONDS)
    await _settle_runs()

    assert deleted.status_code == 204, deleted.text
    assert response.status_code == 404, response.text
    error = response.json()["error"]
    assert error["code"] == "not_found"
    assert error["message"] == "host not found"
    assert error["details"] == {"host_id": host.id}
    # Neither the rollback row, its idempotency key nor its audit row outlived the delete.
    assert await _stored_deployments(db_session) == []
    assert await _stored_host_actions(db_session, host.id) == []
    assert await _stored_run_keys(db_session) == []


async def test_a_rollback_write_overlapping_a_host_delete_answers_202_or_404_never_500(
    app_instance: FastAPI,
    db_session: AsyncSession,
    db_engine: AsyncEngine,
    operator_headers: dict[str, str],
    admin_headers: dict[str, str],
    make_host: Any,
    make_deployment_target: Any,
    users: Any,
    fake_registry: FakeAgentRegistry,
) -> None:
    """A rollback whose host is deleted underneath it answers 202 or 404, never a 500.

    The rollback and the host delete run on sessions of their own so the two really
    overlap. Claiming the host row ``FOR UPDATE`` orders them: the delete either commits
    first, which leaves the rollback's locked host read with no row to answer ``404
    not_found``, or the rollback commits first and the delete then removes the host and its
    cascade. Either way the delete answers ``204``, the rollback answers its ``202`` or the
    uniform ``not_found`` envelope, and no host, deployment, target or audit row survives
    the cascade (plan 0.7.3, 0.14.1).
    """
    operator = await users.operator()
    host, _token = await make_host()
    target = await make_deployment_target(host)
    deployment = _deployment_row(host, target, requested_by=operator.id)
    db_session.add(deployment)
    await db_session.commit()
    reversed_id = int(deployment.id)
    fake_registry.register(host.id)
    fake_registry.script_stream(
        "deploy.rollback",
        [_result_payload("succeeded", from_sha=COMMIT_TWO, to_sha=COMMIT_ONE)],
    )
    _pin_one_session_per_request(app_instance, db_engine)

    transport = httpx.ASGITransport(app=app_instance)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as http_client:
        accepted, deleted = await asyncio.gather(
            http_client.post(
                f"/api/v1/deployments/{reversed_id}/rollback", headers=operator_headers
            ),
            http_client.delete(f"/api/v1/hosts/{host.id}", headers=admin_headers),
        )
    await _settle_runs()

    assert deleted.status_code == 204, deleted.text
    assert accepted.status_code in {202, 404}, (
        f"expected a started rollback or not_found, got {accepted.status_code}: {accepted.text}"
    )
    if accepted.status_code == 404:
        error = accepted.json()["error"]
        assert error["code"] == "not_found"
        assert error["message"] == "host not found"
        assert error["details"] == {"host_id": host.id}
    else:
        body = accepted.json()
        assert body == {"deployment_id": body["deployment_id"]}

    # The delete committed its cascade whichever request went first: no host row and none of
    # the host-scoped rows the rollback wrote remain.
    assert (
        await db_session.scalar(
            sa.select(sa.func.count()).select_from(models.Host).where(models.Host.id == host.id)
        )
        == 0
    )
    for model in (models.Deployment, models.DeploymentTarget, models.HostAction):
        assert (
            await db_session.scalar(
                sa.select(sa.func.count()).select_from(model).where(model.host_id == host.id)
            )
            == 0
        )
