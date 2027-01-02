"""Integration tests for the audit trail: one ``host_actions`` row per privileged action.

Plan 0.4.3 requires every privileged action — a container lifecycle change, an image pull,
a terminal session, a deploy, a rollback — to be recorded with the acting user, the host,
the verb, a digest of the arguments, the outcome and the duration, and forbids storing or
returning the request payload, the command line or any keystroke content. Plan 0.7.3 makes
the trail readable by an administrator alone: ``GET /api/v1/host-actions`` with the five
published filters. This module proves that contract over HTTP and PostgreSQL.

Two layers, one contract
------------------------
The rows a privileged action produces are written by the real action paths, never inserted
by hand where an action can produce them. ``produce_container_action``, ``produce_pull``,
``produce_terminal``, ``produce_deploy`` and ``produce_rollback`` drive the real routes —
``POST /hosts/{id}/containers/{cid}/actions``, ``POST /hosts/{id}/images/pull``,
``POST /hosts/{id}/terminal/sessions``, ``POST /deployments`` and
``POST /deployments/{id}/rollback`` — against the scripted fake agent that
``tests/conftest.py`` installs at the control-channel boundary, and close the terminal row
with ``app.services.actions.close_terminal``, the function the terminal socket calls in
its ``finally``. Only the agent is faked: the routes, ``app.services.actions``,
``app.services.deployments``, ``app.services.audit`` and ``app.api.routes_audit`` are
production code, and the table is the one the shipped migrations build.

The second layer exercises ``app.services.audit`` against the same PostgreSQL instance: the
digest and the summary it stores, the redaction of an error text, the duration floor, the
fact that ``record`` flushes without committing, the join for display names, the ordering,
the half-open window, the opaque cursor paging, the page-size refusal and the refusal of a
naive bound. Those are the properties the HTTP contract rests on, and a fake session could
not show that a row is gone after ``session.rollback()`` when the caller did not commit.

Determinism (plan 0.14.2)
-------------------------
Every seeded row carries an explicit ``started_at`` derived from the fixed ``now``/``clock``
fixtures, no assertion reads the wall clock, and nothing sleeps on a timer: the deployment
execution task is awaited through ``asyncio.gather``, exactly as
``tests/integration/test_deployments.py`` awaits it.

The DSN and the schema come from ``tests/conftest.py`` and the real migrations. Nothing here
needs Docker, InfluxDB, SMTP or the Slack receiver: InfluxDB and the agent channel are the
conftest doubles, and no other external peer is reached.

No user rules govern this folder (plan 0.12 records that none were provided).
"""

from __future__ import annotations

import asyncio
import base64
import logging
import re
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest
import sqlalchemy as sa
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import HostAction
from app.schemas.common import AppError, ErrorCode, new_ulid
from app.security.allowlist import validate_cursor
from app.services import actions, audit, deployments
from tests.conftest import FakeAgentRegistry

pytestmark = pytest.mark.integration

# --------------------------------------------------------------------------- constants

#: A fixed aware UTC instant every seeded timestamp is derived from: no assertion in this
#: module reads the wall clock.
NOW = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)

#: A container the scripted agent lists. Docker's own alphabet: 12-64 lower-case hex.
CONTAINER_ID = "a3f0" * 16

#: A well-formed id no listing contains: the off-inventory refusal.
MISSING_CONTAINER_ID = "b4e1" * 16

#: The two commits the deploy and its rollback move between (40 lower-case hex).
COMMIT_ONE = "1" * 40
COMMIT_TWO = "2" * 40

#: The digest the scripted daemon resolves an image to.
IMAGE_DIGEST = "sha256:" + "b" * 64

#: What the daemon streams while pulling: the stream itself, recorded nowhere.
PULL_PROGRESS = "[====>     ] 4.2MB/9.1MB"

#: What an operator types into a shell: it reaches the PTY and is stored nowhere.
TYPED_TEXT = "typed-text-not-a-command-xyzzy"

#: One line of the deployment's own output: it belongs to the stream and to the
#: deployment's excerpt, never to the audit trail.
DEPLOY_LINE = "fetch origin main-not-a-real-line"

#: The status text the container listing reported: a frame body, not an argument.
CONTAINER_STATUS = "Up 2 minutes"

#: The geometry a shell session is opened with: the row records the size it was given.
TERMINAL_COLS = 120
TERMINAL_ROWS = 40

#: Assembled at run time so no credential-shaped literal sits in this file. Neither is a
#: real secret: the webhook URL carries the ``.test`` TLD and the markers the suite uses.
WEBHOOK_URL = "https://hooks.slack.test/services/" + "TESTTEAM/B0/test-hook-not-a-real"
TOKEN_LIKE = "test-token-" + "not-a-real-0000000000000000"

#: An image reference outside the grammar plan 0.4.3 fixes: ``;`` and the space are both
#: refused, so the reference never becomes a frame on the host's channel.
BAD_REFERENCE = "nginx:1.27;id"

#: A host id in the canonical 26-character ULID shape that names no row.
UNKNOWN_HOST_ID = "01BX5ZZKBKACTAV9WEVGEMMVRZ"

#: The twelve members of the read contract (plan 0.7.3). A thirteenth field would be a
#: place for a payload to come back out of the control plane.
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

#: The shape of ``args_digest``: SHA-256 rendered as 64 lower-case hex characters.
HEX_DIGEST = re.compile(r"[0-9a-f]{64}")

# ------------------------------------------------------------------------------ helpers


@pytest.fixture
def now() -> datetime:
    """The fixed aware UTC instant every seeded row in this module is stamped at."""
    return NOW


@pytest.fixture(autouse=True)
def _reset_process_state() -> Iterator[None]:
    """Put back the process-global state that a test running the app changes.

    Two process-wide pieces of state a test here changes. The actions and deployments
    services keep module dictionaries — cached container listings, open terminal sessions
    and per-deployment broadcasts — while the fixture layer's truncation resets the
    identity sequences, so without a clear a later test would meet the same deployment ids
    with a previous test's broadcast still attached; the conftest singleton reset clears
    them too, and this module clears its own so its cases do not depend on that fixture.
    And the application lifespan installs ``install_log_redaction``'s log-record factory
    process-wide and never uninstalls it or the delegate beside it: the chain is acyclic —
    each install builds its own closure over the delegate it found — so a later test that
    wraps the installed factory does not recurse, but without the restore a later test
    would start from a redacting factory instead of the interpreter's own. The conftest
    ``reset_singletons`` fixture puts the interpreter's factory back around every test as
    well, and this module restores it around each of its own so its cases do not depend
    on that fixture — the same restore ``tests/unit/test_main_app.py`` makes around its
    lifespan tests.

    Clearing and restoring on both sides of a test is what keeps the suite
    order-independent, so this module can run before or after any other.
    """
    actions.reset_actions_state()
    deployments.reset_deployments_state()
    factory = logging.getLogRecordFactory()
    try:
        yield
    finally:
        logging.setLogRecordFactory(factory)
        actions.reset_actions_state()
        deployments.reset_deployments_state()


def _iso(moment: datetime) -> str:
    """Render an aware instant as the ISO-8601 UTC text a client sends in ``from``/``to``."""
    return moment.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _parse(text: str) -> datetime:
    """Parse the ISO-8601 UTC text the API answers ``started_at`` in."""
    return datetime.fromisoformat(text).astimezone(UTC)


def _crafted(text: str) -> str:
    """Base64url-encode ``text`` the way ``encode_cursor`` spells a cursor, for bad ones."""
    return base64.urlsafe_b64encode(text.encode("ascii")).decode("ascii").rstrip("=")


async def _count(session: AsyncSession) -> int:
    """Return how many ``host_actions`` rows the test's transaction can see."""
    result = await session.execute(select(sa.func.count()).select_from(HostAction))
    return int(result.scalar_one())


async def row_in_db(session: AsyncSession, audit_id: int) -> HostAction | None:
    """Return the ``host_actions`` row ``audit_id`` names, read fresh from PostgreSQL.

    ``populate_existing`` re-reads the row even when the session's identity map already
    holds it: the action services complete a row with a Core ``UPDATE``, which leaves an
    already-loaded instance untouched, so the columns have to come from the database to be
    the values the table really holds. The fixture layer points the application's own
    ``get_session`` and ``app.db.session.session_scope`` at this same session, so the read
    sees exactly the transaction the routes and services committed.
    """
    statement = (
        select(HostAction)
        .where(HostAction.id == audit_id)
        .execution_options(populate_existing=True)
    )
    return (await session.execute(statement)).scalar_one_or_none()


def _query_value(value: object) -> str:
    """Render one filter value as the query-string text the route parses."""
    if isinstance(value, datetime):
        return _iso(value)
    return str(value)


async def rows(
    client: httpx.AsyncClient,
    headers: Mapping[str, str],
    **filters: Any,
) -> list[dict[str, Any]]:
    """Call ``GET /api/v1/host-actions`` with ``filters`` and return its rows.

    Every row is asserted to carry exactly the twelve members of the read contract, so no
    assertion in this module can pass because an extra field was ignored.
    """
    params = {key: _query_value(value) for key, value in filters.items()}
    response = await client.get("/api/v1/host-actions", headers=headers, params=params)
    assert response.status_code == 200, response.text
    body = response.json()
    assert isinstance(body, list), body
    for row in body:
        assert set(row) == CONTRACT_FIELDS, row
    return list(body)


async def _page_text(client: httpx.AsyncClient, headers: Mapping[str, str]) -> str:
    """Return the raw JSON text of the whole audit page, for absence assertions."""
    response = await client.get("/api/v1/host-actions", headers=headers)
    assert response.status_code == 200, response.text
    return response.text


# ------------------------------------------------------------------- action producers


def container_listing(container_id: str = CONTAINER_ID) -> list[dict[str, Any]]:
    """Return the ``docker.list`` answer the scripted agent gives for one container."""
    return [
        {
            "id": container_id,
            "name": "web-1",
            "image": "nginx:1.27",
            "state": "running",
            "status": CONTAINER_STATUS,
            "ports": [],
            "labels": {},
        }
    ]


async def produce_container_action(
    client: httpx.AsyncClient,
    registry: FakeAgentRegistry,
    host: Any,
    *,
    headers: Mapping[str, str],
    verb: str = "stop",
    container_id: str = CONTAINER_ID,
    failure: str | None = None,
) -> httpx.Response:
    """Drive ``POST /hosts/{id}/containers/{cid}/actions`` against the scripted agent.

    The real route, the real service and the real audit writer run; only the agent's
    answers are scripted: a ``docker.list`` listing :func:`container_listing` and a
    ``docker.<verb>`` answer reporting the container's new state. ``failure`` scripts an
    agent refusal instead, which is the failed-action case.
    """
    entries = container_listing()
    registry.expect("docker.list", {"containers": entries})
    if failure is not None:
        registry.expect_error(f"docker.{verb}", failure)
    else:
        answer = dict(entries[0])
        stopped = verb == "stop"
        answer["state"] = "exited" if stopped else "running"
        answer["status"] = "Exited (0)" if stopped else CONTAINER_STATUS
        registry.expect(f"docker.{verb}", {"container": answer})
    return await client.post(
        f"/api/v1/hosts/{host.id}/containers/{container_id}/actions",
        json={"action": verb},
        headers=headers,
    )


async def produce_pull(
    client: httpx.AsyncClient,
    registry: FakeAgentRegistry,
    host: Any,
    *,
    headers: Mapping[str, str],
    reference: str = "nginx:1.27",
) -> httpx.Response:
    """Drive ``POST /hosts/{id}/images/pull`` against a scripted ``docker.pull`` stream.

    The script is one progress frame followed by the digest the daemon resolved the
    reference to, which is the stream's terminal ``done`` frame.
    """
    registry.script_stream(
        "docker.pull",
        [
            {"id": "layer-1", "status": "Downloading", "progress": PULL_PROGRESS},
            {"digest": IMAGE_DIGEST},
        ],
    )
    return await client.post(
        f"/api/v1/hosts/{host.id}/images/pull",
        json={"reference": reference},
        headers=headers,
    )


async def produce_terminal(
    client: httpx.AsyncClient,
    registry: FakeAgentRegistry,
    host: Any,
    *,
    headers: Mapping[str, str],
    open_session: Callable[..., Any],
    typed: str | None = None,
) -> dict[str, Any]:
    """Open a shell through the real route, type into it and close it, and return its body.

    ``open_session`` is the conftest's ``open_terminal_session`` fixture, which posts to
    ``POST /hosts/{id}/terminal/sessions``. ``actions.terminal_input`` and
    ``actions.close_terminal`` are the two calls the terminal socket makes for a browser
    frame and for the session's end, so the row is opened by the route and completed by
    production code with its duration and its reason.
    """
    registry.connected.add(host.id)
    body: dict[str, Any] = await open_session(
        host.id, headers=headers, cols=TERMINAL_COLS, rows=TERMINAL_ROWS
    )
    if typed is not None:
        await actions.terminal_input(body["session_id"], typed)
    await actions.close_terminal(body["session_id"], "closed_by_operator")
    return body


async def drain_deployments() -> None:
    """Await every in-flight deployment task so its outcome has landed.

    The run is an ``asyncio`` task the service owns; awaiting it is the only way a test
    observes its completion without a timer. Reading the module's task table is what
    ``tests/integration/test_deployments.py`` does for the same reason.
    """
    for _ in range(100):
        pending = [task for task in deployments._tasks.values() if not task.done()]
        if not pending:
            return
        await asyncio.gather(*pending, return_exceptions=True)
    raise AssertionError("a deployment task never finished")


async def produce_deploy(
    client: httpx.AsyncClient,
    registry: FakeAgentRegistry,
    host: Any,
    target: Any,
    *,
    headers: Mapping[str, str],
) -> httpx.Response:
    """Drive ``POST /deployments`` against a scripted ``deploy.run`` stream and drain it."""
    registry.connected.add(host.id)
    registry.script_stream(
        "deploy.run",
        [
            {"line": DEPLOY_LINE},
            {"status": "succeeded", "from_sha": COMMIT_ONE, "to_sha": COMMIT_TWO},
        ],
    )
    response = await client.post(
        "/api/v1/deployments",
        json={
            "host_id": host.id,
            "target_id": target.id,
            "ref": COMMIT_TWO,
            "request_id": new_ulid(),
        },
        headers=headers,
    )
    await drain_deployments()
    return response


async def produce_rollback(
    client: httpx.AsyncClient,
    registry: FakeAgentRegistry,
    *,
    deployment_id: int,
    headers: Mapping[str, str],
) -> httpx.Response:
    """Drive ``POST /deployments/{id}/rollback`` against a scripted ``deploy.rollback``."""
    registry.script_stream(
        "deploy.rollback",
        [
            {"line": DEPLOY_LINE},
            {"status": "succeeded", "from_sha": COMMIT_TWO, "to_sha": COMMIT_ONE},
        ],
    )
    response = await client.post(
        f"/api/v1/deployments/{deployment_id}/rollback",
        headers=headers,
    )
    await drain_deployments()
    return response


# -------------------------------------------------------------------- seed helpers


@dataclass(frozen=True, slots=True)
class Trail:
    """Four audit rows across two hosts, two actors and three verbs, oldest first."""

    host_a: str
    host_b: str
    actor_a: int
    actor_b: int
    stop_a: int
    pull_a: int
    stop_b: int
    deploy_b: int
    t1: datetime
    t2: datetime
    t3: datetime
    t4: datetime


async def _seed_trail(
    session: AsyncSession,
    make_host: Callable[..., Any],
    make_user: Callable[..., Any],
    base: datetime,
) -> Trail:
    """Write four audit rows through the service: newest is ``deploy_b`` at ``t4``."""
    host_a, _token_a = await make_host(name="audit-trail-a")
    host_b, _token_b = await make_host(name="audit-trail-b")
    actor_a = await make_user("operator")
    actor_b = await make_user("viewer")
    t1, t2, t3, t4 = (base + timedelta(minutes=index) for index in range(4))
    stop_a = await audit.record(
        session,
        actor=actor_a,
        host=host_a,
        action="container.stop",
        args={"container_id": CONTAINER_ID},
        result="ok",
        started_at=t1,
        duration_ms=10,
        now=t1,
    )
    pull_a = await audit.record(
        session,
        actor=actor_b,
        host=host_a,
        action="image.pull",
        args={"reference": "nginx:1.27"},
        result="ok",
        started_at=t2,
        duration_ms=20,
        now=t2,
    )
    stop_b = await audit.record(
        session,
        actor=actor_a,
        host=host_b,
        action="container.stop",
        args={"container_id": CONTAINER_ID},
        result="ok",
        started_at=t3,
        duration_ms=30,
        now=t3,
    )
    deploy_b = await audit.record(
        session,
        actor=actor_b,
        host=host_b,
        action="deploy.run",
        args={"target_id": 7, "revision": COMMIT_ONE},
        result="ok",
        started_at=t4,
        duration_ms=40,
        now=t4,
    )
    await session.commit()
    return Trail(
        host_a=host_a.id,
        host_b=host_b.id,
        actor_a=actor_a.id,
        actor_b=actor_b.id,
        stop_a=stop_a,
        pull_a=pull_a,
        stop_b=stop_b,
        deploy_b=deploy_b,
        t1=t1,
        t2=t2,
        t3=t3,
        t4=t4,
    )


async def _seed_rows(
    session: AsyncSession,
    host: Any,
    actor: Any,
    count: int,
    *,
    base: datetime,
    action: str = "container.stop",
) -> list[int]:
    """Bulk-insert ``count`` audit rows one second apart and return their ids, oldest first.

    The page-bound cases need hundreds of rows; they are the fixture of those cases rather
    than their subject, which is ``audit.list_actions``.
    """
    payload = [
        {
            "host_id": host.id,
            "user_id": actor.id,
            "action": action,
            "args_digest": audit.args_digest({"n": index}),
            "args_summary": f"n={index}",
            "result": "ok",
            "started_at": base + timedelta(seconds=index),
            "duration_ms": index,
        }
        for index in range(count)
    ]
    result = await session.execute(sa.insert(HostAction).returning(HostAction.id), payload)
    ids = [int(value) for value in result.scalars().all()]
    await session.commit()
    return ids


# --------------------------------------------------- the service against PostgreSQL


@pytest.mark.parametrize("result", ["ok", "error", "denied"])
async def test_record_writes_one_row_carrying_the_digest_of_its_arguments(
    db_session: AsyncSession,
    make_host: Callable[..., Any],
    make_user: Callable[..., Any],
    now: datetime,
    result: str,
) -> None:
    """Plan 0.7.2: the row holds the digest and the bound summary, never the arguments."""
    host, _token = await make_host(name="audit-record")
    actor = await make_user("operator")
    args = {"container_id": CONTAINER_ID, "action": "stop"}
    error = None if result == "ok" else "agent refused the request"

    assert await _count(db_session) == 0
    audit_id = await audit.record(
        db_session,
        actor=actor,
        host=host,
        action="container.stop",
        args=args,
        result=result,
        error=error,
        started_at=now,
        duration_ms=17,
        now=now,
    )
    await db_session.commit()

    assert await _count(db_session) == 1
    row = await row_in_db(db_session, audit_id)
    assert row is not None
    assert row.action == "container.stop"
    assert (row.host_id, row.user_id) == (host.id, actor.id)
    assert row.result == result
    assert row.error == error
    assert row.started_at == now
    assert row.duration_ms == 17
    assert HEX_DIGEST.fullmatch(row.args_digest)
    assert row.args_digest == audit.args_digest(args)
    assert row.args_summary == audit.args_summary(args)
    assert CONTAINER_ID in row.args_summary
    # A key=value rendering, not the JSON payload it was built from.
    assert "{" not in row.args_summary
    assert '"container_id"' not in row.args_summary


async def test_record_redacts_a_webhook_url_in_the_error_it_stores(
    db_session: AsyncSession,
    make_host: Callable[..., Any],
    make_user: Callable[..., Any],
    now: datetime,
) -> None:
    """Plan 0.4.7: an exception text is filtered before it can become a secret store."""
    host, _token = await make_host(name="audit-redact")
    actor = await make_user("operator")

    audit_id = await audit.record(
        db_session,
        actor=actor,
        host=host,
        action="image.pull",
        args={"reference": "nginx:1.27"},
        result="error",
        error=f"notification delivery to {WEBHOOK_URL} failed",
        started_at=now,
        duration_ms=4,
        now=now,
    )
    await db_session.commit()

    row = await row_in_db(db_session, audit_id)
    assert row is not None
    assert row.error is not None
    assert WEBHOOK_URL not in row.error
    assert "hooks.slack.test" not in row.error
    assert "test-hook-not-a-real" not in row.error
    assert "***" in row.error


@pytest.mark.parametrize(
    ("duration_ms", "stored"),
    [(-1, 0), (-90_000, 0), (0, 0), (250, 250), (None, None)],
)
async def test_record_floors_a_negative_duration_and_keeps_an_unfinished_action_null(
    db_session: AsyncSession,
    make_host: Callable[..., Any],
    make_user: Callable[..., Any],
    now: datetime,
    duration_ms: int | None,
    stored: int | None,
) -> None:
    """``host_actions.duration_ms``: whole milliseconds, floored at zero, NULL while open."""
    host, _token = await make_host(name="audit-duration")
    actor = await make_user("operator")

    audit_id = await audit.record(
        db_session,
        actor=actor,
        host=host,
        action="terminal.session",
        args={"cols": 120, "rows": 40},
        result="ok",
        started_at=now,
        duration_ms=duration_ms,
        now=now,
    )
    await db_session.commit()

    row = await row_in_db(db_session, audit_id)
    assert row is not None
    assert row.duration_ms == stored


async def test_record_flushes_without_committing_so_a_rollback_discards_the_row(
    db_session: AsyncSession,
    make_host: Callable[..., Any],
    make_user: Callable[..., Any],
    now: datetime,
) -> None:
    """The caller owns the transaction: the row exists only if the caller commits."""
    host, _token = await make_host(name="audit-transaction")
    actor = await make_user("operator")

    audit_id = await audit.record(
        db_session,
        actor=actor,
        host=host,
        action="logs.read",
        args={"path": "/var/log/fleetview/app.log"},
        result="ok",
        started_at=now,
        duration_ms=1,
        now=now,
    )
    assert audit_id > 0
    assert await row_in_db(db_session, audit_id) is not None

    await db_session.rollback()

    assert await row_in_db(db_session, audit_id) is None
    assert await _count(db_session) == 0


async def test_record_denied_writes_a_zero_duration_refusal_with_the_redacted_reason(
    db_session: AsyncSession,
    make_host: Callable[..., Any],
    make_user: Callable[..., Any],
    now: datetime,
) -> None:
    """A refusal is proof the gate held: ``denied``, no duration, a redacted reason."""
    host, _token = await make_host(name="audit-denied-row")
    actor = await make_user("operator")
    args = {"reference": BAD_REFERENCE}

    audit_id = await audit.record_denied(
        db_session,
        actor=actor,
        host=host,
        action="image.pull",
        args=args,
        reason=f"refused: {WEBHOOK_URL}",
        now=now,
    )
    await db_session.commit()

    row = await row_in_db(db_session, audit_id)
    assert row is not None
    assert row.result == "denied"
    assert row.action == "image.pull"
    assert row.duration_ms == 0
    assert row.started_at == now
    assert row.error is not None and "***" in row.error
    assert WEBHOOK_URL not in row.error
    assert row.args_digest == audit.args_digest(args)


async def test_list_actions_joins_the_host_name_and_the_actor_email(
    db_session: AsyncSession,
    make_host: Callable[..., Any],
    make_user: Callable[..., Any],
    now: datetime,
) -> None:
    """The display names are joined; a platform-originated row keeps its NULL actor."""
    host, _token = await make_host(name="audit-join")
    actor = await make_user("admin")

    await audit.record(
        db_session,
        actor=actor,
        host=host,
        action="container.start",
        args={"container_id": CONTAINER_ID},
        result="ok",
        started_at=now,
        duration_ms=3,
        now=now,
    )
    await audit.record(
        db_session,
        actor=None,
        host=host,
        action="logs.read",
        args={"path": "/var/log/fleetview/app.log"},
        result="ok",
        started_at=now + timedelta(seconds=1),
        duration_ms=2,
        now=now,
    )
    await db_session.commit()

    items, next_cursor = await audit.list_actions(db_session)

    assert next_cursor is None
    assert len(items) == 2
    platform_origin, human = items
    assert platform_origin.user_id is None
    assert platform_origin.user_email is None
    assert platform_origin.host_name == host.name
    assert human.user_id == actor.id
    assert human.user_email == actor.email
    assert human.host_name == host.name


async def test_list_actions_orders_newest_first_and_breaks_a_tie_by_id(
    db_session: AsyncSession,
    make_host: Callable[..., Any],
    make_user: Callable[..., Any],
    now: datetime,
) -> None:
    """One total order: ``started_at DESC`` with ``id DESC`` inside the same millisecond."""
    host, _token = await make_host(name="audit-order")
    actor = await make_user("operator")

    tied = [
        await audit.record(
            db_session,
            actor=actor,
            host=host,
            action="container.stop",
            args={"container_id": CONTAINER_ID, "n": index},
            result="ok",
            started_at=now,
            duration_ms=index,
            now=now,
        )
        for index in range(3)
    ]
    newest = await audit.record(
        db_session,
        actor=actor,
        host=host,
        action="container.restart",
        args={"container_id": CONTAINER_ID},
        result="ok",
        started_at=now + timedelta(minutes=1),
        duration_ms=9,
        now=now,
    )
    await db_session.commit()

    items, next_cursor = await audit.list_actions(db_session)

    assert next_cursor is None
    assert [item.id for item in items] == [newest, *sorted(tied, reverse=True)]
    assert [item.started_at for item in items[1:]] == [now, now, now]


async def test_list_actions_filters_by_host_user_action_and_the_half_open_window(
    db_session: AsyncSession,
    make_host: Callable[..., Any],
    make_user: Callable[..., Any],
    clock: Any,
) -> None:
    """Each filter narrows the page, and two of them intersect rather than union."""
    trail = await _seed_trail(db_session, make_host, make_user, clock.now)

    by_host, _ = await audit.list_actions(db_session, host_id=trail.host_a)
    assert [item.id for item in by_host] == [trail.pull_a, trail.stop_a]

    by_user, _ = await audit.list_actions(db_session, user_id=trail.actor_a)
    assert [item.id for item in by_user] == [trail.stop_b, trail.stop_a]

    by_action, _ = await audit.list_actions(db_session, action="container.stop")
    assert [item.id for item in by_action] == [trail.stop_b, trail.stop_a]

    from_t2, _ = await audit.list_actions(db_session, start=trail.t2)
    assert [item.id for item in from_t2] == [trail.deploy_b, trail.stop_b, trail.pull_a]

    until_t3, _ = await audit.list_actions(db_session, stop=trail.t3)
    assert [item.id for item in until_t3] == [trail.pull_a, trail.stop_a]

    # Half-open: the start instant is inside the window, the stop instant is outside it.
    windowed, _ = await audit.list_actions(db_session, start=trail.t2, stop=trail.t3)
    assert [item.id for item in windowed] == [trail.pull_a]

    intersected, _ = await audit.list_actions(
        db_session, host_id=trail.host_a, user_id=trail.actor_a
    )
    assert [item.id for item in intersected] == [trail.stop_a]


async def test_list_actions_answers_an_empty_page_when_nothing_matches(
    db_session: AsyncSession,
    make_host: Callable[..., Any],
    make_user: Callable[..., Any],
    clock: Any,
) -> None:
    """No match is a valid answer — an empty page and no cursor, never an error."""
    trail = await _seed_trail(db_session, make_host, make_user, clock.now)

    assert await audit.list_actions(db_session, host_id=UNKNOWN_HOST_ID) == ([], None)
    assert await audit.list_actions(db_session, action="container.logs") == ([], None)
    assert await audit.list_actions(db_session, start=trail.t4 + timedelta(days=1)) == ([], None)
    assert await audit.list_actions(db_session, start=trail.t2, stop=trail.t2) == ([], None)


async def test_list_actions_pages_with_the_opaque_cursor_of_a_full_page(
    db_session: AsyncSession,
    make_host: Callable[..., Any],
    make_user: Callable[..., Any],
    now: datetime,
) -> None:
    """The cursor names the last row of a full page; the last page carries none."""
    host, _token = await make_host(name="audit-cursor")
    actor = await make_user("operator")
    ids = [
        await audit.record(
            db_session,
            actor=actor,
            host=host,
            action="container.restart",
            args={"container_id": CONTAINER_ID, "n": index},
            result="ok",
            started_at=now + timedelta(seconds=index),
            duration_ms=index,
            now=now,
        )
        for index in range(5)
    ]
    await db_session.commit()
    expected = list(reversed(ids))

    first, cursor_one = await audit.list_actions(db_session, limit=2)
    assert [item.id for item in first] == expected[:2]
    assert cursor_one is not None
    assert _iso(now) not in cursor_one
    decoded_at, decoded_id = validate_cursor(cursor_one)
    assert decoded_id == first[-1].id
    assert decoded_at == first[-1].started_at

    second, cursor_two = await audit.list_actions(db_session, limit=2, cursor=cursor_one)
    assert [item.id for item in second] == expected[2:4]
    assert cursor_two is not None

    third, cursor_three = await audit.list_actions(db_session, limit=2, cursor=cursor_two)
    assert [item.id for item in third] == expected[4:]
    assert cursor_three is None

    seen = [item.id for item in (*first, *second, *third)]
    assert seen == expected
    assert len(set(seen)) == len(seen)


@pytest.mark.parametrize(
    "cursor",
    [
        "not-a-cursor",
        "!!!",
        _crafted("no-separator|here|twice"),
        _crafted("2026-05-04T10:15:30|7"),
        _crafted("2026-05-04T10:15:30+00:00|-1"),
    ],
)
async def test_list_actions_refuses_a_cursor_it_did_not_issue(
    db_session: AsyncSession, cursor: str
) -> None:
    """A tampered or truncated cursor is ``invalid_cursor``, not a 500."""
    with pytest.raises(AppError) as caught:
        await audit.list_actions(db_session, cursor=cursor)
    assert caught.value.code is ErrorCode.invalid_cursor


@pytest.mark.parametrize(("limit", "expected"), [(1, 1), (500, 500)])
async def test_list_actions_answers_a_page_size_inside_the_published_bound(
    db_session: AsyncSession,
    make_host: Callable[..., Any],
    make_user: Callable[..., Any],
    now: datetime,
    limit: int,
    expected: int,
) -> None:
    """A page size inside plan 0.7.2's bound is honoured: it is the number of rows answered."""
    host, _token = await make_host(name="audit-page")
    actor = await make_user("operator")
    await _seed_rows(db_session, host, actor, 502, base=now)

    items, next_cursor = await audit.list_actions(db_session, limit=limit)

    assert len(items) == expected
    assert next_cursor is not None


@pytest.mark.parametrize("limit", [0, -7, 501, 10_000])
async def test_list_actions_refuses_a_page_size_outside_the_published_bound(
    db_session: AsyncSession, limit: int
) -> None:
    """Plan 0.7.2's page bound is a refusal: an out-of-range limit is never resized."""
    with pytest.raises(AppError) as caught:
        await audit.list_actions(db_session, limit=limit)

    assert caught.value.code is ErrorCode.validation_error
    assert caught.value.message == "limit must be between 1 and 500"


@pytest.mark.parametrize("parameter", ["start", "stop"])
async def test_list_actions_refuses_a_naive_window_bound(
    db_session: AsyncSession, parameter: str, now: datetime
) -> None:
    """A naive bound would be read as the server's local time; the service refuses it."""
    naive = now.replace(tzinfo=None)
    with pytest.raises(AppError) as caught:
        await audit.list_actions(db_session, **{parameter: naive})
    assert caught.value.code is ErrorCode.validation_error
    assert "timezone-aware" in caught.value.message


# ------------------------------------------------------------ access to the trail


async def test_the_audit_trail_is_readable_by_an_administrator_only(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    operator_headers: dict[str, str],
    viewer_headers: dict[str, str],
) -> None:
    """Plan 0.7.3: ``GET /host-actions`` is an admin surface; nobody else reads it."""
    allowed = await client.get("/api/v1/host-actions", headers=admin_headers)
    assert allowed.status_code == 200, allowed.text
    assert allowed.json() == []

    for headers in (operator_headers, viewer_headers):
        refused = await client.get("/api/v1/host-actions", headers=headers)
        assert refused.status_code == 403, refused.text
        assert refused.json()["error"]["code"] == "forbidden"

    anonymous = await client.get("/api/v1/host-actions")
    assert anonymous.status_code == 401, anonymous.text
    assert anonymous.json()["error"]["code"] == "unauthorized"


@pytest.mark.parametrize("method", ["post", "put", "patch", "delete"])
async def test_the_audit_trail_exposes_no_mutation_route(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    db_session: AsyncSession,
    method: str,
) -> None:
    """An editable audit trail is not an audit trail: every write method is refused."""
    response = await client.request(
        method,
        "/api/v1/host-actions",
        headers=admin_headers,
        json={"action": "container.stop"},
    )
    assert response.status_code == 405, response.text
    assert await _count(db_session) == 0


# --------------------------------------- one row per privileged action, over HTTP


async def test_a_container_action_writes_exactly_one_completed_row(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    make_host: Callable[..., Any],
    users: Any,
    operator_headers: dict[str, str],
    admin_headers: dict[str, str],
    fake_registry: FakeAgentRegistry,
) -> None:
    """One container verb is one row: real ids, a digest, a bound summary and a duration."""
    host, _token = await make_host(name="audit-container")
    actor = await users.operator()
    assert await rows(client, admin_headers) == []

    response = await produce_container_action(
        client, fake_registry, host, headers=operator_headers, verb="stop"
    )
    assert response.status_code == 200, response.text
    audit_id = response.json()["audit_id"]

    page = await rows(client, admin_headers)
    assert len(page) == 1
    row = page[0]
    assert row["id"] == audit_id
    assert row["action"] == "container.stop"
    assert (row["host_id"], row["host_name"]) == (host.id, host.name)
    assert (row["user_id"], row["user_email"]) == (actor.id, actor.email)
    assert row["result"] == "ok"
    assert row["error"] is None
    assert HEX_DIGEST.fullmatch(row["args_digest"])
    assert 0 < len(row["args_summary"]) <= 200
    assert CONTAINER_ID in row["args_summary"]
    assert isinstance(row["duration_ms"], int)
    assert row["duration_ms"] >= 0
    assert _parse(row["started_at"]).tzinfo is not None

    stored = await row_in_db(db_session, audit_id)
    assert stored is not None
    assert stored.action == "container.stop"
    assert stored.result == "ok"
    assert stored.duration_ms is not None and stored.duration_ms >= 0


async def test_a_completed_actions_row_survives_the_end_of_the_request_transaction(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    make_host: Callable[..., Any],
    users: Any,
    operator_headers: dict[str, str],
    admin_headers: dict[str, str],
    fake_registry: FakeAgentRegistry,
) -> None:
    """The route commits its row: discarding the session's transaction cannot lose it."""
    host, _token = await make_host(name="audit-durable")
    actor = await users.operator()
    host_id, host_name = host.id, host.name
    actor_id, actor_email = actor.id, actor.email

    response = await produce_container_action(
        client, fake_registry, host, headers=operator_headers, verb="restart"
    )
    assert response.status_code == 200, response.text
    audit_id = response.json()["audit_id"]

    await db_session.rollback()

    stored = await row_in_db(db_session, audit_id)
    assert stored is not None
    assert (stored.host_id, stored.user_id, stored.action) == (
        host_id,
        actor_id,
        "container.restart",
    )
    page = await rows(client, admin_headers)
    assert [row["id"] for row in page] == [audit_id]
    assert (page[0]["host_name"], page[0]["user_email"]) == (host_name, actor_email)


async def test_an_image_pull_records_the_resolved_digest_and_not_the_stream(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    users: Any,
    operator_headers: dict[str, str],
    admin_headers: dict[str, str],
    fake_registry: FakeAgentRegistry,
) -> None:
    """One pull is one row, closed with the digest the daemon resolved the reference to."""
    host, _token = await make_host(name="audit-pull")
    actor = await users.operator()
    assert await rows(client, admin_headers) == []

    response = await produce_pull(client, fake_registry, host, headers=operator_headers)
    assert response.status_code == 200, response.text
    # The daemon's progress stream reaches the operator ...
    assert PULL_PROGRESS in response.text
    assert IMAGE_DIGEST in response.text

    page = await rows(client, admin_headers)
    assert len(page) == 1
    row = page[0]
    assert row["action"] == "image.pull"
    assert row["result"] == "ok"
    assert row["user_id"] == actor.id
    assert row["duration_ms"] is not None and row["duration_ms"] >= 0
    assert "reference=nginx:1.27" in row["args_summary"]
    # ... and the digest is what the row records, capped by the summary's per-value bound.
    assert "digest=sha256:" in row["args_summary"]
    assert IMAGE_DIGEST[:40] in row["args_summary"]
    # Nothing of the stream itself is stored: not its progress, not its layer id.
    assert PULL_PROGRESS not in row["args_summary"]
    assert "layer-1" not in row["args_summary"]
    assert len(row["args_summary"]) <= 200


async def test_a_terminal_session_writes_one_row_on_close_and_keeps_no_keystrokes(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    make_host: Callable[..., Any],
    users: Any,
    operator_headers: dict[str, str],
    admin_headers: dict[str, str],
    fake_registry: FakeAgentRegistry,
    open_terminal_session: Callable[..., Any],
) -> None:
    """Plan 0.4.3: a shell is audited by actor, host, duration and outcome, never by input."""
    host, _token = await make_host(name="audit-terminal")
    actor = await users.operator()
    assert await rows(client, admin_headers) == []

    body = await produce_terminal(
        client,
        fake_registry,
        host,
        headers=operator_headers,
        open_session=open_terminal_session,
        typed=TYPED_TEXT,
    )
    session_id = body["session_id"]

    # The keystrokes reached the host's PTY as one pty.input and nowhere else.
    inputs = [
        frame.payload.get("data")
        for handle in fake_registry.handles
        for frame in handle.control_frames
        if frame.payload.get("op") == "pty.input"
    ]
    assert inputs == [TYPED_TEXT]

    page = await rows(client, admin_headers)
    assert len(page) == 1
    row = page[0]
    assert row["action"] == "terminal.session"
    assert row["result"] == "ok"
    assert row["host_id"] == host.id
    assert row["user_id"] == actor.id
    assert row["duration_ms"] is not None and row["duration_ms"] >= 0
    assert session_id in row["args_summary"]
    assert f"cols={TERMINAL_COLS}" in row["args_summary"]
    assert f"rows={TERMINAL_ROWS}" in row["args_summary"]
    assert "reason=closed_by_operator" in row["args_summary"]

    stored = await row_in_db(db_session, row["id"])
    assert stored is not None
    assert TYPED_TEXT not in str(stored.__dict__)

    text = await _page_text(client, admin_headers)
    assert TYPED_TEXT not in text
    # The single-use ticket the creation response minted is a credential and is not
    # repeated anywhere in the trail either.
    assert body["ticket"] not in text


async def test_a_deploy_and_its_rollback_are_two_rows_and_neither_rewrites_the_other(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_deployment_target: Callable[..., Any],
    users: Any,
    operator_headers: dict[str, str],
    admin_headers: dict[str, str],
    fake_registry: FakeAgentRegistry,
) -> None:
    """The trail shows both operations as their own rows, newest first."""
    host, _token = await make_host(name="audit-deploy")
    target = await make_deployment_target(host)
    actor = await users.operator()
    assert await rows(client, admin_headers) == []

    deployed = await produce_deploy(client, fake_registry, host, target, headers=operator_headers)
    assert deployed.status_code == 202, deployed.text
    deployment_id = deployed.json()["deployment_id"]
    assert len(await rows(client, admin_headers)) == 1

    rolled = await produce_rollback(
        client, fake_registry, deployment_id=deployment_id, headers=operator_headers
    )
    assert rolled.status_code == 202, rolled.text
    assert rolled.json()["deployment_id"] != deployment_id

    page = await rows(client, admin_headers)
    assert [row["action"] for row in page] == ["deploy.rollback", "deploy.run"]
    rollback_row, deploy_row = page
    assert rollback_row["id"] != deploy_row["id"]
    assert rollback_row["host_id"] == deploy_row["host_id"] == host.id
    assert rollback_row["user_id"] == deploy_row["user_id"] == actor.id
    assert (rollback_row["result"], deploy_row["result"]) == ("ok", "ok")
    assert rollback_row["duration_ms"] is not None and rollback_row["duration_ms"] >= 0
    assert deploy_row["duration_ms"] is not None and deploy_row["duration_ms"] >= 0
    assert deploy_row["args_digest"] != rollback_row["args_digest"]
    assert f"target_id={target.id}" in deploy_row["args_summary"]
    assert COMMIT_TWO in deploy_row["args_summary"]
    assert COMMIT_ONE in rollback_row["args_summary"]
    assert f"rollback_of={deployment_id}" in rollback_row["args_summary"]

    text = await _page_text(client, admin_headers)
    assert DEPLOY_LINE not in text


async def test_a_refused_image_reference_is_recorded_denied_and_never_echoed(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    users: Any,
    operator_headers: dict[str, str],
    admin_headers: dict[str, str],
    fake_registry: FakeAgentRegistry,
) -> None:
    """A reference outside the grammar is audited ``denied`` and reaches no host."""
    host, _token = await make_host(name="audit-denied-pull")
    actor = await users.operator()
    assert await rows(client, admin_headers) == []

    response = await produce_pull(
        client, fake_registry, host, headers=operator_headers, reference=BAD_REFERENCE
    )
    assert response.status_code == 400, response.text
    assert response.json()["error"]["code"] == "validation_error"
    # The refusal never repeats the rejected reference.
    assert BAD_REFERENCE not in response.text
    # No stream was opened on the host's channel for a reference the gate refused.
    assert fake_registry.handles == []

    page = await rows(client, admin_headers)
    assert len(page) == 1
    row = page[0]
    assert row["action"] == "image.pull"
    assert row["result"] == "denied"
    assert isinstance(row["error"], str) and row["error"]
    assert row["duration_ms"] == 0
    assert row["user_id"] == actor.id


async def test_an_off_inventory_container_id_is_recorded_denied_before_a_verb_is_sent(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    users: Any,
    operator_headers: dict[str, str],
    admin_headers: dict[str, str],
    fake_registry: FakeAgentRegistry,
) -> None:
    """An id that host does not list is ``denied`` and never names a container on it."""
    host, _token = await make_host(name="audit-off-inventory")
    actor = await users.operator()

    response = await produce_container_action(
        client,
        fake_registry,
        host,
        headers=operator_headers,
        verb="stop",
        container_id=MISSING_CONTAINER_ID,
    )
    assert response.status_code == 404, response.text
    assert response.json()["error"]["code"] == "not_found"

    page = await rows(client, admin_headers)
    assert len(page) == 1
    row = page[0]
    assert row["result"] == "denied"
    assert isinstance(row["error"], str) and row["error"]
    assert row["duration_ms"] == 0
    assert row["user_id"] == actor.id
    # Only the listing was asked of the host: no verb frame exists for an id it lacks.
    assert [frame.payload["op"] for _host_id, frame in fake_registry.sent] == ["docker.list"]


async def test_a_failed_action_is_recorded_error_with_the_agents_message(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    users: Any,
    operator_headers: dict[str, str],
    admin_headers: dict[str, str],
    fake_registry: FakeAgentRegistry,
) -> None:
    """A host that refused the verb is recorded ``error`` with what the agent said."""
    host, _token = await make_host(name="audit-failed")
    actor = await users.operator()
    assert await rows(client, admin_headers) == []

    response = await produce_container_action(
        client,
        fake_registry,
        host,
        headers=operator_headers,
        verb="stop",
        failure="agent refused the request",
    )
    assert response.status_code == 502, response.text
    assert response.json()["error"]["code"] == "agent_error"

    page = await rows(client, admin_headers)
    assert len(page) == 1
    row = page[0]
    assert row["action"] == "container.stop"
    assert row["result"] == "error"
    assert row["error"] == "agent refused the request"
    assert row["user_id"] == actor.id
    assert row["duration_ms"] is not None and row["duration_ms"] >= 0


async def test_identical_actions_correlate_on_one_digest_and_different_arguments_do_not(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    operator_headers: dict[str, str],
    admin_headers: dict[str, str],
    fake_registry: FakeAgentRegistry,
) -> None:
    """The digest lets an operator correlate repeats without reading the arguments."""
    host, _token = await make_host(name="audit-digest")

    for _ in range(2):
        response = await produce_container_action(
            client, fake_registry, host, headers=operator_headers, verb="stop"
        )
        assert response.status_code == 200, response.text
    started = await produce_container_action(
        client, fake_registry, host, headers=operator_headers, verb="start"
    )
    assert started.status_code == 200, started.text

    page = await rows(client, admin_headers)
    assert [row["action"] for row in page] == [
        "container.start",
        "container.stop",
        "container.stop",
    ]
    start_row, first_stop, second_stop = page
    for row in page:
        assert HEX_DIGEST.fullmatch(row["args_digest"])
    assert first_stop["args_digest"] == second_stop["args_digest"]
    assert first_stop["args_digest"] == audit.args_digest(
        {"action": "stop", "container_id": CONTAINER_ID}
    )
    assert start_row["args_digest"] != first_stop["args_digest"]


async def test_the_audit_page_never_carries_the_agent_token_a_frame_body_or_a_keystroke(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_deployment_target: Callable[..., Any],
    operator_headers: dict[str, str],
    admin_headers: dict[str, str],
    fake_registry: FakeAgentRegistry,
    open_terminal_session: Callable[..., Any],
) -> None:
    """One page, every action: only verbs, digests and bound summaries leave the API."""
    host, agent_token = await make_host(name="audit-disclosure")
    target = await make_deployment_target(host)

    assert (
        await produce_container_action(client, fake_registry, host, headers=operator_headers)
    ).status_code == 200
    assert (
        await produce_pull(client, fake_registry, host, headers=operator_headers)
    ).status_code == 200
    opened = await produce_terminal(
        client,
        fake_registry,
        host,
        headers=operator_headers,
        open_session=open_terminal_session,
        typed=TYPED_TEXT,
    )
    deployed = await produce_deploy(client, fake_registry, host, target, headers=operator_headers)
    assert deployed.status_code == 202, deployed.text
    rolled = await produce_rollback(
        client,
        fake_registry,
        deployment_id=deployed.json()["deployment_id"],
        headers=operator_headers,
    )
    assert rolled.status_code == 202, rolled.text

    text = await _page_text(client, admin_headers)
    for value in (
        agent_token,
        opened["ticket"],
        TYPED_TEXT,
        PULL_PROGRESS,
        DEPLOY_LINE,
        CONTAINER_STATUS,
    ):
        assert value not in text

    page = await rows(client, admin_headers)
    assert len(page) == 5
    assert {row["action"] for row in page} == {
        "container.stop",
        "image.pull",
        "terminal.session",
        "deploy.run",
        "deploy.rollback",
    }


async def test_a_credential_shaped_argument_is_masked_in_the_summary_the_page_carries(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    make_host: Callable[..., Any],
    make_user: Callable[..., Any],
    admin_headers: dict[str, str],
    now: datetime,
) -> None:
    """Plan 0.4.7: a credential-shaped argument is rendered as ``***`` and never as itself."""
    host, _token = await make_host(name="audit-masked")
    actor = await make_user("operator")
    args = {"endpoint": WEBHOOK_URL, "path": "/var/log/fleetview/app.log", "token": TOKEN_LIKE}
    audit_id = await audit.record(
        db_session,
        actor=actor,
        host=host,
        action="logs.read",
        args=args,
        result="ok",
        started_at=now,
        duration_ms=5,
        now=now,
    )
    await db_session.commit()

    text = await _page_text(client, admin_headers)
    assert TOKEN_LIKE not in text
    assert WEBHOOK_URL not in text
    assert "hooks.slack.test" not in text

    page = await rows(client, admin_headers)
    assert [row["id"] for row in page] == [audit_id]
    assert page[0]["args_summary"] == "endpoint=***, path=/var/log/fleetview/app.log, token=***"
    assert page[0]["args_digest"] == audit.args_digest(args)


# ------------------------------------------------------- filters, order and bounds


async def test_the_filters_narrow_the_page_and_combine_as_an_intersection(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    make_host: Callable[..., Any],
    make_user: Callable[..., Any],
    admin_headers: dict[str, str],
    clock: Any,
) -> None:
    """Each of the five filters narrows; two of them together intersect."""
    trail = await _seed_trail(db_session, make_host, make_user, clock.now)

    by_host = await rows(client, admin_headers, host_id=trail.host_a)
    assert [row["id"] for row in by_host] == [trail.pull_a, trail.stop_a]

    by_user = await rows(client, admin_headers, user_id=trail.actor_a)
    assert [row["id"] for row in by_user] == [trail.stop_b, trail.stop_a]

    by_action = await rows(client, admin_headers, action="container.stop")
    assert [row["id"] for row in by_action] == [trail.stop_b, trail.stop_a]

    windowed = await rows(
        client,
        admin_headers,
        **{"from": _iso(trail.t2), "to": _iso(trail.t4)},
    )
    # Half-open ``[from, to)``: the row at ``t2`` is inside the window, the one at ``t4``
    # is not, so the window selects exactly the two rows in between.
    assert [row["id"] for row in windowed] == [trail.stop_b, trail.pull_a]

    intersected = await rows(client, admin_headers, host_id=trail.host_a, user_id=trail.actor_a)
    assert [row["id"] for row in intersected] == [trail.stop_a]

    narrowed = await rows(client, admin_headers, host_id=trail.host_a, **{"from": _iso(trail.t2)})
    assert [row["id"] for row in narrowed] == [trail.pull_a]

    # A blank filter value is an unset filter, not a filter that matches nothing.
    assert len(await rows(client, admin_headers, **{"host_id": "", "action": ""})) == 4
    assert await rows(client, admin_headers, action="container.logs") == []


async def test_the_page_is_bounded_at_two_hundred_rows_newest_first(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    make_host: Callable[..., Any],
    make_user: Callable[..., Any],
    admin_headers: dict[str, str],
    now: datetime,
) -> None:
    """Plan 0.7.3's read is bounded: 502 rows in the table, 200 on the page."""
    host, _token = await make_host(name="audit-bound")
    actor = await make_user("operator")
    ids = await _seed_rows(db_session, host, actor, 502, base=now)

    page = await rows(client, admin_headers)

    assert len(page) == 200
    assert [row["id"] for row in page] == list(reversed(ids))[:200]
    assert {row["host_name"] for row in page} == {host.name}
    assert {row["user_email"] for row in page} == {actor.email}
    # Newest first, strictly descending.
    assert [row["id"] for row in page] == sorted((row["id"] for row in page), reverse=True)


async def test_the_page_applies_no_retention_cutoff_of_its_own(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    make_host: Callable[..., Any],
    make_user: Callable[..., Any],
    admin_headers: dict[str, str],
    now: datetime,
) -> None:
    """Plan 0.4.4: retention is the retention worker's job; the read hides nothing by age.

    A row dated past the 180-day window is still returned — the trail is trimmed by the
    worker, so a read that silently dropped old rows would make the two disagree.
    """
    host, _token = await make_host(name="audit-old")
    actor = await make_user("operator")
    old = now - timedelta(days=400)
    audit_id = await audit.record(
        db_session,
        actor=actor,
        host=host,
        action="deploy.run",
        args={"target_id": 1, "revision": COMMIT_ONE},
        result="ok",
        started_at=old,
        duration_ms=1_000,
        now=old,
    )
    await db_session.commit()

    page = await rows(client, admin_headers)

    assert [row["id"] for row in page] == [audit_id]
    assert _parse(page[0]["started_at"]) == old
