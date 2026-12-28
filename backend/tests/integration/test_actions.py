"""Integration tests for the audit rows ``app.services.actions`` writes.

Every behaviour asserted here is the database's: that one action produces exactly one
``host_actions`` row, that a deferred row is completed by an ``UPDATE`` whose values
land in a real PostgreSQL table, that a denied request stores no payload beyond its
digest and a bounded summary, that a refusal or a failure is committed before its
error propagates and so survives the rollback ``app.db.session.get_session`` runs on
the way out, and that an error text carrying a credential is stored in its redacted
form. None of that can be observed against a fake session, which is why the suite
runs against a real PostgreSQL 17.12 instance.

The DSN is read from ``FLEETVIEW_DATABASE_URL`` and the run is skipped when it is
unset, so a unit-only run needs no database. Each test gets a throwaway schema built
from ``Base.metadata`` and dropped afterwards, so no test sees another test's rows
and the schema of ``app.db.models`` is exercised exactly as it stands.

The agent itself is a fake: this suite is about what the control plane persists for a
host action, not about the host doing anything (the agent's own behaviour is Go
unit-tested in ``agent/internal/**``).
"""

from __future__ import annotations

import os
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any

import pytest
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.agent_hub.protocol import Frame, FrameType
from app.db import session as db_session
from app.db.models import Base, Host, HostAction, User
from app.schemas.common import AppError, ErrorCode
from app.services import actions

pytestmark = pytest.mark.integration

DSN_ENV = "FLEETVIEW_DATABASE_URL"
NOW = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
CONTAINER_A = "a3f0" * 16
CONTAINER_MISSING = "b4e1" * 16
DIGEST = "sha256:" + "b" * 64


def _database_url() -> str:
    """Return the async DSN of the test database, or skip when none is configured."""
    raw = os.environ.get(DSN_ENV, "").strip()
    if raw == "":
        pytest.skip(f"{DSN_ENV} is unset: the action-audit tests need a real PostgreSQL")
    scheme, separator, remainder = raw.partition("://")
    if separator == "" or remainder == "":
        pytest.skip(f"{DSN_ENV} is not a PostgreSQL DSN: cannot run the integration suite")
    if scheme == "postgresql+asyncpg":
        return raw
    if scheme in {"postgresql", "postgres"}:
        return f"postgresql+asyncpg://{remainder}"
    pytest.skip(f"{DSN_ENV} names another driver: the integration suite needs PostgreSQL")


class _FakeStream:
    """A stream handle with a scripted sequence of frames."""

    def __init__(self, *items: Any) -> None:
        self.items: list[Any] = list(items)
        self.closes: list[bool] = []

    async def recv(self) -> Frame | None:
        if not self.items:
            return None
        item = self.items.pop(0)
        if isinstance(item, BaseException):
            raise item
        return item

    async def aclose(self, *, notify_agent: bool = True) -> None:
        self.closes.append(notify_agent)


def _offline(host_id: str) -> AppError:
    """The failure the registry raises when a host has no control channel."""
    return AppError(
        code=ErrorCode.agent_offline,
        message="agent offline",
        status_code=503,
        details={"host_id": host_id},
    )


class _FakeRegistry:
    """The agent registry: one container on the host and a scripted stream."""

    def __init__(self) -> None:
        self.ops: list[Any] = []
        self.stream = _FakeStream()
        self.offline: bool = False
        self.request_errors: dict[Any, AppError] = {}
        self.stream_error: AppError | None = None

    def is_connected(self, host_id: str) -> bool:
        return not self.offline

    async def request(
        self,
        host_id: str,
        frame: Frame,
        # The registry's own contract carries a per-call deadline under this name
        # (see AgentRegistry.request), so the stand-in accepts it unchanged.
        timeout: float = 30.0,  # noqa: ASYNC109
    ) -> Frame:
        op = frame.payload.get("op")
        self.ops.append(op)
        if self.offline:
            raise _offline(host_id)
        if op in self.request_errors:
            raise self.request_errors[op]
        if op == "docker.list":
            return Frame(
                type=FrameType.RESPONSE,
                id="answer",
                payload={
                    "containers": [
                        {
                            "id": CONTAINER_A,
                            "name": "app",
                            "image": "nginx:1.27",
                            "state": "running",
                            "status": "Up 3 hours",
                        }
                    ]
                },
            )
        return Frame(
            type=FrameType.RESPONSE,
            id="answer",
            payload={
                "container": {
                    "id": CONTAINER_A,
                    "name": "app",
                    "image": "nginx:1.27",
                    "state": "exited",
                    "status": None,
                }
            },
        )

    def open_stream(self, host_id: str, frame: Frame) -> _FakeStream:
        self.ops.append(frame.payload.get("op"))
        if self.offline:
            raise _offline(host_id)
        if self.stream_error is not None:
            raise self.stream_error
        return self.stream


@pytest.fixture
async def factory() -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    """Yield a sessionmaker bound to a private schema holding the whole ORM metadata."""
    dsn = _database_url()
    schema_name = f"actions_test_{uuid.uuid4().hex[:12]}"
    admin_engine = create_async_engine(dsn, poolclass=NullPool)
    try:
        async with admin_engine.begin() as connection:
            await connection.execute(sa.text(f'CREATE SCHEMA "{schema_name}"'))
        engine = create_async_engine(
            dsn,
            poolclass=NullPool,
            connect_args={"server_settings": {"search_path": schema_name}},
        )
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            yield async_sessionmaker(bind=engine, expire_on_commit=False)
        finally:
            await engine.dispose()
    finally:
        async with admin_engine.begin() as connection:
            await connection.execute(sa.text(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE'))
        await admin_engine.dispose()


@pytest.fixture
async def db(factory: async_sessionmaker[AsyncSession]) -> AsyncIterator[AsyncSession]:
    """Yield one session bound to the private schema holding the whole ORM metadata."""
    async with factory() as session:
        yield session


@pytest.fixture
def fake_registry(monkeypatch: pytest.MonkeyPatch) -> _FakeRegistry:
    """Install a fake agent registry and forget any module state between tests."""
    fake = _FakeRegistry()
    actions.reset_actions_state()
    monkeypatch.setattr(actions, "registry", fake)
    return fake


@pytest.fixture
def scoped(monkeypatch: pytest.MonkeyPatch, db: AsyncSession) -> None:
    """Let a deferred audit completion write through the test's own session.

    In production that call opens a transaction of its own; here the throwaway
    schema is only reachable from this session, so the scope is handed the session
    the assertions read back through.
    """

    @asynccontextmanager
    async def _scope() -> AsyncIterator[AsyncSession]:
        yield db

    monkeypatch.setattr(actions, "session_scope", lambda: _scope())


async def _seed(db: AsyncSession) -> tuple[User, Host]:
    """Insert the operator and the host every test acts through."""
    user = User(email="operator@fleetview.local", role="operator", password_hash="stub")
    host = Host(name="web-1")
    db.add_all([user, host])
    await db.flush()
    return user, host


async def _rows(db: AsyncSession) -> list[HostAction]:
    """Return every audit row, oldest first."""
    result = await db.execute(sa.select(HostAction).order_by(HostAction.id))
    return list(result.scalars())


async def test_terminal_session_row_is_opened_then_completed_with_its_reason(
    db: AsyncSession, fake_registry: _FakeRegistry, scoped: None
) -> None:
    """One row covers the session, opened with NULL duration and closed with the span."""
    user, host = await _seed(db)

    response = await actions.open_terminal(db, host, user, 80, 24, now=NOW)
    opened = await _rows(db)
    assert len(opened) == 1
    assert opened[0].action == "terminal.session"
    assert opened[0].result == "ok"
    assert opened[0].duration_ms is None
    assert f"session_id={response.session_id}" in opened[0].args_summary

    await actions.close_terminal(response.session_id, "idle_timeout", now=NOW)

    rows = await _rows(db)
    assert len(rows) == 1
    completed = rows[0]
    assert completed.result == "ok"
    assert completed.duration_ms is not None and completed.duration_ms >= 0
    assert "reason=idle_timeout" in completed.args_summary
    assert completed.user_id == user.id
    assert completed.host_id == host.id
    assert completed.args_digest == opened[0].args_digest


async def test_container_action_writes_one_ok_row_and_one_denied_row(
    db: AsyncSession, fake_registry: _FakeRegistry
) -> None:
    """An action the host confirmed is ``ok``; one naming a missing container is not."""
    user, host = await _seed(db)

    result = await actions.container_action(db, host, CONTAINER_A[:12], "stop", user, now=NOW)
    await db.commit()
    row = await db.get(HostAction, result.audit_id)
    assert row is not None
    assert row.action == "container.stop"
    assert row.result == "ok"
    assert f"container_id={CONTAINER_A}" in row.args_summary
    assert result.container.state == "exited"
    assert result.container.status == "exited"

    with pytest.raises(AppError) as refused:
        await actions.container_action(db, host, CONTAINER_MISSING[:12], "stop", user, now=NOW)
    assert refused.value.code is ErrorCode.not_found

    rows = await _rows(db)
    assert [row.result for row in rows] == ["ok", "denied"]
    assert rows[1].error == "container_not_on_host"
    assert rows[1].duration_ms == 0


async def test_container_action_stores_no_credential_shaped_argument(
    db: AsyncSession, fake_registry: _FakeRegistry
) -> None:
    """A denied id is digested and its summary bounded; nothing else is stored."""
    user, host = await _seed(db)
    hostile = "abc; rm -rf / https://hooks.slack.com/services/T0/B0/xyz"

    with pytest.raises(AppError) as refused:
        await actions.container_action(db, host, hostile, "stop", user, now=NOW)

    assert refused.value.code is ErrorCode.validation_error
    rows = await _rows(db)
    assert len(rows) == 1
    assert rows[0].result == "denied"
    assert rows[0].error == "invalid_container_id"
    assert rows[0].args_summary is not None and len(rows[0].args_summary) <= 500
    assert "hooks.slack.com" not in rows[0].args_summary
    assert len(rows[0].args_digest) == 64


async def test_container_log_stream_row_is_completed_inside_the_callers_transaction(
    db: AsyncSession, fake_registry: _FakeRegistry
) -> None:
    user, host = await _seed(db)

    logs = await actions.open_container_logs(
        db, host, CONTAINER_A[:12], tail=50, follow=False, actor=user, now=NOW
    )
    opened = await db.get(HostAction, logs.audit_id)
    assert opened is not None and opened.duration_ms is None

    await logs.aclose("container_stopped", session=db)
    await db.commit()

    completed = await db.get(HostAction, logs.audit_id)
    assert completed is not None
    assert completed.result == "ok"
    assert completed.duration_ms is not None
    assert "reason=container_stopped" in completed.args_summary
    assert "tail=50" in completed.args_summary


async def test_a_failed_pull_is_recorded_with_a_redacted_error_and_its_digest(
    db: AsyncSession, fake_registry: _FakeRegistry, scoped: None
) -> None:
    """The pull's single row ends with the digest and a redacted failure message."""
    user, host = await _seed(db)
    fake_registry.stream = _FakeStream(
        AppError(
            code=ErrorCode.agent_error,
            message=(
                "daemon refused the pull using https://hooks.slack.com/services/T0/B0/xyz "
                + "x" * 600
            ),
            status_code=502,
        )
    )

    pull = await actions.pull_image(db, host, "nginx:1.27", user, now=NOW)
    frames = [frame async for frame in pull]
    await db.commit()

    assert [frame.type for frame in frames] == ["error"]
    rows = await _rows(db)
    assert len(rows) == 1
    row = rows[0]
    assert row.action == "image.pull"
    assert row.result == "error"
    assert row.duration_ms is not None
    assert row.error is not None
    assert "hooks.slack.com" not in row.error
    assert len(row.error) <= 300
    assert "reference=nginx:1.27" in row.args_summary
    assert DIGEST not in row.args_summary


async def test_a_pull_that_reports_a_digest_completes_its_row_with_it(
    db: AsyncSession, fake_registry: _FakeRegistry, scoped: None
) -> None:
    user, host = await _seed(db)
    fake_registry.stream = _FakeStream(
        Frame(
            type=FrameType.STREAM_DATA,
            stream_id="stream-1",
            seq=1,
            payload={"digest": DIGEST},
        )
    )

    pull = await actions.pull_image(db, host, "nginx:1.27", user, now=NOW)
    frames = [frame async for frame in pull]
    await db.commit()

    assert [frame.type for frame in frames] == ["done"]
    rows = await _rows(db)
    assert len(rows) == 1
    assert rows[0].result == "ok"
    assert rows[0].duration_ms is not None
    assert "digest=sha256:bbbb" in rows[0].args_summary


# ------------------------------------------------------- durable refusals and failures
#
# The paths below raise an AppError, and app.db.session.get_session rolls the
# request's transaction back when one propagates. Each test therefore drives the
# real dependency through a sessionmaker on the test schema, lets the rollback run,
# and then asserts from a fresh session that the audit row is in the database: a row
# that were left uncommitted would be gone by then.

REFUSALS = [
    ("container_action_invalid_id", "container.stop", "invalid_container_id", "operator"),
    (
        "container_action_container_not_on_host",
        "container.stop",
        "container_not_on_host",
        "operator",
    ),
    ("pull_image_invalid_reference", "image.pull", "invalid_image_reference", "operator"),
    ("pull_image_registry_not_allowed", "image.pull", "registry_not_allowed", "operator"),
    ("open_container_logs_invalid_id", "container.logs", "invalid_container_id", "operator"),
    (
        "open_container_logs_container_not_on_host",
        "container.logs",
        "container_not_on_host",
        "operator",
    ),
    ("open_terminal_insufficient_role", "terminal.session", "insufficient_role", "viewer"),
    ("open_terminal_session_limit", "terminal.session", "session_limit_reached", "operator"),
]

FAILURES = [
    ("container_action_listing", "container.stop", "agent offline"),
    ("container_action_verb", "container.stop", "daemon refused the stop for ***"),
    ("pull_image_stream", "image.pull", "agent offline"),
    ("open_container_logs_listing", "container.logs", "agent offline"),
    ("open_container_logs_stream", "container.logs", "agent offline"),
    ("open_terminal_offline", "terminal.session", "agent offline"),
    ("open_terminal_stream", "terminal.session", "agent offline"),
]


async def _seed_actor(session: AsyncSession, role: str) -> tuple[User, Host]:
    """Insert an acting user of ``role`` and the host every request acts on."""
    user = User(email=f"{role}@fleetview.local", role=role, password_hash="stub")
    host = Host(name="web-1")
    session.add_all([user, host])
    await session.flush()
    return user, host


async def _prepare_refusal(
    case: str, factory: async_sessionmaker[AsyncSession], host: Host, actor: User
) -> None:
    """Open the per-host session ceiling for the one refusal that needs it filled."""
    if case != "open_terminal_session_limit":
        return
    async with factory() as setup:
        for _ in range(actions.PTY_MAX_SESSIONS_PER_HOST):
            await actions.open_terminal(setup, host, actor, 80, 24, now=NOW)
        await setup.commit()


async def _refuse(case: str, session: AsyncSession, host: Host, actor: User) -> None:
    """Invoke the refusal path named ``case``; it is expected to raise ``AppError``."""
    match case:
        case "container_action_invalid_id":
            await actions.container_action(
                session, host, "not-a-container-id", "stop", actor, now=NOW
            )
        case "container_action_container_not_on_host":
            await actions.container_action(
                session, host, CONTAINER_MISSING[:12], "stop", actor, now=NOW
            )
        case "pull_image_invalid_reference":
            await actions.pull_image(session, host, "nginx; rm -rf /", actor, now=NOW)
        case "pull_image_registry_not_allowed":
            await actions.pull_image(session, host, "ghcr.io/owner/app:1.0", actor, now=NOW)
        case "open_container_logs_invalid_id":
            await actions.open_container_logs(
                session, host, "not-a-container-id", actor=actor, now=NOW
            )
        case "open_container_logs_container_not_on_host":
            await actions.open_container_logs(
                session, host, CONTAINER_MISSING[:12], actor=actor, now=NOW
            )
        case "open_terminal_insufficient_role":
            await actions.open_terminal(session, host, actor, 80, 24, now=NOW)
        case "open_terminal_session_limit":
            await actions.open_terminal(session, host, actor, 80, 24, now=NOW)
        case _:
            raise AssertionError(f"unknown refusal case: {case}")


def _script_failure(case: str, registry: _FakeRegistry, host_id: str) -> None:
    """Make the fake registry answer the failure path named ``case``."""
    match case:
        case "container_action_listing" | "open_container_logs_listing" | "open_terminal_offline":
            registry.offline = True
        case "container_action_verb":
            registry.request_errors["docker.stop"] = AppError(
                code=ErrorCode.agent_error,
                message="daemon refused the stop for https://hooks.slack.com/services/T0/B0/xyz",
                status_code=502,
            )
        case "pull_image_stream" | "open_container_logs_stream" | "open_terminal_stream":
            registry.stream_error = _offline(host_id)
        case _:
            raise AssertionError(f"unknown failure case: {case}")


async def _fail(case: str, session: AsyncSession, host: Host, actor: User) -> None:
    """Invoke the failure path named ``case``; it is expected to raise ``AppError``."""
    match case:
        case "container_action_listing" | "container_action_verb":
            await actions.container_action(session, host, CONTAINER_A[:12], "stop", actor, now=NOW)
        case "pull_image_stream":
            await actions.pull_image(session, host, "nginx:1.27", actor, now=NOW)
        case "open_container_logs_listing" | "open_container_logs_stream":
            await actions.open_container_logs(session, host, CONTAINER_A[:12], actor=actor, now=NOW)
        case "open_terminal_offline" | "open_terminal_stream":
            await actions.open_terminal(session, host, actor, 80, 24, now=NOW)
        case _:
            raise AssertionError(f"unknown failure case: {case}")


@pytest.mark.parametrize(
    ("case", "action", "reason", "role"),
    REFUSALS,
    ids=[case for case, _, _, _ in REFUSALS],
)
async def test_a_refusal_is_committed_before_the_error_propagates(
    factory: async_sessionmaker[AsyncSession],
    fake_registry: _FakeRegistry,
    monkeypatch: pytest.MonkeyPatch,
    case: str,
    action: str,
    reason: str,
    role: str,
) -> None:
    """The denied row survives the rollback get_session runs when the error leaves."""
    async with factory() as seed:
        actor, host = await _seed_actor(seed, role)
        await seed.commit()
        await _prepare_refusal(case, factory, host, actor)

    monkeypatch.setattr(db_session, "get_sessionmaker", lambda: factory)
    with pytest.raises(AppError) as refused:
        async with asynccontextmanager(db_session.get_session)() as request_session:
            await _refuse(case, request_session, host, actor)
    assert refused.value.status_code in {400, 403, 404, 409}

    async with factory() as check:
        rows = await _rows(check)
    assert [row.result for row in rows].count("denied") == 1
    row = rows[-1]
    assert row.action == action
    assert row.result == "denied"
    assert row.error == reason
    assert row.duration_ms == 0
    assert row.host_id == host.id
    assert row.user_id == actor.id


@pytest.mark.parametrize(
    ("case", "action", "error"),
    FAILURES,
    ids=[case for case, _, _ in FAILURES],
)
async def test_a_failure_is_committed_before_the_error_propagates(
    factory: async_sessionmaker[AsyncSession],
    fake_registry: _FakeRegistry,
    monkeypatch: pytest.MonkeyPatch,
    case: str,
    action: str,
    error: str,
) -> None:
    """The error row survives the rollback get_session runs when the error leaves."""
    async with factory() as seed:
        actor, host = await _seed_actor(seed, "operator")
        await seed.commit()

    _script_failure(case, fake_registry, host.id)
    monkeypatch.setattr(db_session, "get_sessionmaker", lambda: factory)
    with pytest.raises(AppError) as failed:
        async with asynccontextmanager(db_session.get_session)() as request_session:
            await _fail(case, request_session, host, actor)
    assert failed.value.status_code >= 500

    async with factory() as check:
        rows = await _rows(check)
    assert len(rows) == 1
    row = rows[0]
    assert row.action == action
    assert row.result == "error"
    assert row.error == error
    assert row.duration_ms is not None
    assert row.host_id == host.id
    assert row.user_id == actor.id
