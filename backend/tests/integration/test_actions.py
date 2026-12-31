"""Integration tests for the audit rows ``app.services.actions`` writes.

Every behaviour asserted here is the database's: that one action produces exactly one
``host_actions`` row, that a deferred row is completed by an ``UPDATE`` whose values
land in a real PostgreSQL table, that a denied request stores no payload beyond its
digest and a bounded summary, that a refusal or a failure is committed before its
error propagates and so survives the rollback ``app.db.session.get_session`` runs on
the way out, and that an error text carrying a credential is stored in its redacted
form. None of that can be observed against a fake session, which is why the suite
runs against a real PostgreSQL 17.12 instance.

The harness is the shared one in ``tests/conftest.py``: the schema is the one the Alembic
migrations build and it is truncated around every test, the hosts and accounts come from
``make_host``/``make_user``, and the agent is conftest's ``fake_registry`` at the control
channel boundary — a host is connected once registered and its requests are scripted with
``expect`` / ``expect_error`` / ``script_stream``. ``app_instance`` installs the service's
``session_scope`` replacement over the test session, which is what lets a deferred audit
completion land in the rows the test reads back. The refusal and failure cases drive the
real ``app.db.session.get_session`` dependency over a sessionmaker on the test engine, so
the rollback a request runs on the way out is the production transaction boundary.

The agent itself is a fake: this suite is about what the control plane persists for a
host action, not about the host doing anything (the agent's own behaviour is Go
unit-tested in ``agent/internal/**``).
"""

from __future__ import annotations

from collections.abc import Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any

import pytest
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.db import session as db_session_module
from app.db.models import Host, HostAction, User
from app.schemas.common import AppError, ErrorCode
from app.services import actions
from tests.conftest import FakeAgentRegistry

pytestmark = pytest.mark.integration

NOW = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
HOST_NAME = "web-1"
CONTAINER_A = "a3f0" * 16
CONTAINER_MISSING = "b4e1" * 16
DIGEST = "sha256:" + "b" * 64
HOSTILE_REFERENCE = "nginx; rm -rf /"

# The one container the host's listing carries: the readable shape the agent contract
# (:class:`app.schemas.agent.ContainerInfo`) expects.
CONTAINER_ENTRY = {
    "id": CONTAINER_A,
    "name": "app",
    "image": "nginx:1.27",
    "state": "running",
    "status": "Up 3 hours",
}


def _stopped_entry() -> dict[str, Any]:
    """Return the container as a stopped lifecycle answer reports it."""
    return {
        "id": CONTAINER_A,
        "name": "app",
        "image": "nginx:1.27",
        "state": "exited",
        "status": None,
    }


@pytest.fixture(autouse=True)
def _fresh_actions_state() -> None:
    """Forget in-flight terminal sessions between tests, as a fresh process would."""
    actions.reset_actions_state()


@pytest.fixture
async def host(make_host: Callable[..., Any]) -> Any:
    """The monitored host every action is audited against."""
    created, _token = await make_host(name=HOST_NAME)
    return created


@pytest.fixture
def factory(db_engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    """A sessionmaker on the test engine, for a case that needs its own transaction."""
    return async_sessionmaker(bind=db_engine, expire_on_commit=False)


async def _rows(session: AsyncSession) -> list[HostAction]:
    """Return every audit row, oldest first, re-read from the database."""
    statement = (
        sa.select(HostAction).order_by(HostAction.id).execution_options(populate_existing=True)
    )
    return list((await session.execute(statement)).scalars().all())


def _listing(fake_registry: FakeAgentRegistry, host_id: str) -> None:
    """Register the host's channel and script its one container listing."""
    fake_registry.register(host_id)
    fake_registry.expect("docker.list", {"containers": [CONTAINER_ENTRY]})


async def test_terminal_session_row_is_opened_then_completed_with_its_reason(
    db_session: AsyncSession,
    app_instance: Any,
    fake_registry: FakeAgentRegistry,
    host: Any,
    make_user: Callable[..., Any],
) -> None:
    """One row covers the session, opened with NULL duration and closed with the span."""
    user = await make_user("operator")
    fake_registry.register(host.id)

    response = await actions.open_terminal(db_session, host, user, 80, 24, now=NOW)
    opened = await _rows(db_session)
    assert len(opened) == 1
    assert opened[0].action == "terminal.session"
    assert opened[0].result == "ok"
    assert opened[0].duration_ms is None
    assert f"session_id={response.session_id}" in opened[0].args_summary

    await actions.close_terminal(response.session_id, "idle_timeout", now=NOW)

    rows = await _rows(db_session)
    assert len(rows) == 1
    completed = rows[0]
    assert completed.result == "ok"
    assert completed.duration_ms is not None and completed.duration_ms >= 0
    assert "reason=idle_timeout" in completed.args_summary
    assert completed.user_id == user.id
    assert completed.host_id == host.id
    assert completed.args_digest == opened[0].args_digest


async def test_container_action_writes_one_ok_row_and_one_denied_row(
    db_session: AsyncSession,
    fake_registry: FakeAgentRegistry,
    host: Any,
    make_user: Callable[..., Any],
) -> None:
    """An action the host confirmed is ``ok``; one naming a missing container is not."""
    user = await make_user("operator")
    _listing(fake_registry, host.id)
    fake_registry.expect("docker.stop", {"container": _stopped_entry()})

    result = await actions.container_action(
        db_session, host, CONTAINER_A[:12], "stop", user, now=NOW
    )
    await db_session.commit()
    row = await db_session.get(HostAction, result.audit_id)
    assert row is not None
    assert row.action == "container.stop"
    assert row.result == "ok"
    assert f"container_id={CONTAINER_A}" in row.args_summary
    assert result.container.state == "exited"
    assert result.container.status == "exited"

    with pytest.raises(AppError) as refused:
        await actions.container_action(
            db_session, host, CONTAINER_MISSING[:12], "stop", user, now=NOW
        )
    assert refused.value.code is ErrorCode.not_found

    rows = await _rows(db_session)
    assert [row.result for row in rows] == ["ok", "denied"]
    assert rows[1].error == "container_not_on_host"
    assert rows[1].duration_ms == 0


async def test_container_action_stores_no_credential_shaped_argument(
    db_session: AsyncSession,
    fake_registry: FakeAgentRegistry,
    host: Any,
    make_user: Callable[..., Any],
) -> None:
    """A denied id is digested and its summary bounded; nothing else is stored."""
    user = await make_user("operator")
    fake_registry.register(host.id)
    hostile = "abc; rm -rf / https://hooks.slack.com/services/T0/B0/xyz"

    with pytest.raises(AppError) as refused:
        await actions.container_action(db_session, host, hostile, "stop", user, now=NOW)

    assert refused.value.code is ErrorCode.validation_error
    rows = await _rows(db_session)
    assert len(rows) == 1
    assert rows[0].result == "denied"
    assert rows[0].error == "invalid_container_id"
    assert rows[0].args_summary is not None and len(rows[0].args_summary) <= 500
    assert "hooks.slack.com" not in rows[0].args_summary
    assert len(rows[0].args_digest) == 64


async def test_container_log_stream_row_is_completed_inside_the_callers_transaction(
    db_session: AsyncSession,
    fake_registry: FakeAgentRegistry,
    host: Any,
    make_user: Callable[..., Any],
) -> None:
    user = await make_user("operator")
    _listing(fake_registry, host.id)
    fake_registry.script_stream("docker.logs", [{"line": "web-1 started"}])

    logs_session = await actions.open_container_logs(
        db_session, host, CONTAINER_A[:12], tail=50, follow=False, actor=user, now=NOW
    )
    opened = await db_session.get(HostAction, logs_session.audit_id)
    assert opened is not None and opened.duration_ms is None

    await logs_session.aclose("container_stopped", session=db_session)
    await db_session.commit()

    completed = await db_session.get(HostAction, logs_session.audit_id)
    assert completed is not None
    assert completed.result == "ok"
    assert completed.duration_ms is not None
    assert "reason=container_stopped" in completed.args_summary
    assert "tail=50" in completed.args_summary


async def test_a_failed_pull_is_recorded_with_a_redacted_error_and_its_digest(
    db_session: AsyncSession,
    app_instance: Any,
    fake_registry: FakeAgentRegistry,
    host: Any,
    make_user: Callable[..., Any],
) -> None:
    """The pull's single row ends with the digest and a redacted failure message."""
    user = await make_user("operator")
    fake_registry.register(host.id)
    fake_registry.script_stream(
        "docker.pull",
        [],
        error=(
            "daemon refused the pull using https://hooks.slack.com/services/T0/B0/xyz " + "x" * 600
        ),
    )

    pull = await actions.pull_image(db_session, host, "nginx:1.27", user, now=NOW)
    frames = [frame async for frame in pull]
    await db_session.commit()

    assert [frame.type for frame in frames] == ["error"]
    rows = await _rows(db_session)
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
    db_session: AsyncSession,
    app_instance: Any,
    fake_registry: FakeAgentRegistry,
    host: Any,
    make_user: Callable[..., Any],
) -> None:
    user = await make_user("operator")
    fake_registry.register(host.id)
    fake_registry.script_stream("docker.pull", [{"digest": DIGEST}])

    pull = await actions.pull_image(db_session, host, "nginx:1.27", user, now=NOW)
    frames = [frame async for frame in pull]
    await db_session.commit()

    assert [frame.type for frame in frames] == ["done"]
    rows = await _rows(db_session)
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
    host = Host(name=HOST_NAME)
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
            await actions.pull_image(session, host, HOSTILE_REFERENCE, actor, now=NOW)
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


def _script_refusal(case: str, registry: FakeAgentRegistry, host_id: str) -> None:
    """Make the fake registry answer the refusal path named ``case``."""
    registry.register(host_id)
    if case in {
        "container_action_container_not_on_host",
        "open_container_logs_container_not_on_host",
    }:
        registry.expect("docker.list", {"containers": [CONTAINER_ENTRY]})


def _lose_the_channel(
    registry: FakeAgentRegistry, monkeypatch: pytest.MonkeyPatch, host_id: str
) -> None:
    """Fail the host's stream open as a channel that dropped between request and open does."""

    def _offline(_host_id: str, _frame: Any) -> Any:
        raise AppError(
            code=ErrorCode.agent_offline,
            message="agent offline",
            status_code=503,
            details={"host_id": host_id},
        )

    monkeypatch.setattr(registry, "open_stream", _offline)


def _script_failure(
    case: str, registry: FakeAgentRegistry, host_id: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Make the fake registry answer the failure path named ``case``."""
    match case:
        case "container_action_listing" | "open_container_logs_listing" | "open_terminal_offline":
            registry.expect_offline(host_id)
        case "container_action_verb":
            registry.register(host_id)
            registry.expect("docker.list", {"containers": [CONTAINER_ENTRY]})
            registry.expect_error(
                "docker.stop",
                "daemon refused the stop for https://hooks.slack.com/services/T0/B0/xyz",
            )
        case "pull_image_stream":
            registry.register(host_id)
            _lose_the_channel(registry, monkeypatch, host_id)
        case "open_container_logs_stream":
            registry.register(host_id)
            registry.expect("docker.list", {"containers": [CONTAINER_ENTRY]})
            _lose_the_channel(registry, monkeypatch, host_id)
        case "open_terminal_stream":
            registry.register(host_id)
            _lose_the_channel(registry, monkeypatch, host_id)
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
    fake_registry: FakeAgentRegistry,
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
        fake_registry.register(host.id)
        await _prepare_refusal(case, factory, host, actor)

    _script_refusal(case, fake_registry, host.id)
    monkeypatch.setattr(db_session_module, "get_sessionmaker", lambda: factory)
    with pytest.raises(AppError) as refused:
        async with asynccontextmanager(db_session_module.get_session)() as request_session:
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
    fake_registry: FakeAgentRegistry,
    monkeypatch: pytest.MonkeyPatch,
    case: str,
    action: str,
    error: str,
) -> None:
    """The error row survives the rollback get_session runs when the error leaves."""
    async with factory() as seed:
        actor, host = await _seed_actor(seed, "operator")
        await seed.commit()

    _script_failure(case, fake_registry, host.id, monkeypatch)
    monkeypatch.setattr(db_session_module, "get_sessionmaker", lambda: factory)
    with pytest.raises(AppError) as failed:
        async with asynccontextmanager(db_session_module.get_session)() as request_session:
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
