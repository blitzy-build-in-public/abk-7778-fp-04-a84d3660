"""Integration tests for ``app.services.deployments`` against a real PostgreSQL.

Everything asserted here is the database's: that a deploy then a rollback leaves two
rows whose shas prove the order and rewrites neither, that a repeated request id
creates one row and sends one frame, that an offline host's failed row survives the
``agent_offline`` the router raises from the same request, that a failed restart
leaves the previous commit as the rollback target, that ``rollback_target`` reads the
latest *successful* run and is not displaced by a later failed one, that the history
page is ordered newest first, and that ``cancel_all`` closes the rows of the runs it
cancels. None of that can be observed against a fake session, which is why the suite
needs PostgreSQL 17.12.

The DSN is read from ``FLEETVIEW_DATABASE_URL`` and the run is skipped when it is
unset, so a unit-only run needs no database. Each test gets a throwaway schema built
from ``Base.metadata`` and dropped afterwards. The agent is a fake that records every
frame it was handed, so "no frame was sent" is an assertion about a list rather than
about the absence of a side effect.
"""

from __future__ import annotations

import asyncio
import os
import uuid
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
import sqlalchemy as sa
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.agent_hub.protocol import Frame, FrameType
from app.db.models import (
    Base,
    Deployment,
    DeploymentTarget,
    Host,
    HostAction,
    JobRun,
    User,
)
from app.schemas.common import AppError, ErrorCode
from app.services import deployments, realtime

pytestmark = pytest.mark.integration

DSN_ENV = "FLEETVIEW_DATABASE_URL"
NOW = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
REQUEST_ID = "01JQ8Z6T9K4M2X5V7B1C3D5E7H"
SECOND_REQUEST_ID = "01JQ8Z6T9K4M2X5V7B1C3D5E7J"
THIRD_REQUEST_ID = "01JQ8Z6T9K4M2X5V7B1C3D5E7K"
FOURTH_REQUEST_ID = "01JQ8Z6T9K4M2X5V7B1C3D5E7M"
COMMIT_ONE = "1" * 40
COMMIT_TWO = "2" * 40
COMMIT_THREE = "3" * 40


def _database_url() -> str:
    """Return the async DSN of the test database, or skip when none is configured."""
    raw = os.environ.get(DSN_ENV, "").strip()
    if raw == "":
        pytest.skip(f"{DSN_ENV} is unset: the deployment tests need a real PostgreSQL")
    scheme, separator, remainder = raw.partition("://")
    if separator == "" or remainder == "":
        pytest.skip(f"{DSN_ENV} is not a PostgreSQL DSN: cannot run the integration suite")
    if scheme == "postgresql+asyncpg":
        return raw
    if scheme in {"postgresql", "postgres"}:
        return f"postgresql+asyncpg://{remainder}"
    pytest.skip(f"{DSN_ENV} names another driver: the integration suite needs PostgreSQL")


# ------------------------------------------------------------------------------- fakes


class _FakeStream:
    """A stream handle with a scripted sequence of frames and a record of closes."""

    def __init__(self, *items: Any) -> None:
        self.items: list[Any] = list(items)
        self.closes: list[bool] = []
        self.blocks = False

    async def recv(self) -> Frame | None:
        if self.blocks:
            await asyncio.Event().wait()
        if not self.items:
            return None
        item = self.items.pop(0)
        if isinstance(item, BaseException):
            raise item
        return item

    async def aclose(self, *, notify_agent: bool = True) -> None:
        self.closes.append(notify_agent)


class _FakeRegistry:
    """The agent registry: who is connected and every stream it was asked to open."""

    def __init__(self) -> None:
        self.connected: set[str] = set()
        self.streams_opened: list[tuple[str, Frame]] = []
        self.stream: _FakeStream | None = None

    def is_connected(self, host_id: str) -> bool:
        return host_id in self.connected

    def open_stream(self, host_id: str, frame: Frame) -> _FakeStream:
        self.streams_opened.append((host_id, frame))
        if host_id not in self.connected:
            raise AppError(
                code=ErrorCode.agent_offline,
                message="agent offline",
                status_code=503,
                details={"host_id": host_id},
            )
        if self.stream is None:
            self.stream = _FakeStream()
        return self.stream

    @property
    def stream_ops(self) -> list[Any]:
        return [frame.payload.get("op") for _, frame in self.streams_opened]


# ----------------------------------------------------------------------------- helpers


def _stream_data(payload: dict[str, Any], *, seq: int = 1) -> Frame:
    return Frame(type=FrameType.STREAM_DATA, stream_id="stream-1", seq=seq, payload=payload)


def _result_frame(
    status: str,
    *,
    from_sha: str | None = None,
    to_sha: str | None = None,
    error: str | None = None,
) -> Frame:
    payload: dict[str, Any] = {"status": status}
    if from_sha is not None:
        payload["from_sha"] = from_sha
    if to_sha is not None:
        payload["to_sha"] = to_sha
    if error is not None:
        payload["error"] = error
    return _stream_data(payload)


async def _drain_tasks() -> None:
    """Await every in-flight execution task, so its outcome has landed."""
    for _ in range(100):
        pending = [task for task in deployments._tasks.values() if not task.done()]
        if not pending:
            return
        await asyncio.gather(*pending, return_exceptions=True)
    raise AssertionError("a deployment task never finished")


async def _wait_for_stream(fake_registry: _FakeRegistry) -> None:
    """Wait until the execution task has opened its stream."""
    for _ in range(2_000):
        if fake_registry.streams_opened:
            return
        await asyncio.sleep(0)
    raise AssertionError("the deployment task never opened its stream")


# --------------------------------------------------------------------------- fixtures


@pytest.fixture
async def factory() -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    """Yield a sessionmaker bound to a private schema holding the whole metadata."""
    dsn = _database_url()
    schema_name = f"deployments_test_{uuid.uuid4().hex[:12]}"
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
async def session(factory: async_sessionmaker[AsyncSession]) -> AsyncIterator[AsyncSession]:
    """Yield one request-scoped session."""
    async with factory() as scoped:
        yield scoped


@pytest.fixture(autouse=True)
def _clean_module_state(
    monkeypatch: pytest.MonkeyPatch, factory: async_sessionmaker[AsyncSession]
) -> Iterator[None]:
    """Point the task's own session at the test schema and clear module state."""
    deployments.reset_deployments_state()
    realtime.reset_hub()

    @asynccontextmanager
    async def _scope() -> AsyncIterator[AsyncSession]:
        async with factory() as scoped:
            try:
                yield scoped
                await scoped.commit()
            except BaseException:
                await scoped.rollback()
                raise

    monkeypatch.setattr(deployments, "session_scope", lambda: _scope())
    yield
    deployments.reset_deployments_state()
    realtime.reset_hub()


@pytest.fixture
def fake_registry(monkeypatch: pytest.MonkeyPatch) -> _FakeRegistry:
    fake = _FakeRegistry()
    monkeypatch.setattr(deployments, "registry", fake)
    return fake


async def _seed(session: AsyncSession) -> tuple[User, Host, DeploymentTarget]:
    """Insert the operator, the host and its deployment target the tests act through."""
    user = User(email="operator@fleetview.local", role="operator", password_hash="stub")
    host = Host(name="web-1")
    session.add_all([user, host])
    await session.flush()
    target = DeploymentTarget(
        host_id=host.id,
        repo_path="/srv/app",
        remote="origin",
        branch="main",
        service_kind="compose",
        service_name="app",
        compose_file="/srv/app/docker-compose.yml",
    )
    session.add(target)
    await session.flush()
    return user, host, target


async def _deployments(session: AsyncSession) -> list[Deployment]:
    result = await session.execute(select(Deployment).order_by(Deployment.id))
    return list(result.scalars())


async def _audits(session: AsyncSession) -> list[HostAction]:
    result = await session.execute(
        select(HostAction)
        .where(HostAction.action.in_(("deploy.run", "deploy.rollback")))
        .order_by(HostAction.id)
    )
    return list(result.scalars())


# --------------------------------------------------------------------------- tests


async def test_a_deploy_then_a_rollback_records_both_orders_and_rewrites_neither(
    session: AsyncSession,
    factory: async_sessionmaker[AsyncSession],
    fake_registry: _FakeRegistry,
) -> None:
    """Plan 0.4.8 #7: commit 1 lands commit 2, the rollback lands commit 1 again."""
    user, host, target = await _seed(session)
    await session.commit()
    fake_registry.connected.add(host.id)

    fake_registry.stream = _FakeStream(
        _stream_data({"line": "fetch origin"}),
        _stream_data({"line": "reset --hard"}),
        _result_frame("succeeded", from_sha=COMMIT_ONE, to_sha=COMMIT_TWO),
    )
    accepted = await deployments.start_deploy(
        session, host, target, COMMIT_TWO, user, REQUEST_ID, now=NOW
    )
    await _drain_tasks()

    async with factory() as check:
        deployed = await check.get(Deployment, accepted.deployment_id)
        assert deployed is not None
        assert deployed.status == "succeeded"
        assert (deployed.from_sha, deployed.to_sha) == (COMMIT_ONE, COMMIT_TWO)
        assert deployed.output_excerpt == "fetch origin\nreset --hard"
        assert deployed.finished_at is not None

        fake_registry.stream = _FakeStream(
            _result_frame("succeeded", from_sha=COMMIT_TWO, to_sha=COMMIT_ONE)
        )
        response = await deployments.rollback(check, deployed, user, SECOND_REQUEST_ID, now=NOW)
        await _drain_tasks()

    async with factory() as check:
        rolled_back = await check.get(Deployment, response.deployment_id)
        assert rolled_back is not None
        assert rolled_back.kind == "rollback"
        assert (rolled_back.from_sha, rolled_back.to_sha) == (COMMIT_TWO, COMMIT_ONE)
        assert rolled_back.status == "succeeded"

        original = await check.get(Deployment, accepted.deployment_id)
        assert original is not None
        # The reversed row keeps its own record: succeeded, with its own shas.
        assert original.status == "succeeded"
        assert (original.from_sha, original.to_sha) == (COMMIT_ONE, COMMIT_TWO)
        assert original.output_excerpt == "fetch origin\nreset --hard"

        rows = await _deployments(check)
        assert [(row.kind, row.from_sha, row.to_sha) for row in rows] == [
            ("deploy", COMMIT_ONE, COMMIT_TWO),
            ("rollback", COMMIT_TWO, COMMIT_ONE),
        ]


async def test_a_repeated_request_id_creates_one_row_and_sends_one_frame(
    session: AsyncSession,
    factory: async_sessionmaker[AsyncSession],
    fake_registry: _FakeRegistry,
) -> None:
    user, host, target = await _seed(session)
    await session.commit()
    fake_registry.connected.add(host.id)
    fake_registry.stream = _FakeStream(
        _result_frame("succeeded", from_sha=COMMIT_ONE, to_sha=COMMIT_TWO)
    )

    first = await deployments.start_deploy(session, host, target, None, user, REQUEST_ID, now=NOW)
    await _drain_tasks()
    await session.commit()

    second = await deployments.start_deploy(session, host, target, None, user, REQUEST_ID, now=NOW)
    await _drain_tasks()

    assert (second.deployment_id, second.status) == (first.deployment_id, "succeeded")
    assert len(fake_registry.streams_opened) == 1
    async with factory() as check:
        assert len(await _deployments(check)) == 1
        assert len(await _audits(check)) == 1
        result = await check.execute(select(JobRun))
        runs = list(result.scalars())
        assert [(run.job, run.run_key, run.result) for run in runs] == [
            (deployments.JOB_NAME, REQUEST_ID, str(first.deployment_id))
        ]


async def test_an_offline_host_leaves_a_failed_row_that_survives_the_503(
    session: AsyncSession,
    factory: async_sessionmaker[AsyncSession],
    fake_registry: _FakeRegistry,
) -> None:
    """The row has to be committed: the router rolls the request's transaction back."""
    user, host, target = await _seed(session)
    await session.commit()

    with pytest.raises(AppError) as refused:
        await deployments.start_deploy(session, host, target, None, user, REQUEST_ID, now=NOW)
    assert refused.value.code is ErrorCode.agent_offline
    # get_session rolls back on an exception exactly like this.
    await session.rollback()

    async with factory() as check:
        rows = await _deployments(check)
        assert [(row.status, row.output_excerpt, row.to_sha) for row in rows] == [
            ("failed", "agent offline", None)
        ]
        audits = await _audits(check)
        assert [(audit.action, audit.result, audit.error) for audit in audits] == [
            ("deploy.run", "denied", "agent_offline")
        ]
        result = await check.execute(select(JobRun))
        assert list(result.scalars()) == []
    assert fake_registry.streams_opened == []


async def test_a_denied_refusal_writes_exactly_one_audit_row_with_no_payload(
    session: AsyncSession,
    factory: async_sessionmaker[AsyncSession],
    fake_registry: _FakeRegistry,
) -> None:
    user, host, target = await _seed(session)
    await session.commit()
    fake_registry.connected.add(host.id)

    with pytest.raises(AppError) as refused:
        await deployments.start_deploy(
            session, host, target, "HEAD; rm -rf /", user, REQUEST_ID, now=NOW
        )
    assert refused.value.code is ErrorCode.validation_error

    async with factory() as check:
        audits = await _audits(check)
        assert len(audits) == 1
        row = audits[0]
        assert (row.result, row.error, row.duration_ms) == ("denied", "invalid_revision", 0)
        assert row.args_digest != ""
        assert "target_id=" in row.args_summary
        assert "/srv/app" not in row.args_summary
        assert "origin" not in row.args_summary
        assert fake_registry.streams_opened == []
        assert await _deployments(check) == []


async def test_a_second_deploy_starts_from_the_first_ones_commit(
    session: AsyncSession,
    factory: async_sessionmaker[AsyncSession],
    fake_registry: _FakeRegistry,
) -> None:
    user, host, target = await _seed(session)
    await session.commit()
    fake_registry.connected.add(host.id)

    fake_registry.stream = _FakeStream(
        _result_frame("succeeded", from_sha=COMMIT_ONE, to_sha=COMMIT_TWO)
    )
    await deployments.start_deploy(session, host, target, COMMIT_TWO, user, REQUEST_ID, now=NOW)
    await _drain_tasks()
    await session.commit()

    assert await deployments.rollback_target(session, host.id, target.id) == COMMIT_TWO

    fake_registry.stream = _FakeStream(
        _result_frame("succeeded", from_sha=COMMIT_TWO, to_sha=COMMIT_THREE)
    )
    second = await deployments.start_deploy(
        session, host, target, COMMIT_THREE, user, SECOND_REQUEST_ID, now=NOW
    )
    # Read back through a fresh session so the row is what the database holds.
    await _drain_tasks()
    async with factory() as check:
        row = await check.get(Deployment, second.deployment_id)
        assert row is not None
        assert (row.from_sha, row.to_sha) == (COMMIT_TWO, COMMIT_THREE)
        assert await deployments.rollback_target(check, host.id, target.id) == COMMIT_THREE


async def test_a_failed_restart_leaves_the_previous_commit_as_the_rollback_target(
    session: AsyncSession,
    factory: async_sessionmaker[AsyncSession],
    fake_registry: _FakeRegistry,
) -> None:
    user, host, target = await _seed(session)
    await session.commit()
    fake_registry.connected.add(host.id)

    fake_registry.stream = _FakeStream(
        _result_frame("succeeded", from_sha=COMMIT_ONE, to_sha=COMMIT_TWO)
    )
    await deployments.start_deploy(session, host, target, COMMIT_TWO, user, REQUEST_ID, now=NOW)
    await _drain_tasks()
    await session.commit()

    fake_registry.stream = _FakeStream(
        _result_frame(
            "failed",
            from_sha=COMMIT_TWO,
            to_sha=COMMIT_THREE,
            error="docker compose up -d --no-deps app failed: exit status 1",
        )
    )
    failed = await deployments.start_deploy(
        session,
        host,
        target,
        COMMIT_THREE,
        user,
        SECOND_REQUEST_ID,
        now=datetime(2026, 5, 4, 10, 20, tzinfo=UTC),
    )
    await _drain_tasks()

    async with factory() as check:
        row = await check.get(Deployment, failed.deployment_id)
        assert row is not None
        assert row.status == "failed"
        # Never nulled: the commit it started from is where a rollback goes back to.
        assert row.from_sha == COMMIT_TWO
        assert row.to_sha == COMMIT_THREE
        assert row.output_excerpt is not None
        assert "failed: exit status 1" in row.output_excerpt
        # The last *successful* run is what a rollback of this target would use.
        assert await deployments.rollback_target(check, host.id, target.id) == COMMIT_TWO

        audits = await _audits(check)
        assert [(audit.result) for audit in audits] == ["ok", "error"]
        assert audits[1].duration_ms is not None
        assert audits[1].error is not None and "failed: exit status 1" in audits[1].error


async def test_rollback_target_reads_the_latest_successful_run_and_none_when_there_is_one(
    session: AsyncSession, factory: async_sessionmaker[AsyncSession]
) -> None:
    """Three deployments, the newest of them a failure: the answer is the second."""
    _, host, target = await _seed(session)
    await session.flush()
    rows = [
        Deployment(
            host_id=host.id,
            target_id=target.id,
            kind="deploy",
            from_sha=COMMIT_ONE,
            to_sha=COMMIT_TWO,
            status="succeeded",
            started_at=NOW,
            finished_at=NOW,
        ),
        Deployment(
            host_id=host.id,
            target_id=target.id,
            kind="deploy",
            from_sha=COMMIT_TWO,
            to_sha=COMMIT_THREE,
            status="succeeded",
            started_at=NOW + timedelta(minutes=5),
            finished_at=NOW + timedelta(minutes=5),
        ),
        Deployment(
            host_id=host.id,
            target_id=target.id,
            kind="deploy",
            from_sha=COMMIT_THREE,
            to_sha=COMMIT_TWO,
            status="failed",
            started_at=NOW + timedelta(minutes=10),
            finished_at=NOW + timedelta(minutes=10),
        ),
    ]
    session.add_all(rows)
    await session.commit()
    assert await deployments.rollback_target(session, host.id, target.id) == COMMIT_THREE

    other = DeploymentTarget(
        host_id=host.id,
        repo_path="/srv/other",
        remote="origin",
        branch="main",
        service_kind="systemd",
        service_name="other.service",
        compose_file=None,
    )
    session.add(other)
    await session.commit()
    assert await deployments.rollback_target(session, host.id, other.id) is None


async def test_list_deployments_pages_newest_first_and_filters(
    session: AsyncSession, factory: async_sessionmaker[AsyncSession]
) -> None:
    _, host, target = await _seed(session)
    await session.flush()
    older = Deployment(
        host_id=host.id,
        target_id=target.id,
        kind="deploy",
        from_sha=COMMIT_ONE,
        to_sha=COMMIT_TWO,
        status="succeeded",
        started_at=NOW,
        finished_at=NOW,
        output_excerpt="first",
    )
    newer = Deployment(
        host_id=host.id,
        target_id=target.id,
        kind="rollback",
        from_sha=COMMIT_TWO,
        to_sha=COMMIT_ONE,
        status="failed",
        started_at=NOW + timedelta(minutes=1),
        finished_at=NOW + timedelta(minutes=1),
        output_excerpt="second",
    )
    session.add_all([older, newer])
    await session.commit()

    every = await deployments.list_deployments(session, host_id=host.id)
    assert [item.id for item in every] == [newer.id, older.id]
    assert [item.status for item in every] == ["failed", "succeeded"]
    assert every[0].output_excerpt == "second"

    only_failed = await deployments.list_deployments(session, status="failed")
    assert [item.id for item in only_failed] == [newer.id]

    window = await deployments.list_deployments(
        session, start=NOW + timedelta(seconds=30), stop=NOW + timedelta(minutes=30)
    )
    assert [item.id for item in window] == [newer.id]

    limited = await deployments.list_deployments(session, limit=1)
    assert [item.id for item in limited] == [newer.id]

    assert await deployments.list_deployments(session, host_id="01JQ8Z6T9K4M2X5V7B1C3D5E7Z") == []


async def test_cancel_all_closes_the_rows_of_the_runs_it_cancels(
    session: AsyncSession,
    factory: async_sessionmaker[AsyncSession],
    fake_registry: _FakeRegistry,
) -> None:
    user, host, target = await _seed(session)
    await session.commit()
    fake_registry.connected.add(host.id)
    stream = _FakeStream()
    stream.blocks = True
    fake_registry.stream = stream

    accepted = await deployments.start_deploy(
        session, host, target, None, user, REQUEST_ID, now=NOW
    )
    await _wait_for_stream(fake_registry)

    assert await deployments.cancel_all() == 1

    async with factory() as check:
        row = await check.get(Deployment, accepted.deployment_id)
        assert row is not None
        assert row.status == "failed"
        assert row.finished_at is not None
        assert row.output_excerpt is not None
        assert row.output_excerpt.endswith("cancelled on shutdown")
        audits = await _audits(check)
        assert [audit.result for audit in audits] == ["error"]
        assert audits[0].duration_ms is not None
        assert audits[0].error == "deployment cancelled on shutdown"


async def test_stream_replays_a_finished_deployment_from_the_database(
    session: AsyncSession, factory: async_sessionmaker[AsyncSession]
) -> None:
    _, host, target = await _seed(session)
    row = Deployment(
        host_id=host.id,
        target_id=target.id,
        kind="deploy",
        from_sha=COMMIT_ONE,
        to_sha=COMMIT_TWO,
        status="succeeded",
        started_at=NOW,
        finished_at=NOW,
        output_excerpt="fetch origin\nreset --hard",
    )
    session.add(row)
    await session.commit()

    frames = [frame async for frame in deployments.stream(session, int(row.id), now=NOW)]

    assert [frame.type for frame in frames] == ["output", "output", "status"]
    assert [frame.line for frame in frames[:2]] == ["fetch origin", "reset --hard"]
    assert [frame.stream for frame in frames[:2]] == ["stdout", "stdout"]
    assert (frames[2].status, frames[2].to_sha) == ("succeeded", COMMIT_TWO)
    async with factory() as check:
        stored = await check.get(Deployment, int(row.id))
        assert stored is not None
        assert stored.status == "succeeded"
