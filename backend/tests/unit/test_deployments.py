"""Unit tests for the deployment service in ``app.services.deployments``.

The module turns an operator's deploy or rollback request into one typed frame on a
host's control channel and streams the agent's answer back (plan 0.4.3, plan 0.7.1).
This suite pins that contract without a database, a network or a socket:

* a deploy sends exactly one ``deploy.run`` frame whose payload is a target id, a
  validated revision and a request id — no repository path, no unit, no compose file
  and nothing a shell could read;
* the deployment row is recorded ``running`` with the previous commit as its
  ``from_sha``, the audit row is opened and completed with the run's outcome and
  duration, and a repeat of the same request id answers the existing deployment
  without sending a second frame;
* a branch-shaped ref and a 40-hex sha are accepted, a shell-shaped ref is refused
  with ``validation_error`` before any frame exists and audited as ``denied``;
* a target belonging to another host is ``not_found``, an offline agent is
  ``agent_offline`` plus a ``failed`` row that says why, and a failed restart leaves
  the previous commit in place as the rollback target;
* a rollback is a new row with the shas reversed and the deployment it reverses
  untouched;
* the output excerpt keeps the tail of a long run and never exceeds 8 192 characters,
  and ``stream()`` replays a finished run's excerpt plus one terminal status frame,
  replays a subscriber attaching mid-run the bounded tail of the lines the run printed
  before it attached (including lines printed before any subscriber existed), relays a
  live run's lines, and counts the frames a slow reader lost;
* ``cancel_all()`` cancels a running task and records the shutdown marker.

The session is a fake that records the rows and the ``UPDATE`` statements it is
given, and the agent registry is a fake that records every frame it was handed, so
"no frame was sent" is an assertion about a list.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager, suppress
from datetime import UTC, datetime
from typing import Any

import pytest
from sqlalchemy.dialects import postgresql
from sqlalchemy.exc import IntegrityError

from app.agent_hub.protocol import Frame, FrameType
from app.db.models import (
    Deployment,
    DeploymentTarget,
    Host,
    HostAction,
    JobRun,
    User,
)
from app.schemas.common import AppError, ErrorCode
from app.schemas.deployments import DeploymentStreamFrame
from app.services import deployments, realtime

NOW = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
HOST_ID = "01JQ8Z6T9K4M2X5V7B1C3D5E7F"
OTHER_HOST_ID = "01JQ8Z6T9K4M2X5V7B1C3D5E7G"
REQUEST_ID = "01JQ8Z6T9K4M2X5V7B1C3D5E7H"
SECOND_REQUEST_ID = "01JQ8Z6T9K4M2X5V7B1C3D5E7J"
SHA_ONE = "1" * 40
SHA_TWO = "2" * 40
SHA_THREE = "3" * 40
TARGET_ID = 7
OTHER_TARGET_ID = 8


# ------------------------------------------------------------------------------- fakes


class _Result:
    """The slice of ``Result`` the service reads: one scalar or a row list."""

    def __init__(self, *, scalar: Any = None, rows: list[Any] | None = None) -> None:
        self._scalar = scalar
        self._rows = list(rows or [])

    def scalar_one_or_none(self) -> Any:
        return self._scalar

    def scalars(self) -> list[Any]:
        return list(self._rows)


class _Nested:
    """A savepoint that undoes the rows added inside it when a statement fails."""

    def __init__(self, session: _FakeSession) -> None:
        self._session = session
        self._runs: int = 0

    async def __aenter__(self) -> _FakeSession:
        self._session.in_savepoint = True
        self._runs = len(self._session.store.job_runs)
        return self._session

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> bool:
        self._session.in_savepoint = False
        if exc_type is not None:
            del self._session.store.job_runs[self._runs :]
        return False


class _Store:
    """What a real database would hold between the request's and the task's sessions."""

    def __init__(self) -> None:
        self.deployments: dict[int, Deployment] = {}
        self.job_runs: list[JobRun] = []
        self.audit_rows: list[HostAction] = []
        self.updates: list[str] = []
        self.commits = 0
        self._next_id = 0

    def next_id(self) -> int:
        self._next_id += 1
        return self._next_id


class _FakeSession:
    """A session that stamps ids, honours the run-key constraint and records updates."""

    def __init__(self, store: _Store) -> None:
        self.store = store
        self.in_savepoint = False
        # Scripted answers of the SELECT shapes the service issues. A queue of job-run
        # answers is popped first, so a test can make two lookups answer differently.
        self.job_run_answers: list[Any] = []
        self.job_run_answer: Any = None
        self.to_sha_answer: str | None = None
        self.deployment_rows: list[Deployment] = []
        # When set, the job_runs insert fails the way a concurrent duplicate's does.
        self.run_key_taken = False
        self.statements: list[str] = []

    def add(self, row: Any) -> None:
        if isinstance(row, Deployment):
            row.id = self.store.next_id()
            self.store.deployments[int(row.id)] = row
        elif isinstance(row, JobRun):
            row.id = self.store.next_id()
            self.store.job_runs.append(row)
        elif isinstance(row, HostAction):
            row.id = self.store.next_id()
            self.store.audit_rows.append(row)
        else:  # pragma: no cover - the service adds no other model
            row.id = self.store.next_id()

    async def flush(self) -> None:
        if self.in_savepoint and self.run_key_taken:
            raise IntegrityError("INSERT INTO job_runs", {}, Exception("duplicate key"))

    async def commit(self) -> None:
        self.store.commits += 1

    async def close(self) -> None:
        """Release the connection a real session hands back to the pool.

        ``stream()`` closes the session right after its one row read so a subscriber
        waiting on a live run pins no pooled connection; the fake has no connection to
        release and, unlike a commit, closing records nothing in the store.
        """

    async def get(self, model: Any, ident: Any) -> Any:
        if model is Deployment:
            return self.store.deployments.get(int(ident))
        return None  # pragma: no cover - the service gets no other model

    async def execute(self, statement: Any) -> _Result:
        sql = " ".join(str(statement).split())
        self.statements.append(sql)
        if sql.startswith("SELECT job_runs."):
            if self.job_run_answers:
                return _Result(scalar=self.job_run_answers.pop(0))
            return _Result(scalar=self.job_run_answer)
        if sql.startswith("SELECT deployments.to_sha"):
            return _Result(scalar=self.to_sha_answer)
        if sql.startswith("SELECT deployments."):
            return _Result(rows=self.deployment_rows)
        self.store.updates.append(_literal(sql, statement))
        return _Result()

    def begin_nested(self) -> _Nested:
        return _Nested(self)


def _literal(sql: str, statement: Any) -> str:
    """Render a statement with its binds inlined, for assertions on what was written."""
    compiled = statement.compile(
        dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}
    )
    return " ".join(str(compiled).split())


class _Pause:
    """A mid-stream pause the test releases when it has set the state it wants.

    A preloaded ``_FakeStream`` hands its frames out without suspending, so the run
    would drain it in one step. A pause is the deterministic point where the run stops
    still — after the frames before it were published and before those after it are —
    so a test can attach a subscriber and check what was replayed.
    """

    def __init__(self) -> None:
        self._open = asyncio.Event()

    async def wait(self) -> None:
        await self._open.wait()

    def release(self) -> None:
        self._open.set()


class _FakeStream:
    """One stream handle: a scripted sequence of frames and a record of closes."""

    def __init__(self, *items: Any) -> None:
        self.items: list[Any] = list(items)
        self.closes: list[bool] = []
        self.blocks = False

    async def recv(self) -> Frame | None:
        if self.blocks:
            await asyncio.Event().wait()
        while True:
            if not self.items:
                return None
            item = self.items.pop(0)
            if isinstance(item, _Pause):
                await item.wait()
                continue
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


class _FakeHub:
    """Records the deployment ids the service marks known on the realtime hub."""

    def __init__(self) -> None:
        self.known: list[Any] = []

    def mark_deployment_known(self, deployment_id: Any) -> None:
        self.known.append(deployment_id)


class _Clock:
    """A monotonic clock a test reads and advances by hand."""

    def __init__(self) -> None:
        self.reading = 0.0

    def __call__(self) -> float:
        return self.reading

    def advance(self, seconds: float) -> None:
        self.reading += seconds


# ----------------------------------------------------------------------------- helpers


def _stream_data(payload: dict[str, Any], *, seq: int = 1) -> Frame:
    """A ``stream.data`` frame carrying ``payload``."""
    return Frame(type=FrameType.STREAM_DATA, stream_id="stream-1", seq=seq, payload=payload)


def _result_frame(
    status: str,
    *,
    from_sha: str | None = None,
    to_sha: str | None = None,
    error: str | None = None,
) -> Frame:
    """The agent's terminal frame for a deployment."""
    payload: dict[str, Any] = {"status": status}
    if from_sha is not None:
        payload["from_sha"] = from_sha
    if to_sha is not None:
        payload["to_sha"] = to_sha
    if error is not None:
        payload["error"] = error
    return _stream_data(payload)


async def _wait_for_stream(fake_registry: _FakeRegistry) -> None:
    """Wait until the execution task has opened its stream on the host's channel."""
    for _ in range(1_000):
        if fake_registry.streams_opened:
            return
        await asyncio.sleep(0)
    raise AssertionError("the deployment task never opened its stream")


async def _drain_tasks() -> None:
    """Let the execution task run to completion."""
    for _ in range(1_000):
        if not deployments.running_deployments():
            return
        await asyncio.sleep(0)
    raise AssertionError("the deployment task never finished")


def _drain(queue: asyncio.Queue[Any]) -> list[Any]:
    """Return every frame queued on one broadcast subscriber."""
    frames: list[Any] = []
    while not queue.empty():
        frames.append(queue.get_nowait())
    return frames


async def _wait_for_subscriber(deployment_id: int) -> None:
    """Wait until a ``stream()`` generator has attached to the broadcast."""
    for _ in range(1_000):
        channel = deployments._channels.get(deployment_id)
        if channel is not None and channel.subscriber_count:
            return
        await asyncio.sleep(0)
    raise AssertionError("stream() never attached to the broadcast")


async def _wait_for_published(deployment_id: int, line: str) -> None:
    """Wait until the run's broadcast holds ``line`` as the last line it has printed."""
    for _ in range(1_000):
        channel = deployments._channels.get(deployment_id)
        text = None if channel is None else channel.excerpt_text()
        if text is not None and text.split("\n")[-1] == line:
            return
        await asyncio.sleep(0)
    raise AssertionError("the run never published its output to the broadcast")


async def _collect(stream: AsyncIterator[Any]) -> list[Any]:
    """Consume an async iterator into a list."""
    return [frame async for frame in stream]


# --------------------------------------------------------------------------- fixtures


@pytest.fixture(autouse=True)
def _clean_module_state() -> Iterator[None]:
    """The task table, the broadcasts and the realtime hub are module state."""
    deployments.reset_deployments_state()
    realtime.reset_hub()
    yield
    deployments.reset_deployments_state()
    realtime.reset_hub()


@pytest.fixture
def monotonic(monkeypatch: pytest.MonkeyPatch) -> _Clock:
    """Drive the monotonic clock durations are measured on, so they are exact."""
    clock = _Clock()
    monkeypatch.setattr(deployments, "_monotonic", clock)
    return clock


@pytest.fixture
def store() -> _Store:
    return _Store()


@pytest.fixture
def fake_session(monkeypatch: pytest.MonkeyPatch, store: _Store) -> _FakeSession:
    """One session for the request and one for the task, over the same store."""
    session = _FakeSession(store)

    @asynccontextmanager
    async def _scope() -> AsyncIterator[_FakeSession]:
        scoped = _FakeSession(store)
        yield scoped
        await scoped.commit()

    monkeypatch.setattr(deployments, "session_scope", lambda: _scope())
    return session


@pytest.fixture
def fake_registry(monkeypatch: pytest.MonkeyPatch) -> _FakeRegistry:
    fake = _FakeRegistry()
    monkeypatch.setattr(deployments, "registry", fake)
    return fake


@pytest.fixture
def fake_hub(monkeypatch: pytest.MonkeyPatch) -> _FakeHub:
    """Record what the service marks known on the real hub, leaving publish working."""
    hub = _FakeHub()
    monkeypatch.setattr(realtime.hub, "mark_deployment_known", hub.mark_deployment_known)
    return hub


@pytest.fixture
def published(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, str, dict[str, Any]]]:
    """Record every ``realtime.publish`` call the service makes."""
    calls: list[tuple[str, str, dict[str, Any]]] = []

    def _record(topic: str, type_: str, data: Any, *, now: datetime | None = None) -> int:
        del now
        calls.append((topic, type_, dict(data)))
        return 0

    monkeypatch.setattr(realtime, "publish", _record)
    return calls


@pytest.fixture
def host() -> Host:
    return Host(id=HOST_ID, name="web-1")


@pytest.fixture
def other_host() -> Host:
    return Host(id=OTHER_HOST_ID, name="web-2")


@pytest.fixture
def actor() -> User:
    return User(id=1, email="operator@fleetview.local", role="operator", password_hash="stub")


@pytest.fixture
def target() -> DeploymentTarget:
    return DeploymentTarget(
        id=TARGET_ID,
        host_id=HOST_ID,
        repo_path="/srv/app",
        remote="origin",
        branch="main",
        service_kind="systemd",
        service_name="fleetview-app.service",
        compose_file=None,
    )


def _deployment_row(
    *,
    ident: int = 1,
    host_id: str = HOST_ID,
    target_id: int = TARGET_ID,
    kind: str = "deploy",
    status: str = "running",
    from_sha: str | None = None,
    to_sha: str | None = None,
    excerpt: str | None = None,
    started_at: datetime = NOW,
    finished_at: datetime | None = None,
) -> Deployment:
    """Build a deployment row that a SELECT or a ``get`` returns."""
    row = Deployment(
        host_id=host_id,
        target_id=target_id,
        requested_by=1,
        kind=kind,
        from_sha=from_sha,
        to_sha=to_sha,
        status=status,
        started_at=started_at,
        finished_at=finished_at,
        output_excerpt=excerpt,
    )
    row.id = ident
    return row


def _blocking_stream() -> _FakeStream:
    """A stream whose ``recv`` never answers, so the run stays in flight."""
    stream = _FakeStream()
    stream.blocks = True
    return stream


def _hold_runner(deployment_id: int) -> asyncio.Task[None]:
    """Put a task in the module's table so ``stream()`` sees a live run."""
    stop = asyncio.Event()

    async def _run() -> None:
        await stop.wait()

    task = asyncio.create_task(_run(), name=f"deployment-{deployment_id}")
    deployments._tasks[deployment_id] = task
    return task


async def _release_runner(deployment_id: int, task: asyncio.Task[None]) -> None:
    deployments._tasks.pop(deployment_id, None)
    task.cancel()
    with suppress(asyncio.CancelledError):
        await task


# ------------------------------------------------------------------------- the frame


async def test_start_deploy_sends_one_deploy_run_frame_carrying_ids_only(
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    fake_hub: _FakeHub,
    host: Host,
    target: DeploymentTarget,
    actor: User,
) -> None:
    """The whole of what a deploy asks of a host: a target id, a ref and a request id."""
    fake_registry.connected.add(HOST_ID)
    fake_registry.stream = _blocking_stream()

    accepted = await deployments.start_deploy(
        fake_session, host, target, SHA_TWO, actor, REQUEST_ID, now=NOW
    )
    await _wait_for_stream(fake_registry)

    assert accepted.status == "running"
    assert fake_registry.stream_ops == ["deploy.run"]
    sent_host, frame = fake_registry.streams_opened[0]
    assert sent_host == HOST_ID
    assert frame.type is FrameType.STREAM_OPEN
    assert frame.payload == {
        "op": "deploy.run",
        "target_id": TARGET_ID,
        "revision": SHA_TWO,
        "request_id": REQUEST_ID,
    }
    encoded = json.dumps(frame.to_dict())
    for forbidden in ("repo_path", "service_name", "compose_file", "/srv/app", "systemctl", ";"):
        assert forbidden not in encoded
    await deployments.cancel_all()


async def test_a_branch_head_deploy_sends_no_revision(
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    host: Host,
    target: DeploymentTarget,
    actor: User,
) -> None:
    """``ref=None`` is the dashboard's one-click deploy: the target's branch head."""
    fake_registry.connected.add(HOST_ID)
    fake_registry.stream = _blocking_stream()

    await deployments.start_deploy(fake_session, host, target, None, actor, REQUEST_ID, now=NOW)
    await _wait_for_stream(fake_registry)

    frame = fake_registry.streams_opened[0][1]
    assert frame.payload["revision"] is None
    # The audit row names the branch the run will land on instead of an empty value.
    assert "revision=main" in fake_session.store.audit_rows[0].args_summary
    await deployments.cancel_all()


# ----------------------------------------------------------------- recorded rows


async def test_start_deploy_records_a_running_row_an_open_audit_row_and_a_run_key(
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    fake_hub: _FakeHub,
    published: list[tuple[str, str, dict[str, Any]]],
    host: Host,
    target: DeploymentTarget,
    actor: User,
    store: _Store,
) -> None:
    fake_registry.connected.add(HOST_ID)
    fake_registry.stream = _blocking_stream()

    accepted = await deployments.start_deploy(
        fake_session, host, target, SHA_TWO, actor, REQUEST_ID, now=NOW
    )

    row = store.deployments[accepted.deployment_id]
    assert (row.status, row.kind) == ("running", "deploy")
    assert (row.host_id, row.target_id, row.requested_by) == (HOST_ID, TARGET_ID, actor.id)
    assert row.from_sha is None and row.to_sha is None
    assert row.started_at == NOW and row.finished_at is None
    assert row.output_excerpt is None

    [run] = store.job_runs
    assert (run.job, run.run_key, run.result) == (
        deployments.JOB_NAME,
        REQUEST_ID,
        str(accepted.deployment_id),
    )

    [audit] = store.audit_rows
    assert audit.action == "deploy.run"
    assert audit.result == "ok"
    # Opened, not completed: the duration of a run still in flight is not known yet.
    assert audit.duration_ms is None
    assert (audit.host_id, audit.user_id) == (HOST_ID, actor.id)
    assert len(audit.args_digest) == 64
    assert f"target_id={TARGET_ID}" in audit.args_summary
    assert f"revision={SHA_TWO}" in audit.args_summary
    assert "/srv/app" not in audit.args_summary
    assert "origin" not in audit.args_summary

    assert fake_hub.known == [accepted.deployment_id]
    assert published == [
        (
            f"deploy:{accepted.deployment_id}",
            "deployment.status",
            {
                "deployment_id": accepted.deployment_id,
                "status": "running",
                "host_id": HOST_ID,
                "to_sha": None,
            },
        )
    ]
    assert store.commits == 1
    await deployments.cancel_all()


# ------------------------------------------------------------------- refusals


@pytest.mark.parametrize(
    "ref",
    ["HEAD; rm -rf /", "main`id`", "-evil", "refs/../main", "a b", "0" * 39, "feature//x"],
)
async def test_start_deploy_refuses_a_revision_the_allowlist_rejects(
    ref: str,
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    host: Host,
    target: DeploymentTarget,
    actor: User,
    store: _Store,
) -> None:
    """A shell-shaped or option-shaped ref never becomes a frame, and is audited."""
    fake_registry.connected.add(HOST_ID)

    with pytest.raises(AppError) as refused:
        await deployments.start_deploy(fake_session, host, target, ref, actor, REQUEST_ID, now=NOW)

    assert refused.value.code is ErrorCode.validation_error
    assert fake_registry.streams_opened == []
    assert store.deployments == {}
    assert store.job_runs == []
    [audit] = store.audit_rows
    assert audit.action == "deploy.run"
    assert audit.result == "denied"
    assert audit.error == "invalid_revision"
    assert audit.duration_ms == 0


@pytest.mark.parametrize("ref", [SHA_ONE, "main", "release/1.2.3", "feature_x-2"])
async def test_start_deploy_accepts_a_sha_and_a_branch_name(
    ref: str,
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    host: Host,
    target: DeploymentTarget,
    actor: User,
    store: _Store,
) -> None:
    fake_registry.connected.add(HOST_ID)
    fake_registry.stream = _blocking_stream()

    await deployments.start_deploy(fake_session, host, target, ref, actor, REQUEST_ID, now=NOW)
    await _wait_for_stream(fake_registry)

    frame = fake_registry.streams_opened[0][1]
    assert frame.payload["revision"] == ref
    assert [audit.result for audit in store.audit_rows] == ["ok"]
    await deployments.cancel_all()


async def test_start_deploy_refuses_a_target_belonging_to_another_host(
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    host: Host,
    actor: User,
    store: _Store,
) -> None:
    fake_registry.connected.add(HOST_ID)
    stray = DeploymentTarget(
        id=OTHER_TARGET_ID,
        host_id=OTHER_HOST_ID,
        repo_path="/srv/app",
        remote="origin",
        branch="main",
        service_kind="systemd",
        service_name="app.service",
        compose_file=None,
    )

    with pytest.raises(AppError) as refused:
        await deployments.start_deploy(fake_session, host, stray, None, actor, REQUEST_ID, now=NOW)

    assert refused.value.code is ErrorCode.not_found
    assert fake_registry.streams_opened == []
    assert store.deployments == {}
    [audit] = store.audit_rows
    assert audit.result == "denied"
    assert audit.error == "target_not_on_host"


async def test_start_deploy_refuses_a_request_id_that_is_not_an_id(
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    host: Host,
    target: DeploymentTarget,
    actor: User,
    store: _Store,
) -> None:
    """A free-form key cannot claim a run key or ride into a frame."""
    fake_registry.connected.add(HOST_ID)

    with pytest.raises(AppError) as refused:
        await deployments.start_deploy(
            fake_session, host, target, None, actor, "deploy please", now=NOW
        )

    assert refused.value.code is ErrorCode.validation_error
    assert fake_registry.streams_opened == []
    assert store.job_runs == []
    [audit] = store.audit_rows
    assert audit.result == "denied"
    assert audit.error == "invalid_request"


async def test_an_offline_agent_is_503_with_a_recorded_failed_deployment(
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    host: Host,
    target: DeploymentTarget,
    actor: User,
    store: _Store,
) -> None:
    """Nothing was connected, so nothing ran — and the operator can see that."""
    with pytest.raises(AppError) as refused:
        await deployments.start_deploy(fake_session, host, target, None, actor, REQUEST_ID, now=NOW)

    assert refused.value.code is ErrorCode.agent_offline
    assert refused.value.status_code == 503
    assert fake_registry.streams_opened == []
    [row] = store.deployments.values()
    assert row.status == "failed"
    assert row.output_excerpt == "agent offline"
    assert row.started_at == NOW and row.finished_at == NOW
    assert row.to_sha is None
    # No run key: a retry after the agent reconnects is free to start a real run.
    assert store.job_runs == []
    [audit] = store.audit_rows
    assert audit.result == "denied"
    assert audit.error == "agent_offline"
    assert audit.duration_ms == 0
    # The failed row has to survive the 503 the router raises from this request.
    assert store.commits == 1


# ------------------------------------------------------------------ idempotency


async def test_a_repeated_request_id_returns_the_same_deployment_and_sends_no_frame(
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    host: Host,
    target: DeploymentTarget,
    actor: User,
    store: _Store,
) -> None:
    fake_registry.connected.add(HOST_ID)
    fake_registry.stream = _blocking_stream()
    first = await deployments.start_deploy(
        fake_session, host, target, None, actor, REQUEST_ID, now=NOW
    )
    await _wait_for_stream(fake_registry)

    # The run key the first call recorded is what the retry finds.
    fake_session.job_run_answer = store.job_runs[0]
    second = await deployments.start_deploy(
        fake_session, host, target, None, actor, REQUEST_ID, now=NOW
    )

    assert (second.deployment_id, second.status) == (first.deployment_id, "running")
    assert len(fake_registry.streams_opened) == 1
    assert len(store.deployments) == 1
    assert len(store.audit_rows) == 1
    assert len(store.job_runs) == 1
    await deployments.cancel_all()


async def test_a_retry_of_a_finished_request_reports_the_status_it_ended_with(
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    host: Host,
    target: DeploymentTarget,
    actor: User,
    store: _Store,
) -> None:
    store.deployments[5] = _deployment_row(
        ident=5, status="succeeded", from_sha=SHA_ONE, to_sha=SHA_TWO
    )
    run = JobRun(job=deployments.JOB_NAME, run_key=REQUEST_ID, result="5")
    store.job_runs.append(run)
    fake_session.job_run_answer = run
    fake_registry.connected.add(HOST_ID)

    accepted = await deployments.start_deploy(
        fake_session, host, target, None, actor, REQUEST_ID, now=NOW
    )

    assert (accepted.deployment_id, accepted.status) == (5, "succeeded")
    assert fake_registry.streams_opened == []
    assert store.audit_rows == []


async def test_a_concurrent_duplicate_takes_the_deployment_the_winner_recorded(
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    host: Host,
    target: DeploymentTarget,
    actor: User,
    store: _Store,
) -> None:
    """The second insert fails on the run key and answers the winner's deployment."""
    store.deployments[9] = _deployment_row(ident=9, status="running")
    winner = JobRun(job=deployments.JOB_NAME, run_key=REQUEST_ID, result="9")
    store.job_runs.append(winner)
    # The first lookup misses (the winner had not committed yet), the re-select after
    # the savepoint rolled back finds it.
    fake_session.job_run_answers = [None, winner]
    fake_session.run_key_taken = True
    fake_registry.connected.add(HOST_ID)

    accepted = await deployments.start_deploy(
        fake_session, host, target, None, actor, REQUEST_ID, now=NOW
    )

    assert (accepted.deployment_id, accepted.status) == (9, "running")
    assert fake_registry.streams_opened == []
    assert store.audit_rows == []
    assert len(store.job_runs) == 1


async def test_a_taken_request_id_with_no_deployment_behind_it_is_a_conflict(
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    host: Host,
    target: DeploymentTarget,
    actor: User,
    store: _Store,
) -> None:
    fake_session.run_key_taken = True
    fake_registry.connected.add(HOST_ID)

    with pytest.raises(AppError) as refused:
        await deployments.start_deploy(fake_session, host, target, None, actor, REQUEST_ID, now=NOW)

    assert refused.value.code is ErrorCode.conflict
    assert store.deployments == {}
    assert fake_registry.streams_opened == []


# ------------------------------------------------------------------ execution


async def test_execute_publishes_the_run_and_records_its_outcome(
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    fake_hub: _FakeHub,
    published: list[tuple[str, str, dict[str, Any]]],
    host: Host,
    target: DeploymentTarget,
    actor: User,
    store: _Store,
    monotonic: _Clock,
) -> None:
    fake_registry.connected.add(HOST_ID)
    fake_registry.stream = _FakeStream(
        _stream_data({"line": "fetch origin"}),
        _stream_data({"line": "reset --hard", "stream": "stderr"}),
        _result_frame("succeeded", from_sha=SHA_ONE, to_sha=SHA_TWO),
    )
    monotonic.advance(3.5)

    accepted = await deployments.start_deploy(
        fake_session, host, target, None, actor, REQUEST_ID, now=NOW
    )
    queue = deployments._channel_for(accepted.deployment_id).subscribe()
    monotonic.advance(1.5)
    await _drain_tasks()

    row = store.deployments[accepted.deployment_id]
    assert row.status == "succeeded"
    assert (row.from_sha, row.to_sha) == (SHA_ONE, SHA_TWO)
    assert row.output_excerpt == "fetch origin\nreset --hard"
    assert row.finished_at is not None

    frames = _drain(queue)
    assert [frame.type for frame in frames] == ["output", "output", "status"]
    assert (frames[0].line, frames[0].stream) == ("fetch origin", "stdout")
    assert (frames[1].line, frames[1].stream) == ("reset --hard", "stderr")
    assert (frames[2].status, frames[2].to_sha) == ("succeeded", SHA_TWO)

    terminal = published[-1]
    assert terminal[0] == f"deploy:{accepted.deployment_id}"
    assert terminal[1] == "deployment.status"
    assert terminal[2]["status"] == "succeeded"
    assert terminal[2]["to_sha"] == SHA_TWO
    # The hub carries only the eight envelope types plan 0.4.5 fixes: the two output
    # lines publish nothing, so the run's start and end are all that reached it.
    assert [call[1] for call in published] == ["deployment.status", "deployment.status"]

    audits = [sql for sql in store.updates if sql.startswith("UPDATE host_actions")]
    assert len(audits) == 1
    assert "result='ok'" in audits[0]
    assert "duration_ms=1500" in audits[0]
    runs = [sql for sql in store.updates if sql.startswith("UPDATE job_runs")]
    assert len(runs) == 1
    assert runs[0].startswith("UPDATE job_runs SET finished_at=")
    # The agent already ended the stream, so aclose has nothing to tell it.
    assert fake_registry.stream.closes == [True]
    assert deployments.running_deployments() == []


async def test_a_failed_restart_keeps_the_previous_commit_as_the_rollback_target(
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    host: Host,
    target: DeploymentTarget,
    actor: User,
    store: _Store,
) -> None:
    fake_registry.connected.add(HOST_ID)
    fake_registry.stream = _FakeStream(
        _stream_data({"line": "fetch origin"}),
        _result_frame(
            "failed",
            from_sha=SHA_ONE,
            to_sha=SHA_TWO,
            error="systemctl restart failed: unit not found",
        ),
    )

    accepted = await deployments.start_deploy(
        fake_session, host, target, SHA_TWO, actor, REQUEST_ID, now=NOW
    )
    await _drain_tasks()

    row = store.deployments[accepted.deployment_id]
    assert row.status == "failed"
    # Never nulled: the commit the host was on before this run is what a rollback
    # goes back to (plan 0.4.8).
    assert row.from_sha == SHA_ONE
    assert row.to_sha == SHA_TWO
    assert row.output_excerpt is not None
    assert "systemctl restart failed" in row.output_excerpt
    audits = [sql for sql in store.updates if sql.startswith("UPDATE host_actions")]
    assert "result='error'" in audits[0]
    assert "systemctl restart failed" in audits[0]


async def test_a_failure_with_no_reason_says_the_deployment_failed(
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    host: Host,
    target: DeploymentTarget,
    actor: User,
    store: _Store,
) -> None:
    fake_registry.connected.add(HOST_ID)
    fake_registry.stream = _FakeStream(_result_frame("failed", from_sha=SHA_ONE))

    accepted = await deployments.start_deploy(
        fake_session, host, target, None, actor, REQUEST_ID, now=NOW
    )
    await _drain_tasks()

    row = store.deployments[accepted.deployment_id]
    assert row.status == "failed"
    assert row.from_sha == SHA_ONE
    assert row.output_excerpt == deployments._FAILED_RULE


async def test_a_malformed_commit_sha_fails_the_deployment(
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    host: Host,
    target: DeploymentTarget,
    actor: User,
    store: _Store,
) -> None:
    fake_registry.connected.add(HOST_ID)
    fake_registry.stream = _FakeStream(
        _result_frame("succeeded", from_sha="not-a-sha", to_sha=SHA_TWO)
    )

    accepted = await deployments.start_deploy(
        fake_session, host, target, None, actor, REQUEST_ID, now=NOW
    )
    await _drain_tasks()

    row = store.deployments[accepted.deployment_id]
    assert row.status == "failed"
    assert row.from_sha is None
    assert row.to_sha == SHA_TWO
    assert row.output_excerpt == deployments._MALFORMED_SHA_RULE


async def test_a_stream_that_ends_without_a_result_fails_the_deployment(
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    host: Host,
    target: DeploymentTarget,
    actor: User,
    store: _Store,
) -> None:
    fake_registry.connected.add(HOST_ID)
    fake_registry.stream = _FakeStream(_stream_data({"line": "fetch origin"}))

    accepted = await deployments.start_deploy(
        fake_session, host, target, None, actor, REQUEST_ID, now=NOW
    )
    await _drain_tasks()

    row = store.deployments[accepted.deployment_id]
    assert row.status == "failed"
    assert row.to_sha is None
    assert row.output_excerpt == f"fetch origin\n{deployments._NO_TERMINAL_RULE}"


async def test_an_agent_error_mid_stream_fails_the_deployment_with_its_reason(
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    host: Host,
    target: DeploymentTarget,
    actor: User,
    store: _Store,
) -> None:
    fake_registry.connected.add(HOST_ID)
    fake_registry.stream = _FakeStream(
        _stream_data({"line": "fetch origin"}),
        AppError(
            code=ErrorCode.agent_error,
            message="agent reported an error",
            status_code=502,
        ),
    )

    accepted = await deployments.start_deploy(
        fake_session, host, target, None, actor, REQUEST_ID, now=NOW
    )
    await _drain_tasks()

    row = store.deployments[accepted.deployment_id]
    assert row.status == "failed"
    assert row.output_excerpt == "fetch origin\nagent reported an error"


async def test_a_broken_registry_is_recorded_as_an_unexpected_failure(
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    host: Host,
    target: DeploymentTarget,
    actor: User,
    store: _Store,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A fault the service did not anticipate still ends the row, never a stuck run."""
    fake_registry.connected.add(HOST_ID)

    def _explode(host_id: str, frame: Frame) -> _FakeStream:
        del host_id, frame
        raise RuntimeError("the registry blew up")

    monkeypatch.setattr(fake_registry, "open_stream", _explode)

    accepted = await deployments.start_deploy(
        fake_session, host, target, None, actor, REQUEST_ID, now=NOW
    )
    await _drain_tasks()

    row = store.deployments[accepted.deployment_id]
    assert row.status == "failed"
    assert row.output_excerpt == deployments._UNEXPECTED_RULE


def test_the_excerpt_keeps_the_tail_of_a_long_run_within_the_bound() -> None:
    excerpt = deployments._Excerpt()
    lines = [f"line {index:04d} " + "x" * 40 for index in range(500)]
    for line in lines:
        excerpt.add(line)

    text = excerpt.text()

    assert text is not None
    assert len(text) <= deployments.MAX_EXCERPT_CHARS == 8192
    assert text.endswith(lines[-1])
    assert lines[0] not in text
    kept = text.split("\n")
    assert kept == lines[len(lines) - len(kept) :]


def test_one_line_longer_than_the_bound_keeps_its_own_tail() -> None:
    excerpt = deployments._Excerpt()
    excerpt.add("y" * 20_000)

    text = excerpt.text()

    assert text == "y" * deployments.MAX_EXCERPT_CHARS


def test_an_empty_run_has_no_excerpt_and_an_error_line_is_appended() -> None:
    assert deployments._Excerpt().text() is None
    assert deployments._Excerpt().text("boom") == "boom"
    excerpt = deployments._Excerpt()
    excerpt.add("fetch origin")
    assert excerpt.text() == "fetch origin"
    assert excerpt.text("boom") == "fetch origin\nboom"


# ------------------------------------------------------------------------- rollback


async def test_rollback_records_a_new_row_with_the_shas_reversed(
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    fake_hub: _FakeHub,
    published: list[tuple[str, str, dict[str, Any]]],
    actor: User,
    store: _Store,
) -> None:
    """The reversed deployment keeps its own record; the rollback is its own row."""
    fake_registry.connected.add(HOST_ID)
    fake_registry.stream = _FakeStream(_result_frame("succeeded", from_sha=SHA_TWO, to_sha=SHA_ONE))
    original = _deployment_row(
        ident=3,
        status="succeeded",
        from_sha=SHA_ONE,
        to_sha=SHA_TWO,
        excerpt="deploy output",
    )
    original.finished_at = NOW
    store.deployments[3] = original
    store._next_id = 4

    response = await deployments.rollback(fake_session, original, actor, REQUEST_ID, now=NOW)

    new_row = store.deployments[response.deployment_id]
    assert response.deployment_id != original.id
    assert new_row.kind == "rollback"
    assert (new_row.from_sha, new_row.to_sha) == (SHA_TWO, SHA_ONE)
    assert new_row.status == "running"
    assert (new_row.host_id, new_row.target_id) == (HOST_ID, TARGET_ID)
    assert new_row.requested_by == actor.id

    # The deployment it reverses is not rewritten in any particular.
    assert (original.status, original.from_sha, original.to_sha) == (
        "succeeded",
        SHA_ONE,
        SHA_TWO,
    )
    assert original.output_excerpt == "deploy output"

    assert fake_hub.known == [response.deployment_id]
    assert published[0][2]["rollback_of"] == original.id
    assert published[0][2]["to_sha"] is None

    await _wait_for_stream(fake_registry)
    assert fake_registry.stream_ops == ["deploy.rollback"]
    assert fake_registry.streams_opened[0][1].payload == {
        "op": "deploy.rollback",
        "target_id": TARGET_ID,
        "revision": SHA_ONE,
        "request_id": REQUEST_ID,
    }
    [audit] = store.audit_rows
    assert audit.action == "deploy.rollback"
    assert f"rollback_of={original.id}" in audit.args_summary
    assert f"revision={SHA_ONE}" in audit.args_summary

    await _drain_tasks()
    assert new_row.status == "succeeded"
    assert new_row.to_sha == SHA_ONE
    # And the row it reversed is still exactly what it was.
    assert original.status == "succeeded"
    assert original.to_sha == SHA_TWO


async def test_rollback_without_a_previous_revision_is_a_conflict(
    fake_registry: _FakeRegistry, fake_session: _FakeSession, actor: User, store: _Store
) -> None:
    fake_registry.connected.add(HOST_ID)
    original = _deployment_row(ident=3, status="failed", from_sha=None, to_sha=None)
    store.deployments[3] = original

    with pytest.raises(AppError) as refused:
        await deployments.rollback(fake_session, original, actor, REQUEST_ID, now=NOW)

    assert refused.value.code is ErrorCode.conflict
    assert refused.value.message == "no previous revision recorded"
    assert fake_registry.streams_opened == []
    assert list(store.deployments) == [3]
    [audit] = store.audit_rows
    assert audit.action == "deploy.rollback"
    assert audit.result == "denied"
    assert audit.error == "no_previous_revision"


async def test_rollback_is_idempotent_per_request_id(
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    actor: User,
    store: _Store,
) -> None:
    fake_registry.connected.add(HOST_ID)
    fake_registry.stream = _blocking_stream()
    original = _deployment_row(ident=3, status="succeeded", from_sha=SHA_ONE, to_sha=SHA_TWO)
    store.deployments[3] = original
    store._next_id = 4

    first = await deployments.rollback(fake_session, original, actor, REQUEST_ID, now=NOW)
    await _wait_for_stream(fake_registry)
    fake_session.job_run_answer = store.job_runs[0]
    second = await deployments.rollback(fake_session, original, actor, REQUEST_ID, now=NOW)

    assert first.deployment_id == second.deployment_id
    assert first.deployment_id != original.id
    assert len(fake_registry.streams_opened) == 1
    assert len(store.deployments) == 2
    assert len(store.audit_rows) == 1
    await deployments.cancel_all()


async def test_rollback_of_an_offline_host_records_the_attempt_and_refuses(
    fake_registry: _FakeRegistry, fake_session: _FakeSession, actor: User, store: _Store
) -> None:
    original = _deployment_row(ident=3, status="succeeded", from_sha=SHA_ONE, to_sha=SHA_TWO)
    store.deployments[3] = original
    store._next_id = 4

    with pytest.raises(AppError) as refused:
        await deployments.rollback(fake_session, original, actor, REQUEST_ID, now=NOW)

    assert refused.value.code is ErrorCode.agent_offline
    assert refused.value.status_code == 503
    [failed] = [row for ident, row in store.deployments.items() if ident != original.id]
    assert failed.kind == "rollback"
    assert failed.status == "failed"
    assert failed.output_excerpt == "agent offline"
    assert (failed.from_sha, failed.to_sha) == (SHA_TWO, SHA_ONE)
    assert store.job_runs == []
    assert store.audit_rows[-1].result == "denied"
    assert store.commits == 1


async def test_rollback_refuses_a_request_id_that_is_not_an_id(
    fake_registry: _FakeRegistry, fake_session: _FakeSession, actor: User, store: _Store
) -> None:
    fake_registry.connected.add(HOST_ID)
    original = _deployment_row(ident=3, status="succeeded", from_sha=SHA_ONE, to_sha=SHA_TWO)
    store.deployments[3] = original

    with pytest.raises(AppError) as refused:
        await deployments.rollback(fake_session, original, actor, "not-an-id", now=NOW)

    assert refused.value.code is ErrorCode.validation_error
    assert fake_registry.streams_opened == []
    assert store.deployments == {3: original}
    assert store.audit_rows[-1].error == "invalid_request"


async def test_rollback_accepts_the_key_the_service_derives_for_the_deployment(
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    actor: User,
    store: _Store,
) -> None:
    """The API derives ``rollback:<id>`` for a bodyless rollback; the service must honour it."""
    fake_registry.connected.add(HOST_ID)
    fake_registry.stream = _FakeStream(_result_frame("succeeded", from_sha=SHA_TWO, to_sha=SHA_ONE))
    original = _deployment_row(ident=3, status="succeeded", from_sha=SHA_ONE, to_sha=SHA_TWO)
    store.deployments[3] = original
    store._next_id = 4
    derived = deployments.rollback_request_id(3)

    response = await deployments.rollback(fake_session, original, actor, derived, now=NOW)

    assert derived == "rollback:3"
    assert store.deployments[response.deployment_id].kind == "rollback"
    [run] = store.job_runs
    assert run.run_key == derived
    await _drain_tasks()


async def test_rollback_refuses_the_derived_key_of_another_deployment(
    fake_registry: _FakeRegistry, fake_session: _FakeSession, actor: User, store: _Store
) -> None:
    """A caller cannot borrow a different deployment's derived key to claim its run."""
    fake_registry.connected.add(HOST_ID)
    original = _deployment_row(ident=3, status="succeeded", from_sha=SHA_ONE, to_sha=SHA_TWO)
    store.deployments[3] = original

    with pytest.raises(AppError) as refused:
        await deployments.rollback(fake_session, original, actor, "rollback:4", now=NOW)

    assert refused.value.code is ErrorCode.validation_error
    assert fake_registry.streams_opened == []
    assert store.job_runs == []
    assert store.deployments == {3: original}
    assert store.audit_rows[-1].error == "invalid_request"


# ------------------------------------------------------------------------- stream


async def test_stream_on_a_finished_run_yields_its_excerpt_then_one_terminal_status(
    fake_session: _FakeSession, store: _Store
) -> None:
    store.deployments[4] = _deployment_row(
        ident=4,
        status="succeeded",
        from_sha=SHA_ONE,
        to_sha=SHA_TWO,
        excerpt="fetch origin\nreset --hard",
    )

    frames = await _collect(deployments.stream(fake_session, 4, now=NOW))

    assert [frame.type for frame in frames] == ["output", "output", "status"]
    assert [frame.line for frame in frames[:2]] == ["fetch origin", "reset --hard"]
    assert [frame.stream for frame in frames[:2]] == ["stdout", "stdout"]
    assert (frames[2].status, frames[2].to_sha) == ("succeeded", SHA_TWO)
    assert frames[2].stream is None


async def test_stream_on_a_failed_run_reports_the_recorded_failure(
    fake_session: _FakeSession, store: _Store
) -> None:
    store.deployments[4] = _deployment_row(
        ident=4,
        status="failed",
        from_sha=SHA_ONE,
        excerpt="fetch origin\nboom",
        finished_at=NOW,
    )

    frames = await _collect(deployments.stream(fake_session, 4, now=NOW))

    assert [frame.line for frame in frames[:-1]] == ["fetch origin", "boom"]
    assert frames[-1].type == "status"
    assert frames[-1].status == "failed"
    assert frames[-1].to_sha is None


async def test_stream_on_a_missing_deployment_is_not_found(
    fake_session: _FakeSession,
) -> None:
    with pytest.raises(AppError) as refused:
        await _collect(deployments.stream(fake_session, 404, now=NOW))
    assert refused.value.code is ErrorCode.not_found


async def test_stream_relays_a_live_run_and_ends_at_the_terminal_status(
    fake_session: _FakeSession, store: _Store
) -> None:
    store.deployments[6] = _deployment_row(ident=6, status="running")
    runner = _hold_runner(6)
    consumer = asyncio.create_task(_collect(deployments.stream(fake_session, 6, now=NOW)))
    await _wait_for_subscriber(6)

    deployments._publish_output(6, "fetch origin", "stdout")
    deployments._publish_output(6, "reset --hard", "stderr")
    deployments._publish_terminal(
        6, HOST_ID, deployments._Outcome(status="succeeded", to_sha=SHA_TWO)
    )

    frames = await consumer
    assert [frame.type for frame in frames] == ["output", "output", "status"]
    assert (frames[0].line, frames[0].stream) == ("fetch origin", "stdout")
    assert frames[1].stream == "stderr"
    assert (frames[2].status, frames[2].to_sha) == ("succeeded", SHA_TWO)
    await _release_runner(6, runner)


async def test_output_lines_reach_the_stream_reader_and_never_the_realtime_hub(
    fake_session: _FakeSession,
    published: list[tuple[str, str, dict[str, Any]]],
    store: _Store,
) -> None:
    """A streamed line is not a dashboard envelope: only the progress socket carries it."""
    store.deployments[7] = _deployment_row(ident=7, status="running")
    runner = _hold_runner(7)
    consumer = asyncio.create_task(_collect(deployments.stream(fake_session, 7, now=NOW)))
    await _wait_for_subscriber(7)

    deployments._publish_output(7, "fetch origin", "stdout")
    deployments._publish_output(7, "reset --hard", "stderr")
    assert published == []

    deployments._publish_terminal(
        7, HOST_ID, deployments._Outcome(status="succeeded", to_sha=SHA_TWO)
    )

    frames = await consumer
    assert [frame.type for frame in frames] == ["output", "output", "status"]
    assert [(frame.line, frame.stream) for frame in frames[:2]] == [
        ("fetch origin", "stdout"),
        ("reset --hard", "stderr"),
    ]
    assert [call[1] for call in published] == ["deployment.status"]
    await _release_runner(7, runner)


async def test_a_subscriber_attaching_mid_run_replays_the_lines_published_before_it(
    fake_session: _FakeSession, store: _Store
) -> None:
    """A socket that opens mid-run is replayed what the run printed, then the live lines."""
    store.deployments[17] = _deployment_row(ident=17, status="running")
    runner = _hold_runner(17)
    channel = deployments._channel_for(17)
    deployments._publish_output(17, "fetch origin", "stdout")
    deployments._publish_output(17, "reset --hard", "stderr")

    consumer = asyncio.create_task(_collect(deployments.stream(fake_session, 17, now=NOW)))
    await _wait_for_subscriber(17)
    deployments._publish_output(17, "restart service", "stdout")
    deployments._publish_terminal(
        17, HOST_ID, deployments._Outcome(status="succeeded", to_sha=SHA_TWO)
    )

    frames = await consumer

    assert [(frame.type, frame.line) for frame in frames] == [
        ("output", "fetch origin"),
        ("output", "reset --hard"),
        ("output", "restart service"),
        ("status", None),
    ]
    # The replayed lines carry ``stream`` and are attributed to stdout: the excerpt buffer
    # keeps lines only, and the frame contract requires the member on every output frame.
    assert [frame.stream for frame in frames[:3]] == ["stdout", "stdout", "stdout"]
    assert (frames[-1].status, frames[-1].to_sha) == ("succeeded", SHA_TWO)
    assert channel.subscriber_count == 0
    await _release_runner(17, runner)


async def test_a_run_started_with_no_subscriber_keeps_its_output_for_a_later_stream(
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    fake_hub: _FakeHub,
    host: Host,
    target: DeploymentTarget,
    actor: User,
    store: _Store,
) -> None:
    """The broadcast opens with the run, so output printed before any socket exists survives."""
    fake_registry.connected.add(HOST_ID)
    pause = _Pause()
    fake_registry.stream = _FakeStream(
        _stream_data({"line": "fetch origin"}, seq=1),
        _stream_data({"line": "reset --hard", "stream": "stderr"}, seq=2),
        pause,
        _stream_data({"line": "restart service"}, seq=3),
        _result_frame("succeeded", from_sha=SHA_ONE, to_sha=SHA_TWO),
    )

    accepted = await deployments.start_deploy(
        fake_session, host, target, None, actor, REQUEST_ID, now=NOW
    )
    await _wait_for_published(accepted.deployment_id, "reset --hard")

    channel = deployments._channels[accepted.deployment_id]
    assert channel.subscriber_count == 0
    row = store.deployments[accepted.deployment_id]
    assert row.status == "running"
    assert row.output_excerpt is None

    consumer = asyncio.create_task(
        _collect(deployments.stream(fake_session, accepted.deployment_id, now=NOW))
    )
    await _wait_for_subscriber(accepted.deployment_id)
    pause.release()

    frames = await consumer
    await _drain_tasks()

    assert [(frame.type, frame.line) for frame in frames] == [
        ("output", "fetch origin"),
        ("output", "reset --hard"),
        ("output", "restart service"),
        ("status", None),
    ]
    assert (frames[-1].status, frames[-1].to_sha) == ("succeeded", SHA_TWO)
    assert row.status == "succeeded"
    assert row.output_excerpt == "fetch origin\nreset --hard\nrestart service"


async def test_a_live_replay_is_bounded_to_the_excerpt_tail(
    fake_session: _FakeSession, store: _Store
) -> None:
    """A run that printed past the bound replays its tail, never the whole history."""
    store.deployments[18] = _deployment_row(ident=18, status="running")
    runner = _hold_runner(18)
    deployments._channel_for(18)
    lines = [f"line {index:04d} {'x' * 20}" for index in range(2_000)]
    for line in lines:
        deployments._publish_output(18, line, "stdout")

    consumer = asyncio.create_task(_collect(deployments.stream(fake_session, 18, now=NOW)))
    await _wait_for_subscriber(18)
    deployments._publish_terminal(
        18, HOST_ID, deployments._Outcome(status="succeeded", to_sha=SHA_TWO)
    )

    frames = await consumer
    replayed = [frame.line for frame in frames[:-1]]

    assert frames[-1].type == "status"
    assert replayed[-1] == lines[-1]
    assert lines[0] not in replayed
    assert len("\n".join(replayed)) <= deployments.MAX_EXCERPT_CHARS
    # What is replayed is one contiguous tail of what the run printed: nothing skipped,
    # nothing repeated.
    assert replayed == lines[len(lines) - len(replayed) :]
    await _release_runner(18, runner)


async def test_stream_reports_the_lines_a_reader_fell_behind_on(
    fake_session: _FakeSession, store: _Store
) -> None:
    store.deployments[12] = _deployment_row(ident=12, status="running")
    runner = _hold_runner(12)
    consumer = asyncio.create_task(_collect(deployments.stream(fake_session, 12, now=NOW)))
    await _wait_for_subscriber(12)

    for index in range(deployments.STREAM_QUEUE_MAX + 5):
        deployments._publish_output(12, f"line {index}", "stdout")
    deployments._publish_terminal(
        12, HOST_ID, deployments._Outcome(status="succeeded", to_sha=SHA_TWO)
    )

    frames = await consumer
    notices = [frame for frame in frames if frame.line and "dropped" in frame.line]
    assert len(notices) == 1
    assert "6 output lines dropped" in notices[0].line
    assert notices[0].stream == "stdout"
    assert len(frames) == deployments.STREAM_QUEUE_MAX + 1
    assert frames[0] is notices[0]
    assert frames[-1].type == "status"
    await _release_runner(12, runner)


async def test_stream_closes_a_run_whose_runner_is_gone(
    fake_session: _FakeSession, store: _Store
) -> None:
    """A run the control plane inherited in ``running`` cannot hang a socket."""
    store.deployments[11] = _deployment_row(
        ident=11, status="running", from_sha=SHA_ONE, excerpt="fetch origin"
    )

    frames = await _collect(deployments.stream(fake_session, 11, now=NOW))

    row = store.deployments[11]
    assert row.status == "failed"
    assert row.finished_at == NOW
    assert row.from_sha == SHA_ONE
    assert row.output_excerpt is not None
    assert row.output_excerpt.endswith(deployments._INTERRUPTED_RULE)
    assert [frame.type for frame in frames] == ["output", "output", "status"]
    assert frames[0].line == "fetch origin"
    assert frames[1].line == deployments._INTERRUPTED_RULE
    assert [frame.stream for frame in frames[:2]] == ["stdout", "stdout"]
    assert frames[2].status == "failed"
    assert store.commits == 1


async def test_stream_leaves_a_finished_run_alone_when_it_attaches(
    fake_session: _FakeSession, store: _Store
) -> None:
    """A second reader of a finished run sees the record, not a fresh closure."""
    store.deployments[14] = _deployment_row(
        ident=14, status="succeeded", from_sha=SHA_ONE, to_sha=SHA_TWO, excerpt="ok"
    )

    first = await _collect(deployments.stream(fake_session, 14, now=NOW))
    second = await _collect(deployments.stream(fake_session, 14, now=NOW))

    assert [frame.type for frame in first] == ["output", "status"]
    assert [frame.type for frame in second] == ["output", "status"]
    assert store.deployments[14].status == "succeeded"
    assert store.commits == 0


async def test_the_wire_shape_carries_stream_on_replayed_and_notice_frames_but_not_status(
    fake_session: _FakeSession, store: _Store
) -> None:
    """The route dumps frames with ``exclude_none=True``; every output frame keeps ``stream``."""
    store.deployments[15] = _deployment_row(ident=15, status="running", excerpt="fetch origin")
    runner = _hold_runner(15)
    consumer = asyncio.create_task(_collect(deployments.stream(fake_session, 15, now=NOW)))
    await _wait_for_subscriber(15)

    for index in range(deployments.STREAM_QUEUE_MAX + 5):
        deployments._publish_output(15, f"line {index}", "stdout")
    deployments._publish_terminal(
        15, HOST_ID, deployments._Outcome(status="succeeded", to_sha=SHA_TWO)
    )

    frames = await consumer
    wire = [frame.model_dump(mode="json", exclude_none=True) for frame in frames]
    assert wire[0] == {"type": "output", "line": "fetch origin", "stream": "stdout"}
    assert wire[1]["type"] == "output"
    assert "output lines dropped" in wire[1]["line"]
    assert wire[1]["stream"] == "stdout"
    assert wire[-1] == {"type": "status", "status": "succeeded", "to_sha": SHA_TWO}
    assert "stream" not in wire[-1]
    await _release_runner(15, runner)


# ------------------------------------------------------------------ read helpers


async def test_rollback_target_reads_the_latest_successful_to_sha(
    fake_session: _FakeSession,
) -> None:
    fake_session.to_sha_answer = SHA_TWO

    assert await deployments.rollback_target(fake_session, HOST_ID, TARGET_ID) == SHA_TWO

    sql = fake_session.statements[-1]
    assert "SELECT deployments.to_sha" in sql
    assert "deployments.status = " in sql
    assert "deployments.to_sha IS NOT NULL" in sql
    assert "ORDER BY deployments.started_at DESC, deployments.id DESC" in sql

    fake_session.to_sha_answer = None
    assert await deployments.rollback_target(fake_session, HOST_ID, TARGET_ID) is None


async def test_list_deployments_reads_newest_first_with_the_filters_applied(
    fake_session: _FakeSession,
) -> None:
    fake_session.deployment_rows = [
        _deployment_row(ident=3, status="succeeded", from_sha=SHA_ONE, to_sha=SHA_TWO),
        _deployment_row(ident=2, status="failed", excerpt="boom", finished_at=NOW),
    ]

    listed = await deployments.list_deployments(
        fake_session, host_id=HOST_ID, status="succeeded", start=NOW, stop=NOW, limit=10
    )

    assert [item.id for item in listed] == [3, 2]
    assert listed[0].to_sha == SHA_TWO
    assert listed[1].output_excerpt == "boom"
    sql = fake_session.statements[-1]
    assert "ORDER BY deployments.started_at DESC, deployments.id DESC" in sql
    assert "deployments.host_id = " in sql
    assert "deployments.status = " in sql
    assert "deployments.started_at >= " in sql
    assert "deployments.started_at <= " in sql
    assert "LIMIT " in sql


@pytest.mark.parametrize("limit", [1, 100, 500])
async def test_list_deployments_keeps_a_limit_inside_its_page_bound(
    fake_session: _FakeSession, limit: int
) -> None:
    fake_session.deployment_rows = []

    assert await deployments.list_deployments(fake_session, limit=limit) == []
    assert deployments._bounded_limit(limit) == limit
    assert "LIMIT " in fake_session.statements[-1]


@pytest.mark.parametrize(
    ("limit", "message"),
    [
        pytest.param(0, "limit must be between 1 and 500", id="below-minimum"),
        pytest.param(-5, "limit must be between 1 and 500", id="negative"),
        pytest.param(501, "limit must be between 1 and 500", id="above-maximum"),
        pytest.param(10_000, "limit must be between 1 and 500", id="far-above-maximum"),
        pytest.param(True, "limit must be an integer", id="bool"),
    ],
)
async def test_list_deployments_refuses_a_limit_outside_its_page_bound(
    fake_session: _FakeSession, limit: Any, message: str
) -> None:
    """The page bound is a refusal: an out-of-range limit is never silently resized."""
    with pytest.raises(AppError) as refused:
        await deployments.list_deployments(fake_session, limit=limit)

    assert refused.value.code is ErrorCode.validation_error
    assert refused.value.message == message
    assert fake_session.statements == []


@pytest.mark.parametrize(
    ("kwargs", "code"),
    [
        ({"status": "stuck"}, ErrorCode.validation_error),
        ({"limit": True}, ErrorCode.validation_error),
        ({"limit": 0}, ErrorCode.validation_error),
        ({"limit": "ten"}, ErrorCode.validation_error),
        ({"start": NOW, "stop": NOW.replace(year=2020)}, ErrorCode.invalid_range),
        ({"start": datetime(2026, 5, 4, 10, 15, 30)}, ErrorCode.validation_error),
    ],
)
async def test_list_deployments_refuses_filters_it_cannot_answer(
    fake_session: _FakeSession, kwargs: dict[str, Any], code: ErrorCode
) -> None:
    fake_session.deployment_rows = []

    with pytest.raises(AppError) as refused:
        await deployments.list_deployments(fake_session, **kwargs)

    assert refused.value.code is code
    assert fake_session.statements == []


# ---------------------------------------------------------------------- shutdown


async def test_cancel_all_cancels_a_running_task_and_records_the_shutdown(
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    fake_hub: _FakeHub,
    host: Host,
    target: DeploymentTarget,
    actor: User,
    store: _Store,
) -> None:
    fake_registry.connected.add(HOST_ID)
    fake_registry.stream = _blocking_stream()
    accepted = await deployments.start_deploy(
        fake_session, host, target, None, actor, REQUEST_ID, now=NOW
    )
    await _wait_for_stream(fake_registry)

    cancelled = await deployments.cancel_all()

    assert cancelled == 1
    row = store.deployments[accepted.deployment_id]
    assert row.status == "failed"
    assert row.output_excerpt is not None
    assert row.output_excerpt.endswith("cancelled on shutdown")
    assert row.finished_at is not None
    audits = [sql for sql in store.updates if sql.startswith("UPDATE host_actions")]
    assert len(audits) == 1
    assert "result='error'" in audits[0]
    assert deployments.running_deployments() == []
    assert await deployments.cancel_all() == 0


async def test_cancel_all_on_an_idle_process_touches_nothing() -> None:
    assert await deployments.cancel_all() == 0


# ------------------------------------------------------------------ small helpers


@pytest.mark.parametrize(
    ("sha", "expected"),
    [
        (SHA_ONE, (SHA_ONE, True)),
        (None, (None, True)),
        ("", (None, True)),
        ("NOTASHA", (None, False)),
        ("A" * 40, (None, False)),
        (SHA_ONE + "0", (None, False)),
        (123, (None, False)),
    ],
)
def test_commit_sha_accepts_only_forty_lower_case_hex(
    sha: object, expected: tuple[str | None, bool]
) -> None:
    assert deployments._commit_sha(sha) == expected


@pytest.mark.parametrize(
    ("result", "expected"),
    [
        ("42", 42),
        (" 42 ", 42),
        ("0", None),
        ("", None),
        (None, None),
        ("forty-two", None),
        ("9" * 40, None),
        ("42.0", None),
    ],
)
def test_run_result_id_reads_only_a_decimal_deployment_id(
    result: str | None, expected: int | None
) -> None:
    assert deployments._run_result_id(result) == expected


# ------------------------------------------------------------------ edge behaviour


async def test_a_naive_clock_is_refused_before_anything_is_written(
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    host: Host,
    target: DeploymentTarget,
    actor: User,
    store: _Store,
) -> None:
    fake_registry.connected.add(HOST_ID)

    with pytest.raises(AppError) as refused:
        await deployments.start_deploy(
            fake_session, host, target, None, actor, REQUEST_ID, now=datetime(2026, 5, 4, 10, 15)
        )

    assert refused.value.code is ErrorCode.validation_error
    assert store.deployments == {}
    assert store.audit_rows == []
    assert fake_registry.streams_opened == []


def test_an_unknown_status_is_an_internal_error() -> None:
    assert deployments._status_text("running") == "running"
    assert deployments._status_text("succeeded") == "succeeded"
    with pytest.raises(AppError) as refused:
        deployments._status_text("stuck")
    assert refused.value.code is ErrorCode.internal_error


def test_a_duration_without_a_recorded_start_is_zero() -> None:
    assert deployments._elapsed_ms(None) == 0


def test_a_closed_broadcast_no_one_is_watching_is_evicted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The broadcast table is bounded, and a closed entry costs only a lookup."""
    monkeypatch.setattr(deployments, "_MAX_CHANNELS", 2)
    for deployment_id in (1, 2):
        channel = deployments._channel_for(deployment_id)
        channel.publish(DeploymentStreamFrame(type="status", status="succeeded", to_sha=None))
    watched = deployments._channel_for(3)
    watched.subscribe()

    deployments._channel_for(4)

    assert len(deployments._channels) <= 3
    # The open channel with a reader is never the one dropped.
    assert 3 in deployments._channels
    assert watched.subscriber_count == 1


async def test_a_terminal_frame_reaches_the_hub_with_nobody_attached(
    published: list[tuple[str, str, dict[str, Any]]],
) -> None:
    """A run nobody is streaming still publishes its end to the dashboard topic."""
    deployments._publish_terminal(
        21, HOST_ID, deployments._Outcome(status="failed", to_sha=None, error="boom")
    )

    assert published == [
        (
            "deploy:21",
            "deployment.status",
            {"deployment_id": 21, "status": "failed", "host_id": HOST_ID, "to_sha": None},
        )
    ]


async def test_an_outcome_for_a_vanished_row_is_logged_and_still_published(
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    published: list[tuple[str, str, dict[str, Any]]],
    store: _Store,
) -> None:
    """A host deleted mid-run must not leave the browser's socket without an end."""
    fake_registry.connected.add(HOST_ID)
    fake_registry.stream = _FakeStream(_result_frame("succeeded", to_sha=SHA_TWO))

    await deployments._execute(
        999,
        HOST_ID,
        TARGET_ID,
        {"target_id": TARGET_ID, "revision": None, "request_id": REQUEST_ID},
    )

    assert 999 not in store.deployments
    assert published[-1][1] == "deployment.status"
    assert published[-1][2]["status"] == "succeeded"
    assert published[-1][2]["to_sha"] == SHA_TWO


async def test_a_rollback_request_id_held_by_another_deployment_is_a_conflict(
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    actor: User,
    store: _Store,
) -> None:
    fake_registry.connected.add(HOST_ID)
    original = _deployment_row(ident=3, status="succeeded", from_sha=SHA_ONE, to_sha=SHA_TWO)
    store.deployments[3] = original
    store._next_id = 4
    fake_session.run_key_taken = True

    with pytest.raises(AppError) as refused:
        await deployments.rollback(fake_session, original, actor, REQUEST_ID, now=NOW)

    assert refused.value.code is ErrorCode.conflict
    assert list(store.deployments) == [3]
    assert fake_registry.streams_opened == []


async def test_a_shutdown_that_cannot_write_still_returns(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A database going away with the process must not stop the shutdown hook."""

    @asynccontextmanager
    async def _broken() -> AsyncIterator[_FakeSession]:
        raise RuntimeError("the database is gone")
        yield  # pragma: no cover - the raise above ends the generator

    monkeypatch.setattr(deployments, "session_scope", lambda: _broken())

    await deployments._mark_cancelled(1)
