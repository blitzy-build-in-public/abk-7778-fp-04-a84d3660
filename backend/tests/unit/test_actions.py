"""Unit tests for the host-action service in ``app.services.actions``.

``app.services.actions`` is the one module where an operator's request becomes a
typed frame on a host's control channel, and plan 0.4.3 is its specification: what
a frame may name, what a refusal records, what an operator's terminal session
leaves behind. This suite pins that contract without a database, a network or a
socket:

* container listings parse the agent's inventory into the read contract, coalesce a
  missing ``status`` to the daemon state, fold the agent's image digest into the
  published ``image`` reference, cache the listing per host and write no audit row;
* a lifecycle action sends exactly one verb frame carrying the full id the host
  listed, answers the container the agent reports plus the audit row's id, and
  writes one ``host_actions`` row with ``ok`` and a duration;
* an id that is not on *that* host, a malformed id and a verb outside the map are
  refused before any frame, the first two audited as ``denied``;
* an image pull is refused for a reference the grammar rejects, audited ``denied``,
  while a reference naming a registry other than docker.io is accepted at the API
  edge — the host's ``docker.registry_allowlist`` is agent configuration, so the
  agent decides — opens the pull stream and completes its single audit row with the
  resolved digest;
* a terminal session returns an id, a path, a ticket bound to that session and an
  expiry, sends one ``pty.open`` with the requested geometry, audits one
  ``terminal.session`` row containing the geometry and nothing typed, refuses a
  third session per host and a viewer, goes idle at exactly 900 seconds, and is
  closed idempotently with its duration recorded;
* a container log stream audits at open with no path in the payload and completes
  its row with the duration when the drawer closes;
* ``agent_offline`` is answered as itself and audited as an error, and one host's
  failure leaves another host's surfaces working.

The agent registry is a fake that records every frame it is handed, so "no frame
was sent" is an assertion about a list rather than about the absence of a side
effect. The session is a fake that records the audit rows ``audit.record`` adds,
the update statements this module issues to complete a deferred row, the host-row
claim every audit write takes, and the commits it makes before raising a refusal or
a failure.
"""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Mapping
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from sqlalchemy import Select
from sqlalchemy.dialects import postgresql

from app.agent_hub.protocol import Frame, FrameType
from app.db.models import Host, User
from app.schemas.common import AppError, ErrorCode
from app.security.tickets import TicketResource, reset_tickets, tickets
from app.services import actions
from app.services.audit import args_digest
from app.settings import Settings

NOW = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
HOST_ID = "01JQ8Z6T9K4M2X5V7B1C3D5E7F"
OTHER_HOST_ID = "01JQ8Z6T9K4M2X5V7B1C3D5E7G"
CONTAINER_A = "a3f0" * 16
CONTAINER_B = "b4e1" * 16
DIGEST = "sha256:" + "b" * 64
PINNED_REFERENCE = f"nginx:1.27@{DIGEST}"


# ------------------------------------------------------------------------------- fakes


class _ClaimResult:
    """The answer to the host-claim ``SELECT ... FOR UPDATE``: the host id it found."""

    def __init__(self, host_id: str | None) -> None:
        self._host_id = host_id

    def scalar_one_or_none(self) -> str | None:
        return self._host_id


class _FakeSession:
    """A session that records the audit rows, statements and host claims it is given."""

    def __init__(self) -> None:
        self.rows: list[Any] = []
        self.updates: list[Any] = []
        self.claims: list[Any] = []
        # The host id ``_claim_host_for_audit`` finds; ``None`` is a host whose delete
        # committed before the claim, which the service answers ``404 not_found``.
        self.claimed_host_id: str | None = HOST_ID
        self.commits: int = 0

    def add(self, row: Any) -> None:
        row.id = len(self.rows) + 1
        self.rows.append(row)

    async def flush(self) -> None:
        return None

    async def commit(self) -> None:
        self.commits += 1

    async def execute(self, statement: Any) -> Any:
        if isinstance(statement, Select):
            self.claims.append(statement)
            return _ClaimResult(self.claimed_host_id)
        self.updates.append(statement)
        return None


class _FakeStream:
    """One stream handle: a scripted sequence of frames and a record of closes."""

    def __init__(self, *items: Any) -> None:
        self.stream_id = "stream-1"
        self.op = "test"
        self.items: list[Any] = list(items)
        self.closes: list[bool] = []
        self.controls: list[tuple[str, dict[str, Any]]] = []
        self.closed = False

    async def recv(self) -> Frame | None:
        if not self.items:
            return None
        item = self.items.pop(0)
        if isinstance(item, BaseException):
            raise item
        return item

    async def send_control(self, op: str, payload: Mapping[str, Any] | None = None) -> None:
        self.controls.append((op, dict(payload or {})))

    async def aclose(self, *, notify_agent: bool = True) -> None:
        self.closes.append(notify_agent)
        self.closed = True


class _FakeRegistry:
    """The agent registry: scripted answers and every frame it was asked to carry."""

    def __init__(self) -> None:
        self.connected: set[str] = set()
        self.requests: list[tuple[str, Frame, float]] = []
        self.streams_opened: list[tuple[str, Frame]] = []
        self.answers: list[Any] = []
        self.next_stream: _FakeStream | None = None

    def is_connected(self, host_id: str) -> bool:
        return host_id in self.connected

    async def request(
        self,
        host_id: str,
        frame: Frame,
        # The per-call deadline is part of the registry's own contract (see
        # AgentRegistry.request in app/agent_hub/registry.py), so the stand-in
        # accepts it under the same name.
        timeout: float = 30.0,  # noqa: ASYNC109
    ) -> Frame:
        self.requests.append((host_id, frame, timeout))
        if host_id not in self.connected:
            raise _offline(host_id)
        if not self.answers:
            raise AssertionError("the test scripted no answer for this request")
        answer = self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]
        if isinstance(answer, BaseException):
            raise answer
        return answer

    def open_stream(self, host_id: str, frame: Frame) -> _FakeStream:
        self.streams_opened.append((host_id, frame))
        if host_id not in self.connected:
            raise _offline(host_id)
        if self.next_stream is None:
            self.next_stream = _FakeStream()
        return self.next_stream

    @property
    def request_ops(self) -> list[Any]:
        return [frame.payload.get("op") for _, frame, _ in self.requests]

    @property
    def stream_ops(self) -> list[Any]:
        return [frame.payload.get("op") for _, frame in self.streams_opened]


# ----------------------------------------------------------------------------- helpers


def _offline(host_id: str) -> AppError:
    """The failure the registry raises when a host has no control channel."""
    return AppError(
        code=ErrorCode.agent_offline,
        message="agent offline",
        status_code=503,
        details={"host_id": host_id},
    )


def _answer(payload: dict[str, Any]) -> Frame:
    """A ``response`` frame carrying ``payload``."""
    return Frame(type=FrameType.RESPONSE, id="answer", payload=payload)


def _stream_data(payload: dict[str, Any], *, seq: int = 1) -> Frame:
    """A ``stream.data`` frame carrying ``payload``."""
    return Frame(type=FrameType.STREAM_DATA, stream_id="stream-1", seq=seq, payload=payload)


def _container_payload(container_id: str, state: str, status: str | None) -> dict[str, Any]:
    """One container as the agent reports it (``app.schemas.agent.ContainerInfo``).

    The port object carries the keys the agent's ``docker.Port`` marshals and
    ``app.schemas.containers.ContainerPort`` declares: private_port, public_port,
    type and ip.
    """
    return {
        "id": container_id,
        "name": "app",
        "image": "nginx:1.27",
        "image_digest": DIGEST,
        "state": state,
        "status": status,
        "ports": [{"private_port": 80, "public_port": 8080, "type": "tcp", "ip": "127.0.0.1"}],
        "labels": {"fleetview.host": "sim-a"},
    }


def _sql(statement: Any) -> str:
    """Render a statement with literal binds, for substring assertions."""
    compiled = statement.compile(
        dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}
    )
    return " ".join(str(compiled).split())


class _Clock:
    """A monotonic clock a test reads and advances by hand."""

    def __init__(self) -> None:
        self.reading = 0.0

    def __call__(self) -> float:
        return self.reading

    def advance(self, seconds: float) -> None:
        self.reading += seconds


# --------------------------------------------------------------------------- fixtures


@pytest.fixture(autouse=True)
def _clean_module_state() -> Iterator[None]:
    """The session map, the listing cache and the ticket store are module state."""
    actions.reset_actions_state()
    reset_tickets()
    yield
    actions.reset_actions_state()
    reset_tickets()


@pytest.fixture
def monotonic(monkeypatch: pytest.MonkeyPatch) -> _Clock:
    """Drive the monotonic clock durations are measured on, so they are exact."""
    clock = _Clock()
    monkeypatch.setattr(actions, "_monotonic", clock)
    return clock


@pytest.fixture
def fake_registry(monkeypatch: pytest.MonkeyPatch) -> _FakeRegistry:
    """Install a fake agent registry in place of the process-wide one."""
    fake = _FakeRegistry()
    monkeypatch.setattr(actions, "registry", fake)
    return fake


@pytest.fixture
def fake_session(monkeypatch: pytest.MonkeyPatch) -> _FakeSession:
    """Record audit traffic in one session, and hand it out as ``session_scope``."""
    session = _FakeSession()

    @asynccontextmanager
    async def _scope() -> AsyncIterator[_FakeSession]:
        yield session

    monkeypatch.setattr(actions, "session_scope", lambda: _scope())
    return session


@pytest.fixture
def host() -> Host:
    return Host(id=HOST_ID, name="web-1")


@pytest.fixture
def other_host() -> Host:
    return Host(id=OTHER_HOST_ID, name="web-2")


@pytest.fixture
def actor() -> User:
    return User(id=1, email="operator@fleetview.local", role="operator", password_hash="stub")


@pytest.fixture(autouse=True)
def _process_settings(
    monkeypatch: pytest.MonkeyPatch,
    settings_factory: Callable[..., Settings],
) -> None:
    """Answer ``actions.get_settings`` from the pinned test environment, never the host's.

    ``open_terminal`` reads the configured hard maximum on every session it opens
    (plan 0.4.3), so the suite binds the provider to ``settings_factory`` — a validated
    configuration built from the fixed test environment — instead of depending on what
    the process running the tests happens to export.
    """
    monkeypatch.setattr(actions, "get_settings", settings_factory)


# --------------------------------------------------------------------- containers


async def test_list_containers_parses_inventory_and_writes_no_audit_row(
    fake_registry: _FakeRegistry, fake_session: _FakeSession, host: Host
) -> None:
    """A listing is the host's answer, cached per host and never audited."""
    fake_registry.connected.add(HOST_ID)
    fake_registry.answers = [
        _answer({"containers": [_container_payload(CONTAINER_A, "running", None)]})
    ]

    listed = await actions.list_containers(fake_session, host, now=NOW)

    assert [container.id for container in listed] == [CONTAINER_A]
    assert listed[0].name == "app"
    assert listed[0].state == "running"
    # ContainerInfo.status is optional; a listed container always renders one.
    assert listed[0].status == "running"
    # The digest the agent collected travels inside the published image reference.
    assert listed[0].image == f"nginx:1.27@{DIGEST}"
    assert listed[0].labels == {"fleetview.host": "sim-a"}
    assert [port.model_dump() for port in listed[0].ports] == [
        {"private_port": 80, "public_port": 8080, "type": "tcp", "ip": "127.0.0.1"}
    ]
    assert fake_registry.request_ops == ["docker.list"]
    assert fake_registry.requests[0][1].payload == {"op": "docker.list", "all": True}
    assert fake_registry.requests[0][2] == actions.LIST_TIMEOUT
    assert fake_session.rows == []


@pytest.mark.parametrize(
    ("image", "digest", "expected"),
    [
        ("nginx:1.27", DIGEST, f"nginx:1.27@{DIGEST}"),
        ("nginx:1.27", None, "nginx:1.27"),
        ("nginx:1.27", "", "nginx:1.27"),
        ("nginx:1.27", "sha256:short", "nginx:1.27"),
        ("nginx:1.27", "sha256:" + "B" * 64, "nginx:1.27"),
        ("nginx:1.27", "md5:" + "b" * 32, "nginx:1.27"),
        ("nginx:1.27@sha256:" + "c" * 64, DIGEST, "nginx:1.27@sha256:" + "c" * 64),
        ("", DIGEST, ""),
    ],
    ids=[
        "digest-appended",
        "digest-absent",
        "digest-empty",
        "digest-too-short",
        "digest-uppercase",
        "digest-not-sha256",
        "image-already-pinned",
        "image-empty",
    ],
)
async def test_container_read_publishes_the_image_digest_it_was_given(
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    host: Host,
    image: str,
    digest: str | None,
    expected: str,
) -> None:
    """The digest is folded into ``image`` only when it is a well-formed sha256.

    The published container has one ``image`` member and the dashboard reads the
    digest from its ``@sha256:`` suffix (plan 0.4.2, 0.7.3), so the agent's
    ``image_digest`` is appended to the reference — and nothing is appended to an
    empty image, to a reference that already carries a digest, or to a value
    outside the sha256 shape, which would publish a malformed reference.
    """
    fake_registry.connected.add(HOST_ID)
    entry = _container_payload(CONTAINER_A, "running", "Up 3 hours")
    entry["image"] = image
    if digest is None:
        entry.pop("image_digest")
    else:
        entry["image_digest"] = digest
    fake_registry.answers = [_answer({"containers": [entry]})]

    listed = await actions.list_containers(fake_session, host, now=NOW)

    assert listed[0].image == expected


async def test_list_containers_asks_for_running_only_when_told_to(
    fake_registry: _FakeRegistry, fake_session: _FakeSession, host: Host
) -> None:
    fake_registry.connected.add(HOST_ID)
    fake_registry.answers = [_answer({"containers": []})]

    await actions.list_containers(fake_session, host, all_containers=False, now=NOW)

    assert fake_registry.requests[0][1].payload == {"op": "docker.list", "all": False}


async def test_list_containers_accepts_a_container_with_no_ports_or_labels(
    fake_registry: _FakeRegistry, fake_session: _FakeSession, host: Host
) -> None:
    """A container with none is marshalled as ``[]`` and ``{}`` by the agent.

    ``ContainerInfo`` types both as collections, so an explicit empty one is the
    shape a listed container without ports or labels arrives in.
    """
    fake_registry.connected.add(HOST_ID)
    empty = _container_payload(CONTAINER_A, "running", "Up 3 hours")
    empty["ports"] = []
    empty["labels"] = {}
    fake_registry.answers = [_answer({"containers": [empty]})]

    listed = await actions.list_containers(fake_session, host, now=NOW)

    assert (listed[0].ports, listed[0].labels) == ([], {})


@pytest.mark.parametrize(
    "payload",
    [
        {},
        {"containers": "not-a-list"},
        {"containers": [{"id": "only-an-id"}]},
        {"containers": [{**_container_payload(CONTAINER_A, "running", "Up"), "ports": None}]},
    ],
    ids=["no-list", "list-is-text", "malformed-entry", "null-ports"],
)
async def test_list_containers_refuses_an_unusable_answer(
    fake_registry: _FakeRegistry, fake_session: _FakeSession, host: Host, payload: dict[str, Any]
) -> None:
    """An answer the contract cannot read is an agent error, not an empty panel."""
    fake_registry.connected.add(HOST_ID)
    fake_registry.answers = [_answer(payload)]

    with pytest.raises(AppError) as raised:
        await actions.list_containers(fake_session, host, now=NOW)

    assert raised.value.code is ErrorCode.agent_error
    assert raised.value.status_code == 502


async def test_container_action_sends_one_verb_and_audits_ok(
    fake_registry: _FakeRegistry, fake_session: _FakeSession, host: Host, actor: User
) -> None:
    """The confirmed id is sent as the host listed it, and one row records the action."""
    fake_registry.connected.add(HOST_ID)
    fake_registry.answers = [
        _answer({"containers": [_container_payload(CONTAINER_A, "running", "Up 3 hours")]}),
        _answer(
            {"container": _container_payload(CONTAINER_A, "exited", "Exited (0) 2 seconds ago")}
        ),
    ]

    response = await actions.container_action(
        fake_session, host, CONTAINER_A[:12], "stop", actor, now=NOW
    )

    assert fake_registry.request_ops == ["docker.list", "docker.stop"]
    assert fake_registry.requests[1][1].payload == {
        "op": "docker.stop",
        "container_id": CONTAINER_A,
    }
    assert fake_registry.requests[1][2] == actions.CONTAINER_REQUEST_TIMEOUT
    assert response.container.id == CONTAINER_A
    assert response.container.state == "exited"
    assert response.container.status == "Exited (0) 2 seconds ago"
    assert response.container.image == f"nginx:1.27@{DIGEST}"
    assert response.audit_id == 1

    row = fake_session.rows[0]
    assert row.action == "container.stop"
    assert row.result == "ok"
    assert row.host_id == HOST_ID
    assert row.user_id == 1
    assert row.error is None
    assert row.duration_ms is not None and row.duration_ms >= 0
    assert f"container_id={CONTAINER_A}" in row.args_summary
    assert "action=stop" in row.args_summary


async def test_container_action_confirms_against_the_cached_listing(
    fake_registry: _FakeRegistry, fake_session: _FakeSession, host: Host, actor: User
) -> None:
    """A listing younger than the TTL answers the confirmation without a second round trip."""
    fake_registry.connected.add(HOST_ID)
    fake_registry.answers = [
        _answer({"containers": [_container_payload(CONTAINER_A, "running", "Up")]}),
        _answer({"container": _container_payload(CONTAINER_A, "running", "Up")}),
    ]
    await actions.list_containers(fake_session, host, now=NOW)

    await actions.container_action(
        fake_session, host, CONTAINER_A[:12], "restart", actor, now=NOW + timedelta(seconds=4)
    )

    assert fake_registry.request_ops == ["docker.list", "docker.restart"]


async def test_container_action_reads_a_listing_the_ttl_has_expired(
    fake_registry: _FakeRegistry, fake_session: _FakeSession, host: Host, actor: User
) -> None:
    """At exactly the TTL the host is asked again, so a stale cache cannot confirm an id."""
    fake_registry.connected.add(HOST_ID)
    fake_registry.answers = [
        _answer({"containers": [_container_payload(CONTAINER_A, "running", "Up")]}),
        _answer({"containers": [_container_payload(CONTAINER_A, "running", "Up")]}),
        _answer({"container": _container_payload(CONTAINER_A, "running", "Up")}),
    ]
    await actions.list_containers(fake_session, host, now=NOW)

    await actions.container_action(
        fake_session,
        host,
        CONTAINER_A[:12],
        "start",
        actor,
        now=NOW + timedelta(seconds=actions.LISTING_TTL_SECONDS),
    )

    assert fake_registry.request_ops == ["docker.list", "docker.list", "docker.start"]


async def test_container_action_refuses_a_container_that_is_not_on_that_host(
    fake_registry: _FakeRegistry, fake_session: _FakeSession, host: Host, actor: User
) -> None:
    """No lifecycle frame is sent for an id the host did not list (plan 0.4.8 negative)."""
    fake_registry.connected.add(HOST_ID)
    fake_registry.answers = [
        _answer({"containers": [_container_payload(CONTAINER_A, "running", "Up")]})
    ]

    with pytest.raises(AppError) as raised:
        await actions.container_action(fake_session, host, CONTAINER_B[:12], "stop", actor, now=NOW)

    assert raised.value.code is ErrorCode.not_found
    assert raised.value.status_code == 404
    assert raised.value.details == {"host_id": HOST_ID}
    assert fake_registry.request_ops == ["docker.list"]
    row = fake_session.rows[0]
    assert row.result == "denied"
    assert row.error == "container_not_on_host"
    assert row.duration_ms == 0
    # The refusal is committed before the raise: get_session rolls the rest back.
    assert fake_session.commits == 1


async def test_container_action_consults_only_the_named_hosts_listing(
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    host: Host,
    other_host: Host,
    actor: User,
) -> None:
    """A container listed on another host never confirms an action on this one."""
    fake_registry.connected.update({HOST_ID, OTHER_HOST_ID})
    fake_registry.answers = [
        _answer({"containers": [_container_payload(CONTAINER_B, "running", "Up")]})
    ]
    await actions.list_containers(fake_session, other_host, now=NOW)
    # This host's own answer lists a different container.
    fake_registry.answers = [
        _answer({"containers": [_container_payload(CONTAINER_A, "running", "Up")]})
    ]

    with pytest.raises(AppError) as raised:
        await actions.container_action(fake_session, host, CONTAINER_B[:12], "stop", actor, now=NOW)

    assert raised.value.code is ErrorCode.not_found
    # The miss was confirmed by asking this host, never by another host's listing.
    assert fake_registry.requests[-1][0] == HOST_ID
    assert fake_registry.request_ops == ["docker.list", "docker.list"]


@pytest.mark.parametrize(
    "container_id",
    ["abc; rm -rf /", "a" * 65, "A" * 12, "", "a" * 11, "zzzzzzzzzzzz"],
    ids=["shell-text", "too-long", "upper-case", "empty", "too-short", "non-hex"],
)
async def test_container_action_refuses_a_malformed_container_id(
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    host: Host,
    actor: User,
    container_id: str,
) -> None:
    """The allowlist refuses the id before a frame exists, and the refusal is audited."""
    fake_registry.connected.add(HOST_ID)

    with pytest.raises(AppError) as raised:
        await actions.container_action(fake_session, host, container_id, "stop", actor, now=NOW)

    assert raised.value.code is ErrorCode.validation_error
    assert fake_registry.requests == []
    assert fake_registry.streams_opened == []
    row = fake_session.rows[0]
    assert row.action == "container.stop"
    assert row.result == "denied"
    assert row.error == "invalid_container_id"
    assert row.duration_ms == 0
    assert fake_session.commits == 1


@pytest.mark.parametrize("action", ["exec", "create", "remove", "pause", "START", ""])
async def test_container_action_refuses_a_verb_outside_the_map(
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    host: Host,
    actor: User,
    action: str,
) -> None:
    """The verb map is closed: nothing outside it is audited, listed or sent."""
    fake_registry.connected.add(HOST_ID)

    with pytest.raises(AppError) as raised:
        await actions.container_action(fake_session, host, CONTAINER_A[:12], action, actor, now=NOW)

    assert raised.value.code is ErrorCode.validation_error
    assert raised.value.details == {"allowed": ["restart", "start", "stop"]}
    assert fake_registry.requests == []
    assert fake_session.rows == []


async def test_container_action_keeps_the_listing_when_the_answer_omits_the_container(
    fake_registry: _FakeRegistry, fake_session: _FakeSession, host: Host, actor: User
) -> None:
    """An answer without a container leaves the listed view in place and still audits ok."""
    fake_registry.connected.add(HOST_ID)
    fake_registry.answers = [
        _answer({"containers": [_container_payload(CONTAINER_A, "running", "Up")]}),
        _answer({}),
    ]

    response = await actions.container_action(
        fake_session, host, CONTAINER_A[:12], "stop", actor, now=NOW
    )

    assert response.container.id == CONTAINER_A
    assert response.container.state == "running"
    assert fake_session.rows[0].result == "ok"


async def test_agent_offline_is_audited_as_an_error_and_another_host_still_answers(
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    host: Host,
    other_host: Host,
    actor: User,
) -> None:
    """A host with no channel answers agent_offline; its neighbours keep working."""
    with pytest.raises(AppError) as raised:
        await actions.container_action(
            fake_session, host, CONTAINER_A[:12], "restart", actor, now=NOW
        )

    assert raised.value.code is ErrorCode.agent_offline
    assert raised.value.status_code == 503
    assert fake_registry.requests[0][0] == HOST_ID
    row = fake_session.rows[0]
    assert row.result == "error"
    assert row.error == "agent offline"
    assert row.error is not None and "***" not in row.error
    assert fake_session.commits == 1

    fake_registry.connected.add(OTHER_HOST_ID)
    fake_registry.answers = [_answer({"containers": []})]
    assert await actions.list_containers(fake_session, other_host, now=NOW) == []


# --------------------------------------------------------------------- image pulls


@pytest.mark.parametrize(
    "reference",
    [
        "nginx; rm -rf /",
        "nginx latest",
        "nginx/../etc",
    ],
)
async def test_pull_image_refuses_a_malformed_reference(
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    host: Host,
    actor: User,
    reference: str,
) -> None:
    """A reference the plan's grammar rejects is audited denied and opens no stream."""
    fake_registry.connected.add(HOST_ID)

    with pytest.raises(AppError) as raised:
        await actions.pull_image(fake_session, host, reference, actor, now=NOW)

    assert raised.value.code is ErrorCode.validation_error
    assert fake_registry.streams_opened == []
    row = fake_session.rows[0]
    assert row.action == "image.pull"
    assert row.result == "denied"
    assert row.error == "invalid_image_reference"
    assert row.duration_ms == 0
    assert fake_session.commits == 1


async def test_pull_image_streams_progress_and_completes_its_audit_row(
    fake_registry: _FakeRegistry, fake_session: _FakeSession, host: Host, actor: User
) -> None:
    """Progress frames are relayed and the one row ends with the resolved digest."""
    fake_registry.connected.add(HOST_ID)
    fake_registry.next_stream = _FakeStream(
        _stream_data({"status": "Pulling fs layer", "id": "abc123", "progress": "[==> ]"}, seq=1),
        _stream_data({"status": "Download complete", "id": "abc123"}, seq=2),
        _stream_data({"digest": DIGEST}, seq=3),
    )

    pull = await actions.pull_image(fake_session, host, PINNED_REFERENCE, actor, now=NOW)

    assert fake_registry.stream_ops == ["docker.pull"]
    assert fake_registry.streams_opened[0][1].payload == {
        "op": "docker.pull",
        "reference": PINNED_REFERENCE,
    }
    opened = fake_session.rows[0]
    assert opened.action == "image.pull"
    assert opened.result == "ok"
    assert opened.duration_ms is None
    assert pull.audit_id == opened.id
    assert pull.reference == PINNED_REFERENCE

    frames = [frame async for frame in pull]

    assert [frame.type for frame in frames] == ["progress", "progress", "done"]
    assert frames[0].status == "Pulling fs layer"
    assert frames[0].id == "abc123"
    assert frames[0].progress == "[==> ]"
    assert frames[1].status == "Download complete"
    assert frames[2].digest == DIGEST
    assert pull.digest == DIGEST
    # The agent's own done frame ends the stream: nothing is sent back to the host.
    assert fake_registry.next_stream.closes == [False]

    assert len(fake_session.updates) == 1
    completed = _sql(fake_session.updates[0])
    assert "UPDATE host_actions" in completed
    assert "result='ok'" in completed
    assert "digest=sha256:bbbb" in completed
    assert "duration_ms=" in completed


async def test_pull_image_ends_with_a_done_frame_when_the_daemon_reports_no_digest(
    fake_registry: _FakeRegistry, fake_session: _FakeSession, host: Host, actor: User
) -> None:
    fake_registry.connected.add(HOST_ID)
    fake_registry.next_stream = _FakeStream(_stream_data({"status": "Pull complete"}))

    pull = await actions.pull_image(fake_session, host, "nginx:1.27", actor, now=NOW)
    frames = [frame async for frame in pull]

    assert [frame.type for frame in frames] == ["progress", "done"]
    assert frames[1].digest is None
    assert pull.digest is None
    assert "result='ok'" in _sql(fake_session.updates[0])


async def test_pull_image_reports_a_stream_failure_as_a_terminal_error_frame(
    fake_registry: _FakeRegistry, fake_session: _FakeSession, host: Host, actor: User
) -> None:
    """A failing stream yields one error frame, redacted, and records the error outcome."""
    fake_registry.connected.add(HOST_ID)
    fake_registry.next_stream = _FakeStream(
        _stream_data({"status": "Pulling fs layer"}),
        AppError(
            code=ErrorCode.agent_error,
            message="daemon refused the pull for https://hooks.slack.com/services/T0/B0/xyz",
            status_code=502,
        ),
    )

    pull = await actions.pull_image(fake_session, host, "nginx:1.27", actor, now=NOW)
    frames = [frame async for frame in pull]

    assert [frame.type for frame in frames] == ["progress", "error"]
    assert frames[1].error is not None
    assert "hooks.slack.com" not in frames[1].error
    assert "***" in frames[1].error
    completed = _sql(fake_session.updates[0])
    assert "result='error'" in completed
    assert "hooks.slack.com" not in completed


async def test_pull_image_records_an_abandoned_pull_as_an_error(
    fake_registry: _FakeRegistry, fake_session: _FakeSession, host: Host, actor: User
) -> None:
    """A drawer the operator closed leaves one row saying the pull did not finish."""
    fake_registry.connected.add(HOST_ID)
    fake_registry.next_stream = _FakeStream(_stream_data({"status": "Pulling fs layer"}))

    pull = await actions.pull_image(fake_session, host, "nginx:1.27", actor, now=NOW)
    await pull.aclose("browser_gone")
    await pull.aclose("browser_gone")

    assert len(fake_session.updates) == 1
    completed = _sql(fake_session.updates[0])
    assert "result='error'" in completed
    assert "browser_gone" in completed
    # The agent still holds the stream open, so it is told to reap it.
    assert fake_registry.next_stream.closes == [True]


async def test_pull_image_audits_an_offline_host_as_an_error(
    fake_registry: _FakeRegistry, fake_session: _FakeSession, host: Host, actor: User
) -> None:
    with pytest.raises(AppError) as raised:
        await actions.pull_image(fake_session, host, "nginx:1.27", actor, now=NOW)

    assert raised.value.code is ErrorCode.agent_offline
    assert fake_session.rows[0].result == "error"
    assert fake_session.rows[0].error == "agent offline"
    assert fake_session.commits == 1


@pytest.mark.parametrize(
    "reference",
    [
        "ghcr.io/owner/app:1.0",
        "quay.io/team/app",
        "registry.example.com/team/app:2.0",
    ],
)
async def test_pull_image_accepts_a_registry_the_host_may_allow(
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    host: Host,
    actor: User,
    reference: str,
) -> None:
    """The registry allowlist is the host's agent configuration, not an API gate.

    An administrator widens ``docker.registry_allowlist`` per host in the agent's
    own configuration (plan 0.4.2), which the control plane holds no copy of, so a
    reference naming a registry other than docker.io opens the pull stream and
    leaves the decision to the agent's own allowlist before any daemon call.
    """
    fake_registry.connected.add(HOST_ID)
    fake_registry.next_stream = _FakeStream(_stream_data({"digest": DIGEST}))

    pull = await actions.pull_image(fake_session, host, reference, actor, now=NOW)
    frames = [frame async for frame in pull]

    assert fake_registry.stream_ops == ["docker.pull"]
    assert fake_registry.streams_opened[0][1].payload == {
        "op": "docker.pull",
        "reference": reference,
    }
    assert [frame.type for frame in frames] == ["done"]
    assert pull.reference == reference
    opened = fake_session.rows[0]
    assert opened.action == "image.pull"
    assert opened.result == "ok"
    assert opened.duration_ms is None
    assert f"reference={reference}" in opened.args_summary


# ------------------------------------------------------------------ container logs


async def test_open_container_logs_audits_at_open_and_completes_on_close(
    fake_registry: _FakeRegistry, fake_session: _FakeSession, host: Host, actor: User
) -> None:
    """One row covers the whole time the drawer was open, and names no path."""
    fake_registry.connected.add(HOST_ID)
    fake_registry.answers = [
        _answer({"containers": [_container_payload(CONTAINER_A, "running", "Up 3 hours")]})
    ]
    fake_registry.next_stream = _FakeStream()

    logs = await actions.open_container_logs(
        fake_session, host, CONTAINER_A[:12], tail=100, follow=True, actor=actor, now=NOW
    )

    assert fake_registry.stream_ops == ["docker.logs"]
    payload = fake_registry.streams_opened[0][1].payload
    assert payload == {
        "op": "docker.logs",
        "container_id": CONTAINER_A,
        "tail": 100,
        "follow": True,
    }
    opened = fake_session.rows[0]
    assert opened.action == "container.logs"
    assert opened.result == "ok"
    assert opened.duration_ms is None
    assert logs.audit_id == opened.id
    assert logs.container_id == CONTAINER_A

    await logs.aclose("client_closed", session=fake_session)
    await logs.aclose("client_closed", session=fake_session)

    assert len(fake_session.updates) == 1
    completed = _sql(fake_session.updates[0])
    assert "result='ok'" in completed
    assert "duration_ms=" in completed
    assert "reason=client_closed" in completed
    assert "tail=100" in completed
    assert fake_registry.next_stream.closed is True


async def test_open_container_logs_bounds_the_tail_and_refuses_a_non_number(
    fake_registry: _FakeRegistry, fake_session: _FakeSession, host: Host, actor: User
) -> None:
    fake_registry.connected.add(HOST_ID)
    fake_registry.answers = [
        _answer({"containers": [_container_payload(CONTAINER_A, "running", "Up")]})
    ]
    fake_registry.next_stream = _FakeStream()

    await actions.open_container_logs(
        fake_session, host, CONTAINER_A[:12], tail=999_999, actor=actor, now=NOW
    )
    assert fake_registry.streams_opened[-1][1].payload["tail"] == actions.CONTAINER_LOG_TAIL_MAX

    await actions.open_container_logs(
        fake_session, host, CONTAINER_A[:12], tail=0, actor=actor, now=NOW
    )
    assert fake_registry.streams_opened[-1][1].payload["tail"] == 1

    with pytest.raises(AppError) as raised:
        await actions.open_container_logs(
            fake_session, host, CONTAINER_A[:12], tail="200", actor=actor, now=NOW
        )
    assert raised.value.code is ErrorCode.validation_error


async def test_open_container_logs_refuses_an_id_on_another_host(
    fake_registry: _FakeRegistry, fake_session: _FakeSession, host: Host, actor: User
) -> None:
    fake_registry.connected.add(HOST_ID)
    fake_registry.answers = [
        _answer({"containers": [_container_payload(CONTAINER_A, "running", "Up")]})
    ]

    with pytest.raises(AppError) as raised:
        await actions.open_container_logs(
            fake_session, host, CONTAINER_B[:12], actor=actor, now=NOW
        )

    assert raised.value.code is ErrorCode.not_found
    assert fake_registry.streams_opened == []
    assert fake_session.rows[0].result == "denied"
    assert fake_session.rows[0].error == "container_not_on_host"
    assert fake_session.commits == 1


# ----------------------------------------------------------------------- terminal


async def test_open_terminal_mints_a_bound_ticket_and_audits_the_session(
    fake_registry: _FakeRegistry, fake_session: _FakeSession, host: Host, actor: User
) -> None:
    fake_registry.connected.add(HOST_ID)

    response = await actions.open_terminal(fake_session, host, actor, 80, 24, now=NOW)

    assert response.ws_url == f"/api/v1/terminals/{response.session_id}"
    assert response.expires_at == NOW + timedelta(seconds=actions.PTY_MAX_SESSION_SECONDS)
    assert response.ticket != ""
    assert fake_registry.stream_ops == ["pty.open"]
    assert fake_registry.streams_opened[0][1].payload == {
        "op": "pty.open",
        "session_id": response.session_id,
        "cols": 80,
        "rows": 24,
    }

    row = fake_session.rows[0]
    assert row.action == "terminal.session"
    assert row.result == "ok"
    assert row.duration_ms is None
    assert row.host_id == HOST_ID
    assert row.user_id == actor.id
    # The row names the geometry and the session, and nothing else about the shell.
    assert row.args_digest == args_digest(
        {"cols": 80, "rows": 24, "session_id": response.session_id}
    )

    stored = actions.session(response.session_id)
    assert stored.cols == 80
    assert stored.rows == 24
    assert stored.host_id == HOST_ID
    assert stored.user_id == actor.id
    assert stored.audit_id == row.id
    assert stored.expires_at == response.expires_at

    consumed = await tickets.consume(
        response.ticket,
        user_id=actor.id,
        resource=TicketResource.stream,
        params={"session_id": response.session_id},
        now=NOW,
    )
    assert consumed.session_id == response.session_id

    second = await actions.open_terminal(fake_session, host, actor, 100, 30, now=NOW)
    with pytest.raises(AppError) as refused:
        await tickets.consume(
            second.ticket,
            user_id=actor.id,
            resource=TicketResource.stream,
            params={"session_id": response.session_id},
            now=NOW,
        )
    assert refused.value.code is ErrorCode.forbidden


@pytest.mark.parametrize("configured_seconds", [60, 7200, 604_800])
async def test_open_terminal_expires_at_follows_the_configured_hard_maximum(
    monkeypatch: pytest.MonkeyPatch,
    settings_factory: Callable[..., Settings],
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    host: Host,
    actor: User,
    configured_seconds: int,
) -> None:
    """The expiry is ``now + settings.pty_max_session_seconds`` (plan 0.4.3).

    ``PTY_MAX_SESSION_SECONDS`` is only the 8-hour default: a deployment that sets
    ``FLEETVIEW_PTY_MAX_SESSION_SECONDS`` inside the setting's 60-604800 s bounds gets
    that ceiling on the session and in the response it returns.
    """
    fake_registry.connected.add(HOST_ID)
    configured = settings_factory(FLEETVIEW_PTY_MAX_SESSION_SECONDS=str(configured_seconds))
    monkeypatch.setattr(actions, "get_settings", lambda: configured)

    response = await actions.open_terminal(fake_session, host, actor, 80, 24, now=NOW)

    expected = NOW + timedelta(seconds=configured_seconds)
    assert response.expires_at == expected
    assert actions.session(response.session_id).expires_at == expected


async def test_open_terminal_refuses_a_third_session_on_the_same_host(
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    host: Host,
    other_host: Host,
    actor: User,
) -> None:
    fake_registry.connected.update({HOST_ID, OTHER_HOST_ID})
    first = await actions.open_terminal(fake_session, host, actor, 80, 24, now=NOW)
    await actions.open_terminal(fake_session, host, actor, 80, 24, now=NOW)

    with pytest.raises(AppError) as raised:
        await actions.open_terminal(fake_session, host, actor, 80, 24, now=NOW)

    assert raised.value.code is ErrorCode.conflict
    assert raised.value.status_code == 409
    assert raised.value.details == {"max_sessions": actions.PTY_MAX_SESSIONS_PER_HOST}
    assert len(actions.sessions_for_host(HOST_ID)) == 2
    assert fake_registry.stream_ops == ["pty.open", "pty.open"]
    denied = fake_session.rows[-1]
    assert denied.result == "denied"
    assert denied.error == "session_limit_reached"
    assert fake_session.commits == 1

    # The ceiling is per host: another host still gets its first shell.
    elsewhere = await actions.open_terminal(fake_session, other_host, actor, 80, 24, now=NOW)
    assert [term.session_id for term in actions.sessions_for_host(OTHER_HOST_ID)] == [
        elsewhere.session_id
    ]
    assert first.session_id != elsewhere.session_id


async def test_open_terminal_refuses_a_viewer_and_bad_geometry(
    fake_registry: _FakeRegistry, fake_session: _FakeSession, host: Host, actor: User
) -> None:
    fake_registry.connected.add(HOST_ID)
    viewer = User(id=2, email="viewer@fleetview.local", role="viewer", password_hash="stub")

    with pytest.raises(AppError) as forbidden:
        await actions.open_terminal(fake_session, host, viewer, 80, 24, now=NOW)

    assert forbidden.value.code is ErrorCode.forbidden
    assert forbidden.value.status_code == 403
    assert fake_registry.streams_opened == []
    assert fake_session.rows[0].result == "denied"
    assert fake_session.rows[0].error == "insufficient_role"
    assert fake_session.commits == 1

    for cols, rows in ((10, 24), (501, 24), (80, 4), (80, 201)):
        with pytest.raises(AppError) as invalid:
            await actions.open_terminal(fake_session, host, actor, cols, rows, now=NOW)
        assert invalid.value.code is ErrorCode.validation_error
    assert fake_registry.streams_opened == []
    assert len(fake_session.rows) == 1
    # Bad geometry is refused before any audit row exists, so nothing was committed.
    assert fake_session.commits == 1


async def test_open_terminal_audits_an_offline_host_as_an_error(
    fake_registry: _FakeRegistry, fake_session: _FakeSession, host: Host, actor: User
) -> None:
    with pytest.raises(AppError) as raised:
        await actions.open_terminal(fake_session, host, actor, 80, 24, now=NOW)

    assert raised.value.code is ErrorCode.agent_offline
    assert raised.value.status_code == 503
    assert fake_registry.streams_opened == []
    row = fake_session.rows[0]
    assert row.action == "terminal.session"
    assert row.result == "error"
    assert row.error == "agent offline"
    assert fake_session.commits == 1
    # The channel is checked before the ticket is minted, so nothing is left behind.
    assert len(tickets) == 0


async def test_open_terminal_revokes_its_ticket_when_the_pty_cannot_open(
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    host: Host,
    actor: User,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A shell that never opened leaves no ticket behind to be replayed."""
    fake_registry.connected.add(HOST_ID)

    def _lose_the_channel(host_id: str, frame: Frame) -> _FakeStream:
        raise _offline(host_id)

    monkeypatch.setattr(fake_registry, "open_stream", _lose_the_channel)

    with pytest.raises(AppError) as raised:
        await actions.open_terminal(fake_session, host, actor, 80, 24, now=NOW)

    assert raised.value.code is ErrorCode.agent_offline
    assert len(tickets) == 0
    assert fake_session.rows[0].result == "error"
    assert fake_session.commits == 1
    assert actions.sessions_for_host(HOST_ID) == []


async def test_terminal_input_sends_one_pty_input_and_never_logs_the_keystrokes(
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    host: Host,
    actor: User,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """What the operator typed reaches the PTY's stdin and no log record."""
    fake_registry.connected.add(HOST_ID)
    response = await actions.open_terminal(fake_session, host, actor, 80, 24, now=NOW)
    stream = fake_registry.next_stream
    assert stream is not None
    typed = "rm -rf / # unit-test keystrokes that must stay out of every log"

    with caplog.at_level(logging.DEBUG, logger="app.services.actions"):
        await actions.terminal_input(response.session_id, typed)

    assert stream.controls == [("pty.input", {"data": typed})]
    assert typed not in caplog.text
    assert all(typed not in str(record.__dict__) for record in caplog.records)

    # An empty chunk is a legitimate input frame — an xterm.js paste of nothing.
    await actions.terminal_input(response.session_id, "")
    assert stream.controls[-1] == ("pty.input", {"data": ""})


async def test_terminal_input_refuses_a_non_string_and_an_unknown_session(
    fake_registry: _FakeRegistry, fake_session: _FakeSession, host: Host, actor: User
) -> None:
    fake_registry.connected.add(HOST_ID)
    response = await actions.open_terminal(fake_session, host, actor, 80, 24, now=NOW)
    stream = fake_registry.next_stream
    assert stream is not None

    with pytest.raises(AppError) as invalid:
        await actions.terminal_input(response.session_id, 5)  # type: ignore[arg-type]

    assert invalid.value.code is ErrorCode.validation_error
    assert invalid.value.status_code == 400
    assert stream.controls == []

    with pytest.raises(AppError) as missing:
        await actions.terminal_input(OTHER_HOST_ID, "typed")

    assert missing.value.code is ErrorCode.not_found
    assert missing.value.status_code == 404
    assert stream.controls == []


async def test_terminal_resize_sends_the_validated_geometry(
    fake_registry: _FakeRegistry, fake_session: _FakeSession, host: Host, actor: User
) -> None:
    fake_registry.connected.add(HOST_ID)
    response = await actions.open_terminal(fake_session, host, actor, 80, 24, now=NOW)
    stream = fake_registry.next_stream
    assert stream is not None

    await actions.terminal_resize(response.session_id, 132, 43)

    assert stream.controls == [("pty.resize", {"cols": 132, "rows": 43})]


@pytest.mark.parametrize(
    ("cols", "rows"),
    [(19, 24), (501, 24), (80, 4), (80, 201), (True, 24), (80, 24.0)],
    ids=["cols-low", "cols-high", "rows-low", "rows-high", "bool-cols", "float-rows"],
)
async def test_terminal_resize_refuses_geometry_outside_the_pty_range(
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    host: Host,
    actor: User,
    cols: Any,
    rows: Any,
) -> None:
    fake_registry.connected.add(HOST_ID)
    response = await actions.open_terminal(fake_session, host, actor, 80, 24, now=NOW)
    stream = fake_registry.next_stream
    assert stream is not None

    with pytest.raises(AppError) as invalid:
        await actions.terminal_resize(response.session_id, cols, rows)

    assert invalid.value.code is ErrorCode.validation_error
    assert invalid.value.status_code == 400
    assert stream.controls == []

    with pytest.raises(AppError) as missing:
        await actions.terminal_resize(OTHER_HOST_ID, 80, 24)

    assert missing.value.code is ErrorCode.not_found
    assert missing.value.status_code == 404


async def test_a_session_goes_idle_at_exactly_the_idle_timeout_and_is_reaped(
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    host: Host,
    actor: User,
    monotonic: _Clock,
) -> None:
    fake_registry.connected.add(HOST_ID)
    response = await actions.open_terminal(fake_session, host, actor, 80, 24, now=NOW)
    session_id = response.session_id
    monotonic.advance(actions.PTY_IDLE_TIMEOUT_SECONDS + 900)

    just_before = NOW + timedelta(seconds=actions.PTY_IDLE_TIMEOUT_SECONDS - 1)
    at_timeout = NOW + timedelta(seconds=actions.PTY_IDLE_TIMEOUT_SECONDS)
    assert actions.is_idle(session_id, now=just_before) is False
    assert actions.is_idle(session_id, now=at_timeout) is True

    actions.touch(session_id, now=at_timeout)
    assert actions.is_idle(session_id, now=at_timeout) is False
    assert actions.is_idle(session_id, now=at_timeout + timedelta(seconds=899)) is False

    closed = await actions.reap_idle_terminals(now=at_timeout + timedelta(seconds=900))

    assert closed == [session_id]
    assert len(fake_session.updates) == 1
    completed = _sql(fake_session.updates[0])
    assert "result='ok'" in completed
    assert f"duration_ms={(actions.PTY_IDLE_TIMEOUT_SECONDS + 900) * 1000}" in completed
    assert "reason=idle_timeout" in completed
    assert fake_registry.next_stream.closes == [True]

    with pytest.raises(AppError) as missing:
        actions.session(session_id)
    assert missing.value.code is ErrorCode.not_found
    assert actions.sessions_for_host(HOST_ID) == []

    # Closing again is a no-op: the browser may close twice, and the reaper has run.
    updates_before = len(fake_session.updates)
    await actions.close_terminal(session_id, "client_closed", now=at_timeout)
    assert len(fake_session.updates) == updates_before
    assert fake_registry.next_stream.closes == [True]


async def test_a_session_past_its_hard_maximum_closes_as_expired(
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    host: Host,
    actor: User,
    monotonic: _Clock,
) -> None:
    fake_registry.connected.add(HOST_ID)
    response = await actions.open_terminal(fake_session, host, actor, 80, 24, now=NOW)
    maximum = NOW + timedelta(seconds=actions.PTY_MAX_SESSION_SECONDS)
    monotonic.advance(actions.PTY_MAX_SESSION_SECONDS)
    actions.touch(response.session_id, now=maximum - timedelta(seconds=1))

    assert actions.is_idle(response.session_id, now=maximum) is True

    closed = await actions.reap_idle_terminals(now=maximum)

    assert closed == [response.session_id]
    completed = _sql(fake_session.updates[0])
    assert "reason=session_expired" in completed
    assert f"duration_ms={actions.PTY_MAX_SESSION_SECONDS * 1000}" in completed


async def test_close_all_terminals_completes_every_audit_row(
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    host: Host,
    other_host: Host,
    actor: User,
    monotonic: _Clock,
) -> None:
    fake_registry.connected.update({HOST_ID, OTHER_HOST_ID})
    await actions.open_terminal(fake_session, host, actor, 80, 24, now=NOW)
    await actions.open_terminal(fake_session, host, actor, 120, 40, now=NOW)
    monotonic.advance(100)
    await actions.open_terminal(
        fake_session, other_host, actor, 80, 24, now=NOW + timedelta(seconds=100)
    )
    monotonic.advance(500)

    closed = await actions.close_all_terminals(now=NOW + timedelta(seconds=600))

    assert closed == 3
    assert len(fake_session.updates) == 3
    assert actions.sessions_for_host(HOST_ID) == []
    assert actions.sessions_for_host(OTHER_HOST_ID) == []
    completed = [_sql(statement) for statement in fake_session.updates]
    assert all("reason=backend_restarted" in statement for statement in completed)
    assert any("duration_ms=600000" in statement for statement in completed)
    assert any("duration_ms=500000" in statement for statement in completed)


async def test_a_stream_open_for_weeks_clamps_its_duration_to_the_column_range(
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    host: Host,
    actor: User,
    monotonic: _Clock,
) -> None:
    """``host_actions.duration_ms`` is an INTEGER column, so a long stream clamps."""
    fake_registry.connected.add(HOST_ID)
    fake_registry.answers = [
        _answer({"containers": [_container_payload(CONTAINER_A, "running", "Up")]})
    ]
    logs = await actions.open_container_logs(
        fake_session, host, CONTAINER_A[:12], actor=actor, now=NOW
    )
    monotonic.advance(40 * 24 * 60 * 60)

    await logs.aclose("container_stopped", session=fake_session)

    assert f"duration_ms={actions._MAX_DURATION_MS}" in _sql(fake_session.updates[0])


def test_touch_and_is_idle_ignore_an_unknown_session() -> None:
    """A frame racing a close has nothing to touch, and an unknown session is not idle."""
    actions.touch("01JQ8Z6T9K4M2X5V7B1C3D5E7Z")
    assert actions.is_idle("01JQ8Z6T9K4M2X5V7B1C3D5E7Z") is False

    with pytest.raises(AppError) as missing:
        actions.session("01JQ8Z6T9K4M2X5V7B1C3D5E7Z")

    assert missing.value.code is ErrorCode.not_found
    assert missing.value.status_code == 404
    assert actions.sessions_for_host(HOST_ID) == []


async def test_reap_keeps_a_session_that_is_still_active(
    fake_registry: _FakeRegistry, fake_session: _FakeSession, host: Host, actor: User
) -> None:
    fake_registry.connected.add(HOST_ID)
    response = await actions.open_terminal(fake_session, host, actor, 80, 24, now=NOW)
    actions.touch(response.session_id, now=NOW + timedelta(seconds=800))

    assert await actions.reap_idle_terminals(now=NOW + timedelta(seconds=1000)) == []
    assert fake_session.updates == []
    assert actions.sessions_for_host(HOST_ID)[0].last_activity_at == NOW + timedelta(seconds=800)


def test_reset_actions_state_forgets_sessions_and_listings() -> None:
    actions._listings[HOST_ID] = (NOW, [])
    assert actions._listings != {}
    actions.reset_actions_state()
    assert actions._listings == {}


# ------------------------------------------------------------- error-path coverage


async def test_container_action_audits_an_agent_refusal_and_re_raises(
    fake_registry: _FakeRegistry, fake_session: _FakeSession, host: Host, actor: User
) -> None:
    fake_registry.connected.add(HOST_ID)
    fake_registry.answers = [
        _answer({"containers": [_container_payload(CONTAINER_A, "running", "Up")]}),
        AppError(
            code=ErrorCode.agent_error, message="daemon error: verb not allowed", status_code=502
        ),
    ]

    with pytest.raises(AppError) as raised:
        await actions.container_action(fake_session, host, CONTAINER_A, "stop", actor, now=NOW)

    assert raised.value.code is ErrorCode.agent_error
    assert fake_registry.requests[1][1].payload == {
        "op": "docker.stop",
        "container_id": CONTAINER_A,
    }
    row = fake_session.rows[0]
    assert row.result == "error"
    assert row.error == "daemon error: verb not allowed"
    assert fake_session.commits == 1


async def test_container_action_accepts_a_full_id_and_an_answer_that_is_the_container(
    fake_registry: _FakeRegistry, fake_session: _FakeSession, host: Host, actor: User
) -> None:
    """A full 64-character id matches exactly, and the answer may be the container."""
    fake_registry.connected.add(HOST_ID)
    fake_registry.answers = [
        _answer({"containers": [_container_payload(CONTAINER_A, "running", "Up")]}),
        _answer(_container_payload(CONTAINER_A, "running", "Up 4 hours")),
    ]

    response = await actions.container_action(
        fake_session, host, CONTAINER_A, "restart", actor, now=NOW
    )

    assert response.container.status == "Up 4 hours"


async def test_container_action_keeps_the_listing_when_the_answer_is_unreadable(
    fake_registry: _FakeRegistry, fake_session: _FakeSession, host: Host, actor: User
) -> None:
    fake_registry.connected.add(HOST_ID)
    fake_registry.answers = [
        _answer({"containers": [_container_payload(CONTAINER_A, "running", "Up")]}),
        _answer({"container": {"id": "not-a-container"}}),
    ]

    response = await actions.container_action(
        fake_session, host, CONTAINER_A[:12], "restart", actor, now=NOW
    )

    assert response.container.id == CONTAINER_A
    assert fake_session.rows[0].result == "ok"


async def test_open_container_logs_refuses_a_malformed_id_and_an_offline_host(
    fake_registry: _FakeRegistry, fake_session: _FakeSession, host: Host, actor: User
) -> None:
    fake_registry.connected.add(HOST_ID)

    with pytest.raises(AppError) as malformed:
        await actions.open_container_logs(fake_session, host, "zz; rm -rf /", actor=actor, now=NOW)

    assert malformed.value.code is ErrorCode.validation_error
    assert fake_registry.requests == []
    assert fake_session.rows[0].result == "denied"
    assert fake_session.rows[0].error == "invalid_container_id"
    assert fake_session.commits == 1

    fake_registry.connected.discard(HOST_ID)
    with pytest.raises(AppError) as offline:
        await actions.open_container_logs(
            fake_session, host, CONTAINER_A[:12], actor=actor, now=NOW
        )

    assert offline.value.code is ErrorCode.agent_offline
    assert fake_session.rows[1].result == "error"
    assert fake_session.rows[1].error == "agent offline"
    assert fake_session.commits == 2


async def test_open_container_logs_audits_a_stream_that_cannot_open(
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    host: Host,
    actor: User,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_registry.connected.add(HOST_ID)
    fake_registry.answers = [
        _answer({"containers": [_container_payload(CONTAINER_A, "running", "Up")]})
    ]

    def _lose_the_channel(host_id: str, frame: Frame) -> _FakeStream:
        raise _offline(host_id)

    monkeypatch.setattr(fake_registry, "open_stream", _lose_the_channel)

    with pytest.raises(AppError) as raised:
        await actions.open_container_logs(
            fake_session, host, CONTAINER_A[:12], actor=actor, now=NOW
        )

    assert raised.value.code is ErrorCode.agent_offline
    assert fake_session.rows[0].result == "error"
    assert fake_session.rows[0].action == "container.logs"
    assert fake_session.commits == 1


async def test_a_failing_audit_completion_never_stops_a_shell_from_closing(
    fake_registry: _FakeRegistry, host: Host, actor: User, fake_session: _FakeSession
) -> None:
    """The row stays open and the failure is logged; the session still goes away."""

    class _BrokenSession(_FakeSession):
        async def execute(self, statement: Any) -> None:
            raise RuntimeError("connection refused for postgresql://u:p@db/x")

    fake_registry.connected.add(HOST_ID)
    response = await actions.open_terminal(fake_session, host, actor, 80, 24, now=NOW)

    await actions.close_terminal(
        response.session_id, "closed_by_operator", session=_BrokenSession()
    )

    assert actions.sessions_for_host(HOST_ID) == []
    assert fake_registry.next_stream.closed is True


async def test_a_naive_clock_is_refused(
    fake_registry: _FakeRegistry, fake_session: _FakeSession, host: Host, actor: User
) -> None:
    fake_registry.connected.add(HOST_ID)

    naive = datetime(2026, 5, 4, 10, 15, 30)
    with pytest.raises(ValueError, match="timezone-aware"):
        await actions.open_terminal(fake_session, host, actor, 80, 24, now=naive)

    response = await actions.open_terminal(fake_session, host, actor, 80, 24, now=NOW)
    with pytest.raises(ValueError, match="timezone-aware"):
        actions.is_idle(response.session_id, now=naive)


# --------------------------------------------------------------- the host row claim
#
# Every operator action claims the host row for update in the transaction that writes
# its ``host_actions`` row: a ``host_actions`` row names its host through an ``ON DELETE
# CASCADE`` foreign key, so a host deleted while the agent is answering must answer ``404
# not_found`` for the host instead of meeting a foreign key with no parent row (plan
# 0.7.3, 0.14.1). Each of the four paths is driven through the refusal it makes before
# any agent round trip, which takes the same claim the success and failure paths take.


async def _refuse_container_action(session: _FakeSession, host: Host, actor: User) -> None:
    """Refuse a container id outside Docker's alphabet, before any frame exists."""
    await actions.container_action(session, host, "not-a-container-id", "stop", actor, now=NOW)


async def _refuse_pull_image(session: _FakeSession, host: Host, actor: User) -> None:
    """Refuse an image reference outside the published grammar."""
    await actions.pull_image(session, host, "nginx; rm -rf /", actor, now=NOW)


async def _refuse_container_logs(session: _FakeSession, host: Host, actor: User) -> None:
    """Refuse a container id outside Docker's alphabet, before any stream exists."""
    await actions.open_container_logs(session, host, "not-a-container-id", actor=actor, now=NOW)


async def _refuse_terminal_session(session: _FakeSession, host: Host, actor: User) -> None:
    """Refuse a caller below the operator role, the first capability gate a shell meets."""
    del actor
    viewer = User(id=2, email="viewer@fleetview.local", role="viewer", password_hash="stub")
    await actions.open_terminal(session, host, viewer, 80, 24, now=NOW)


_REFUSALS = (
    pytest.param(_refuse_container_action, id="container-action"),
    pytest.param(_refuse_pull_image, id="image-pull"),
    pytest.param(_refuse_container_logs, id="container-logs"),
    pytest.param(_refuse_terminal_session, id="terminal-session"),
)


@pytest.mark.parametrize("refuse", _REFUSALS)
async def test_each_operator_action_claims_the_host_row_before_it_audits_a_refusal(
    refuse: Callable[[_FakeSession, Host, User], Awaitable[None]],
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    host: Host,
    actor: User,
) -> None:
    """Each refusal locks the host row and then writes the denied row it holds."""
    with pytest.raises(AppError):
        await refuse(fake_session, host, actor)

    assert len(fake_session.claims) == 1
    claim = _sql(fake_session.claims[0])
    assert "FROM hosts" in claim
    assert f"hosts.id = '{HOST_ID}'" in claim
    assert "FOR UPDATE" in claim
    assert fake_registry.requests == []
    assert fake_registry.streams_opened == []
    rows = fake_session.rows
    assert len(rows) == 1
    assert rows[0].result == "denied"
    assert rows[0].host_id == HOST_ID


@pytest.mark.parametrize("refuse", _REFUSALS)
async def test_each_operator_action_answers_host_not_found_when_the_host_was_deleted(
    refuse: Callable[[_FakeSession, Host, User], Awaitable[None]],
    fake_registry: _FakeRegistry,
    fake_session: _FakeSession,
    host: Host,
    actor: User,
) -> None:
    """A host whose delete committed before the claim answers 404 for the host, no row."""
    fake_session.claimed_host_id = None

    with pytest.raises(AppError) as raised:
        await refuse(fake_session, host, actor)

    assert raised.value.code is ErrorCode.not_found
    assert raised.value.status_code == 404
    assert raised.value.message == "host not found"
    assert raised.value.details == {"host_id": HOST_ID}
    assert len(fake_session.claims) == 1
    assert fake_session.rows == []
    assert fake_session.commits == 0
    assert fake_registry.requests == []
    assert fake_registry.streams_opened == []
