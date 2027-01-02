"""Unit tests for the two credential gates in ``app.api.deps`` running off the event loop.

``app.api.deps`` verifies two argon2id digests on its agent and browser-socket paths:
:func:`app.api.deps._verify_agent_host` checks the presented agent token against
``host_tokens.token_hash`` on every ``/api/v1/agent/*`` request and every agent channel
handshake, and :func:`app.api.deps._socket_user` checks the refresh cookie's secret against
``sessions.refresh_hash`` on every browser socket handshake. Each digest holds a thread for
tens of milliseconds and asks for 64 MiB of memory, so plan 0.14.1's "no blocking calls on the
event loop" holds only while both verifications run on a worker thread.

This suite pins that both do, and that handing them off changed nothing else:

* **Both verifications run off the loop's thread.** A test wraps the callable ``app.api.deps``
  invokes, records the thread it ran on, asserts that thread is not the event-loop thread, and
  — from inside that worker thread — hands a coroutine to the event loop and waits for the
  loop to run it. A loop blocked inside argon2id could never run the coroutine being waited
  on, and the wait is bounded, so a regression that puts the verification back on the loop
  fails this suite instead of hanging it.
* **The agent gate behaves as before.** A valid token returns the host row, clears the host's
  failure count and verifies nothing else; a wrong one raises the uniform ``401`` with the
  message ``agent authentication failed`` and counts one failure; a revoked token row is
  refused before any verification runs; a host whose status an administrator set to
  ``disabled`` is refused the same ``401`` before any verification runs and without a failure
  being counted or anything committed; and the fifth consecutive failure commits the durable
  revocation — ``revoked_at`` set on the token row and the host moved to ``auth_failed`` — as
  two ``UPDATE`` statements rather than as attribute writes on the unlocked rows the gate
  loaded, which a host delete inside the verification window would turn into StaleDataError.
* **The browser-socket gate behaves as before.** A live session whose ``refresh_hash`` matches
  the cookie's secret returns the active user; each of the seven refusal causes still returns
  ``None``, and only the two that need the digest reach it.

No database, no network and no sleep is touched: the session is a fake, the rows are
``SimpleNamespace`` values, and the agent pepper reaches the real verifier through a
``get_settings`` stub monkeypatched onto ``app.security.tokens``, so nothing here reads the
environment. The process-wide ``auth_failures`` tracker and ticket table are emptied around
every test so no state leaks in or out.
"""

from __future__ import annotations

import asyncio
import threading
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest
from starlette.websockets import WebSocket

from app.api import deps
from app.api.deps import REFRESH_COOKIE_NAME
from app.schemas.common import AppError, ErrorCode
from app.security import tokens as token_security
from app.security.jwt import format_refresh_cookie
from app.security.passwords import hash_password
from app.security.tickets import reset_tickets
from app.security.tokens import MAX_AUTH_FAILURES, auth_failures, mint_agent_token

# One canonical 26-character ULID for `hosts.id` and the ids a session row and its user carry.
HOST_ID = "01ARZ3NDEKTSV4RRFFQ69G5FAV"
USER_ID = 7
SESSION_ID = 1

# Both secrets are assembled at run time so no credential-shaped literal sits in this file;
# neither is a deployed value.
AGENT_PEPPER = "unit-deps" + "-pepper" * 6
REFRESH_SECRET = "unit-deps" + "-secret" * 4
WRONG_SECRET = "unit-deps" + "-wrong" * 4

# One real argon2id hash per credential, minted once for the module: each digest costs tens of
# milliseconds of real work, so it is shared rather than rebuilt for every test.
MINTED = mint_agent_token(pepper=AGENT_PEPPER)
WRONG_AGENT_TOKEN = MINTED.token + "-wrong"
REFRESH_HASH = hash_password(REFRESH_SECRET)

# The cookie the browser would send back, correct secret and wrong secret.
REFRESH_COOKIE = format_refresh_cookie(SESSION_ID, REFRESH_SECRET)
WRONG_COOKIE = format_refresh_cookie(SESSION_ID, WRONG_SECRET)

# The wall clock anchors the session rows: a live session expires a day from now and an
# expired one lapsed a second ago, so the fixture stays live whenever the suite runs.
# ``REVOKED_AT`` only needs to be a non-``None`` instant.
REVOKED_AT = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
LIVE_EXPIRY = datetime.now(UTC) + timedelta(days=1)
EXPIRED_AT = datetime.now(UTC) - timedelta(seconds=1)

# The one message every failed agent authentication carries (plan 0.4.2).
AGENT_REFUSAL = "agent authentication failed"


# --- Doubles for the session ------------------------------------------------------


class _Result:
    """The result of one fake statement: ``first()`` answers the prepared row."""

    def __init__(self, row: object | None) -> None:
        self._row = row

    def first(self) -> object | None:
        return self._row


class FakeSession:
    """The request-scoped session as the two verifications use it.

    ``execute`` answers the single join each gate issues with the row a test prepared and
    records every statement, so a test can prove a refusal happened before any query ran;
    ``commit`` counts the one write the fifth agent failure makes.
    """

    def __init__(self, row: object | None = None) -> None:
        self.row = row
        self.statements: list[object] = []
        self.commits = 0

    async def execute(self, statement: object) -> _Result:
        self.statements.append(statement)
        return _Result(self.row)

    async def commit(self) -> None:
        self.commits += 1


def _agent_rows(
    *,
    revoked_at: datetime | None = None,
    status: str = "up",
    token_hash: str = MINTED.token_hash,
) -> tuple[SimpleNamespace, SimpleNamespace]:
    """Return the ``(host, host_token)`` row ``_verify_agent_host`` loads."""
    return (
        SimpleNamespace(id=HOST_ID, status=status),
        SimpleNamespace(host_id=HOST_ID, token_hash=token_hash, revoked_at=revoked_at),
    )


def _socket_rows(
    *,
    revoked_at: datetime | None = None,
    expires_at: datetime | None = None,
    active: bool = True,
    refresh_hash: str = REFRESH_HASH,
) -> tuple[SimpleNamespace, SimpleNamespace]:
    """Return the ``(session, user)`` row ``_socket_user`` loads, live by default."""
    return (
        SimpleNamespace(
            id=SESSION_ID,
            revoked_at=revoked_at,
            expires_at=expires_at if expires_at is not None else LIVE_EXPIRY,
            refresh_hash=refresh_hash,
        ),
        SimpleNamespace(id=USER_ID, role="operator", is_active=active),
    )


def _websocket(cookie: str | None = REFRESH_COOKIE) -> WebSocket:
    """Return a handshake carrying ``cookie``, built from an ASGI scope alone.

    ``_socket_user`` reads the refresh cookie from the handshake's headers and nothing else, so
    the socket needs no live transport: its ``receive`` and ``send`` fail loudly if anything
    ever tries to read from or write to it.
    """
    headers = [
        (b"host", b"testserver"),
        (b"connection", b"upgrade"),
        (b"sec-websocket-version", b"13"),
    ]
    if cookie is not None:
        headers.append((b"cookie", f"{REFRESH_COOKIE_NAME}={cookie}".encode()))
    scope: dict[str, Any] = {
        "type": "websocket",
        "asgi": {"version": "3.0", "spec_version": "2.4"},
        "http_version": "1.1",
        "scheme": "ws",
        "path": "/api/v1/stream",
        "raw_path": b"/api/v1/stream",
        "root_path": "",
        "query_string": b"",
        "headers": headers,
        "client": ("127.0.0.1", 50000),
        "server": ("testserver", 80),
        "subprotocols": [],
        "state": {},
        "extensions": {},
    }

    async def _unused() -> dict[str, Any]:
        raise AssertionError("_socket_user must not read from or write to the socket")

    return WebSocket(scope, _unused, _unused)


# --- The off-loop harness ---------------------------------------------------------


async def _tick(ticks: list[int]) -> None:
    """Run on the event loop: proof that the loop was free while argon2id worked."""
    ticks.append(len(ticks) + 1)


def _record_off_loop(
    monkeypatch: pytest.MonkeyPatch,
    name: str,
    recorded: list[tuple[str, int, tuple[Any, ...]]],
    ticks: list[int],
) -> None:
    """Wrap ``deps.<name>`` so each call records its thread and proves the loop ran.

    The wrapper runs on whichever thread ``app.api.deps`` invokes the function on. It records
    that thread's identity and the arguments, then hands a coroutine to the event loop and
    waits for the loop to run it: the call can only complete while the argon2id work is off
    the loop's own thread, because a loop blocked inside the call could never run the
    coroutine being waited on. The wait is bounded, so a regression that put the call back on
    the loop fails the test rather than hanging the run. ``original`` is the real verifier, so
    the digest is still computed and its answer is still what the gate acts on.
    """
    loop = asyncio.get_running_loop()
    loop_thread = threading.get_ident()
    original = getattr(deps, name)

    def wrapper(*args: Any) -> Any:
        recorded.append((name, threading.get_ident(), args))
        if threading.get_ident() == loop_thread:
            raise AssertionError(f"{name} was called on the event-loop thread")
        asyncio.run_coroutine_threadsafe(_tick(ticks), loop).result(timeout=5)
        return original(*args)

    monkeypatch.setattr(deps, name, wrapper)


@pytest.fixture(autouse=True)
def _clean_process_state(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Empty the shared failure and ticket state and bind the agent pepper to this module.

    ``app.security.tokens`` resolves the pepper through ``get_settings`` on every call, so the
    stub keeps the real verifier working against the digest minted above without any
    ``FLEETVIEW_*`` variable in the environment.
    """
    auth_failures.reset_all()
    reset_tickets()
    monkeypatch.setattr(
        token_security,
        "get_settings",
        lambda: SimpleNamespace(agent_token_pepper=AGENT_PEPPER),
    )
    yield
    auth_failures.reset_all()
    reset_tickets()


# --- The agent token gate ---------------------------------------------------------


async def test_the_agent_token_is_verified_on_a_worker_thread(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A valid token returns the host row, clears the failure count and runs off the loop."""
    loop_thread = threading.get_ident()
    recorded: list[tuple[str, int, tuple[Any, ...]]] = []
    ticks: list[int] = []
    _record_off_loop(monkeypatch, "verify_agent_token", recorded, ticks)
    host, token_row = _agent_rows()
    session = FakeSession(row=(host, token_row))
    auth_failures.record_failure(HOST_ID)
    auth_failures.record_failure(HOST_ID)

    returned = await deps._verify_agent_host(
        session, host_id=HOST_ID, authorization=f"Bearer {MINTED.token}"
    )

    assert returned is host
    assert [name for name, _ident, _args in recorded] == ["verify_agent_token"]
    assert all(ident != loop_thread for _name, ident, _args in recorded)
    assert recorded[0][2] == (MINTED.token, token_row.token_hash)
    # The verification let the loop run a coroutine while it worked.
    assert ticks == [1]
    assert auth_failures.failures(HOST_ID) == 0, "a success clears the consecutive failures"
    assert session.commits == 0


async def test_a_wrong_agent_token_answers_the_uniform_401_and_counts_one_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A wrong token is refused off the loop, counted once and revokes nothing."""
    loop_thread = threading.get_ident()
    recorded: list[tuple[str, int, tuple[Any, ...]]] = []
    ticks: list[int] = []
    _record_off_loop(monkeypatch, "verify_agent_token", recorded, ticks)
    host, token_row = _agent_rows()
    session = FakeSession(row=(host, token_row))

    with pytest.raises(AppError) as refused:
        await deps._verify_agent_host(
            session, host_id=HOST_ID, authorization=f"Bearer {WRONG_AGENT_TOKEN}"
        )

    assert refused.value.status_code == 401
    assert refused.value.code == ErrorCode.unauthorized
    assert refused.value.message == AGENT_REFUSAL
    assert refused.value.details == {}
    assert [name for name, _ident, _args in recorded] == ["verify_agent_token"]
    assert all(ident != loop_thread for _name, ident, _args in recorded)
    assert recorded[0][2] == (WRONG_AGENT_TOKEN, token_row.token_hash)
    assert ticks == [1]
    assert auth_failures.failures(HOST_ID) == 1
    assert token_row.revoked_at is None
    assert host.status == "up"
    assert session.commits == 0


async def test_a_revoked_agent_token_is_refused_before_any_verification(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A revoked token row is refused without spending argon2id work or counting a failure."""
    verified: list[tuple[Any, ...]] = []

    def _never(token: str, token_hash: str) -> bool:
        verified.append((token, token_hash))
        return True

    monkeypatch.setattr(deps, "verify_agent_token", _never)
    host, token_row = _agent_rows(revoked_at=REVOKED_AT)
    session = FakeSession(row=(host, token_row))

    with pytest.raises(AppError) as refused:
        await deps._verify_agent_host(
            session, host_id=HOST_ID, authorization=f"Bearer {MINTED.token}"
        )

    assert refused.value.status_code == 401
    assert refused.value.message == AGENT_REFUSAL
    assert verified == []
    assert len(session.statements) == 1, "the row is read, then its revocation is checked"
    assert auth_failures.failures(HOST_ID) == 0
    assert session.commits == 0


async def test_a_disabled_host_is_refused_before_any_verification(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A disabled host's token is refused with the uniform 401, uncounted, before argon2id.

    The host's status is an administrator's decision, so the refusal is not a failed
    authentication: counting it would revoke the token after five refused reports and
    ``disabled: false`` could never resume the same credential.
    """
    verified: list[tuple[Any, ...]] = []

    def _never(token: str, token_hash: str) -> bool:
        verified.append((token, token_hash))
        return True

    monkeypatch.setattr(deps, "verify_agent_token", _never)
    host, token_row = _agent_rows(status="disabled")
    session = FakeSession(row=(host, token_row))

    with pytest.raises(AppError) as refused:
        await deps._verify_agent_host(
            session, host_id=HOST_ID, authorization=f"Bearer {MINTED.token}"
        )

    assert refused.value.status_code == 401
    assert refused.value.code == ErrorCode.unauthorized
    assert refused.value.message == AGENT_REFUSAL
    assert refused.value.details == {}
    assert verified == [], "a disabled host is refused without spending any verification"
    assert len(session.statements) == 1, "the row is read, then the host's status is checked"
    assert auth_failures.failures(HOST_ID) == 0, "the refusal is not counted"
    assert token_row.revoked_at is None
    assert session.commits == 0


@pytest.mark.parametrize(
    ("host_id", "authorization"),
    [
        pytest.param(HOST_ID, None, id="no-credential"),
        pytest.param(HOST_ID, "Bearer ", id="empty-bearer-credential"),
        pytest.param(HOST_ID, f"Basic {MINTED.token}", id="another-scheme"),
        pytest.param(None, f"Bearer {MINTED.token}", id="no-host-id"),
        pytest.param("not-a-ulid", f"Bearer {MINTED.token}", id="malformed-host-id"),
    ],
)
async def test_an_unusable_agent_credential_is_refused_before_any_query(
    host_id: str | None, authorization: str | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A missing or malformed credential reaches no query and no verification."""
    verified: list[tuple[Any, ...]] = []

    def _never(token: str, token_hash: str) -> bool:
        verified.append((token, token_hash))
        return True

    monkeypatch.setattr(deps, "verify_agent_token", _never)
    session = FakeSession(row=_agent_rows())

    with pytest.raises(AppError) as refused:
        await deps._verify_agent_host(session, host_id=host_id, authorization=authorization)

    assert refused.value.status_code == 401
    assert refused.value.message == AGENT_REFUSAL
    assert verified == []
    assert session.statements == []


async def test_the_fifth_consecutive_failure_commits_the_revocation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The failure that reaches the threshold revokes the token row and marks the host.

    Both halves go out as ``UPDATE`` statements, not as attribute writes on the rows the
    gate loaded: those two rows are read without a row lock and the verification between
    that read and this write lets the loop serve other requests, so a host delete can
    remove them in the window. An attribute write would then flush an ``UPDATE`` matching
    no row and SQLAlchemy would raise ``StaleDataError``, which the API answers
    ``500 internal_error`` where the refusal owes a ``401`` (plan 0.4.2). The host row is
    written first and the token row second, the order ``delete_host`` claims them in.
    """
    loop_thread = threading.get_ident()
    recorded: list[tuple[str, int, tuple[Any, ...]]] = []
    ticks: list[int] = []
    _record_off_loop(monkeypatch, "verify_agent_token", recorded, ticks)
    for _ in range(MAX_AUTH_FAILURES - 1):
        auth_failures.record_failure(HOST_ID)
    host, token_row = _agent_rows()
    session = FakeSession(row=(host, token_row))

    with pytest.raises(AppError) as refused:
        await deps._verify_agent_host(
            session, host_id=HOST_ID, authorization=f"Bearer {WRONG_AGENT_TOKEN}"
        )

    assert refused.value.status_code == 401
    assert refused.value.message == AGENT_REFUSAL
    assert all(ident != loop_thread for _name, ident, _args in recorded)
    assert ticks == [1]
    assert auth_failures.failures(HOST_ID) == MAX_AUTH_FAILURES
    assert session.commits == 1, "the revocation is committed before the refusal is raised"
    assert token_row.revoked_at is None, "the loaded row is not dirtied for a flush"
    assert host.status == "up", "the loaded row is not dirtied for a flush"

    _select, host_write, token_write = session.statements
    assert host_write.table.name == "hosts"
    assert host_write.compile().params == {"id_1": HOST_ID, "status": "auth_failed"}
    assert token_write.table.name == "host_tokens"
    token_params = token_write.compile().params
    assert token_params["host_id_1"] == HOST_ID
    assert isinstance(token_params["revoked_at"], datetime)
    assert "revoked_at IS NULL" in str(token_write), (
        "the guard keeps the first revocation's instant when two requests revoke at once"
    )


# --- The browser-socket gate ------------------------------------------------------


async def test_the_refresh_secret_is_verified_on_a_worker_thread(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A live session whose hash matches the cookie's secret returns the active user."""
    loop_thread = threading.get_ident()
    recorded: list[tuple[str, int, tuple[Any, ...]]] = []
    ticks: list[int] = []
    _record_off_loop(monkeypatch, "verify_password", recorded, ticks)
    session_row, user = _socket_rows()
    session = FakeSession(row=(session_row, user))

    returned = await deps._socket_user(_websocket(REFRESH_COOKIE), session)

    assert returned is user
    assert [name for name, _ident, _args in recorded] == ["verify_password"]
    assert all(ident != loop_thread for _name, ident, _args in recorded)
    assert recorded[0][2] == (REFRESH_SECRET, REFRESH_HASH)
    # The verification let the loop run a coroutine while it worked.
    assert ticks == [1]


@pytest.mark.parametrize(
    ("cookie", "row", "verified"),
    [
        pytest.param(None, _socket_rows(), False, id="no-cookie"),
        pytest.param("", _socket_rows(), False, id="empty-cookie"),
        pytest.param("not-a-cookie", _socket_rows(), False, id="no-separator"),
        pytest.param(REFRESH_COOKIE, None, False, id="no-session-row"),
        pytest.param(REFRESH_COOKIE, _socket_rows(revoked_at=REVOKED_AT), False, id="revoked"),
        pytest.param(REFRESH_COOKIE, _socket_rows(expires_at=EXPIRED_AT), False, id="expired"),
        pytest.param(WRONG_COOKIE, _socket_rows(), True, id="wrong-secret"),
        pytest.param(REFRESH_COOKIE, _socket_rows(active=False), True, id="deactivated-user"),
    ],
)
async def test_a_cookie_naming_no_live_user_still_yields_none(
    cookie: str | None,
    row: tuple[SimpleNamespace, SimpleNamespace] | None,
    verified: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Every refusal cause returns ``None``, and only the digest-checked two reach argon2id.

    The refused rows carry the module's real hash, so the flag is the only thing that says
    whether the secret was compared: the dead rows are refused before the verification and a
    wrong secret or a deactivated account only after it.
    """
    calls: list[tuple[str, str]] = []
    original = deps.verify_password

    def _counted(password: str, stored_hash: str) -> bool:
        calls.append((password, stored_hash))
        return original(password, stored_hash)

    monkeypatch.setattr(deps, "verify_password", _counted)
    session = FakeSession(row=row)

    assert await deps._socket_user(_websocket(cookie), session) is None
    assert bool(calls) is verified
