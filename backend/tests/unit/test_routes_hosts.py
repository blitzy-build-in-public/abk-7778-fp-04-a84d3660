"""Unit tests for ``app.api.routes_hosts``: an agent token's digest is hashed off the event loop.

Both routes that mint an agent token — ``POST /hosts`` and ``POST /hosts/{id}/token`` — call
:func:`app.security.tokens.mint_agent_token`, which computes ``argon2id(pepper + token)`` before
the row is written (plan 0.4.2). This suite holds that work to plan 0.14.1's "no blocking calls
on the event loop": the minter is wrapped so each call records the thread it ran on and proves
the event loop kept running while it did — the wrapper hands a coroutine to the loop from its
worker thread and waits for the loop to run it, which can only complete when the digest is not
computed on the loop's own thread.

The rows the two routes leave behind are pinned beside it. Creation flushes the host before the
token row is added, stores only the ``$argon2id$`` digest and the last four characters, and
returns the plaintext once in ``HostCreated.agent_token``; rotation rewrites the host's single
``host_tokens`` row, clears its revocation and resets the host's consecutive authentication
failures.

The handlers are driven directly with a stub session, because what is asserted is which thread
the mint runs on and what the rows receive, not the HTTP contract. The session answers the
three SELECTs the two routes issue and records every write in the order it was made.
"""

from __future__ import annotations

import asyncio
import string
import threading
from collections.abc import Iterator
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import pytest

import app.settings as settings_module
from app.api import routes_hosts
from app.db.models import Host, HostToken, User
from app.schemas.hosts import HostCreate
from app.security import tokens as tokens_module
from app.security.tokens import MintedAgentToken, auth_failures, verify_agent_token

# Assembled at run time so no credential-shaped literal sits in this file; neither value is a
# real pepper or signing key.
PEPPER = "unit-hosts" + "-pepper" * 8
JWT_SECRET = "unit-hosts" + "-secret" * 8

# ``secrets.token_urlsafe(32)`` renders 32 bytes as 43 unpadded base64url characters.
TOKEN_LENGTH = 43
URLSAFE_ALPHABET = frozenset(string.ascii_letters + string.digits + "-_")

HOST_ID = "01J9Z6Y8QK3M5N7P9R1T3V5X7Z"
HOST_NAME = "sim-host-a"
ADMIN_EMAIL = "admin@fleetview.test"

OLD_DIGEST = "the-digest-of-the-previous-agent-token"
OLD_LAST_FOUR = "9ZqA"
OLD_CREATED_AT = datetime(2026, 4, 1, 8, 0, 0, tzinfo=UTC)
OLD_REVOKED_AT = datetime(2026, 5, 1, 9, 30, 0, tzinfo=UTC)


class _Result:
    """Answers the one accessor each SELECT's result is read through."""

    def __init__(self, *, first: Any = None, scalar: Any = None) -> None:
        self._first = first
        self._scalar = scalar

    def first(self) -> Any:
        return self._first

    def scalar_one_or_none(self) -> Any:
        return self._scalar


class _StubSession:
    """Answers the statements the two token-minting routes issue and records every write."""

    def __init__(self, *, host: Host | None = None, token_row: HostToken | None = None) -> None:
        self._host = host
        self._token_row = token_row
        self.statements: list[Any] = []
        self.log: list[tuple[str, str | None]] = []
        self.added: list[Any] = []
        self.commits = 0

    async def execute(self, statement: Any) -> _Result:
        self.statements.append(statement)
        selected = statement.column_descriptions[0]["expr"]
        if selected is Host.id:
            # ``create_host``'s uniqueness check: no other row holds the name.
            return _Result(first=None)
        if selected is Host:
            return _Result(scalar=self._host)
        if selected is HostToken:
            return _Result(scalar=self._token_row)
        raise AssertionError(f"the route issued a statement this stub does not answer: {selected}")

    def _record(self, action: str, row: Any = None) -> None:
        self.log.append((action, type(row).__name__ if row is not None else None))

    def add(self, row: Any) -> None:
        self._record("add", row)
        self.added.append(row)

    def add_all(self, rows: Any) -> None:
        for row in rows:
            self._record("add_all", row)
            self.added.append(row)

    async def flush(self) -> None:
        self._record("flush")

    async def commit(self) -> None:
        self._record("commit")
        self.commits += 1

    async def rollback(self) -> None:
        self._record("rollback")


@pytest.fixture(autouse=True)
def _stubbed_settings(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Bind the configuration the token helpers read to a stub, and clear the failure counts.

    ``app.security.tokens`` binds ``get_settings`` at import, so it is patched on that module
    too; the stub carries the pepper the mint hashes a fresh agent token with and the signing
    key any other path in the process would read. The process-wide ``auth_failures`` singleton
    is reset before and after every test so no count leaks into another module.
    """
    stub = SimpleNamespace(jwt_secret=JWT_SECRET, agent_token_pepper=PEPPER)
    monkeypatch.setattr(settings_module, "get_settings", lambda: stub)
    monkeypatch.setattr(tokens_module, "get_settings", lambda: stub)
    auth_failures.reset_all()
    try:
        yield
    finally:
        auth_failures.reset_all()


def _admin() -> User:
    """Return the authenticated admin the routes are handed by ``AdminDep``."""
    return User(
        id=1,
        email=ADMIN_EMAIL,
        password_hash=OLD_DIGEST,
        role="admin",
        is_active=True,
        created_at=datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC),
    )


def _is_agent_token(token: str) -> bool:
    """Return ``True`` when ``token`` has the 32-byte URL-safe shape of an agent token."""
    return len(token) == TOKEN_LENGTH and set(token) <= URLSAFE_ALPHABET


async def _tick(ticks: list[int]) -> None:
    """Run on the event loop: proof that the loop was free while argon2 worked."""
    ticks.append(len(ticks) + 1)


def _record_mint_off_loop(
    monkeypatch: pytest.MonkeyPatch,
    recorded: list[int],
    ticks: list[int],
) -> None:
    """Wrap ``routes_hosts.mint_agent_token`` to record its thread and prove the loop ran.

    The wrapper runs on whichever thread the route calls the minter on. It records that
    thread's identity, then hands a coroutine to the event loop and waits for the loop to run
    it: the handshake can only complete while the digest is computed off the loop's own
    thread, because a loop blocked inside the call could never run the coroutine being waited
    on. The wait is bounded so a regression that put the mint back on the loop fails the test
    instead of hanging the run.
    """
    loop = asyncio.get_running_loop()
    loop_thread = threading.get_ident()
    original = routes_hosts.mint_agent_token

    def wrapper(*args: Any, **kwargs: Any) -> MintedAgentToken:
        recorded.append(threading.get_ident())
        if threading.get_ident() == loop_thread:
            raise AssertionError("mint_agent_token was called on the event-loop thread")
        asyncio.run_coroutine_threadsafe(_tick(ticks), loop).result(timeout=5)
        return original(*args, **kwargs)

    monkeypatch.setattr(routes_hosts, "mint_agent_token", wrapper)


async def test_create_host_mints_the_agent_token_on_a_worker_thread(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``POST /hosts`` mints the token off the loop and stores only its argon2id digest."""
    loop_thread = threading.get_ident()
    recorded: list[int] = []
    ticks: list[int] = []
    _record_mint_off_loop(monkeypatch, recorded, ticks)
    session = _StubSession()

    response = await routes_hosts.create_host(
        body=HostCreate(name=HOST_NAME),
        session=session,  # type: ignore[arg-type]
        _actor=_admin(),
    )

    assert len(recorded) == 1
    assert recorded[0] != loop_thread
    assert ticks == [1]
    assert [type(row).__name__ for row in session.added] == ["Host", "HostToken"]
    host, stored = session.added
    assert stored.host_id == host.id
    assert stored.host_id == response.host.id
    assert stored.token_hash.startswith("$argon2id$")
    assert stored.token_hash != response.agent_token
    assert stored.last_four == response.agent_token[-4:]
    # The creation instant is written on the row and named by the response, so the
    # token metadata the create answers is the same the fleet list will read.
    assert stored.created_at is not None
    assert stored.created_at == response.host.token_created_at
    assert response.host.token_last_four == response.agent_token[-4:]
    assert response.host.token_revoked_at is None
    assert verify_agent_token(response.agent_token, stored.token_hash) is True
    assert _is_agent_token(response.agent_token)
    assert response.host.name == HOST_NAME
    assert response.host.status == "pending"
    # The host row is flushed before the token row is added, so the foreign key names a row
    # the database already holds.
    assert session.log == [
        ("add", "Host"),
        ("flush", None),
        ("add", "HostToken"),
        ("commit", None),
    ]
    assert session.commits == 1


async def test_rotate_agent_token_mints_the_new_token_on_a_worker_thread(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``POST /hosts/{id}/token`` mints off the loop and rewrites the host's one token row."""
    loop_thread = threading.get_ident()
    recorded: list[int] = []
    ticks: list[int] = []
    _record_mint_off_loop(monkeypatch, recorded, ticks)
    host = Host(id=HOST_ID, name=HOST_NAME, status="up", report_interval_seconds=30)
    token_row = HostToken(
        host_id=HOST_ID,
        token_hash=OLD_DIGEST,
        last_four=OLD_LAST_FOUR,
        created_at=OLD_CREATED_AT,
        revoked_at=OLD_REVOKED_AT,
    )
    session = _StubSession(host=host, token_row=token_row)
    assert auth_failures.record_failure(HOST_ID) == 1

    response = await routes_hosts.rotate_agent_token(
        id=HOST_ID,
        session=session,  # type: ignore[arg-type]
        _actor=_admin(),
    )

    assert len(recorded) == 1
    assert recorded[0] != loop_thread
    assert ticks == [1]
    assert session.added == []
    assert token_row.token_hash.startswith("$argon2id$")
    assert token_row.token_hash != OLD_DIGEST
    assert token_row.token_hash != response.agent_token
    assert token_row.last_four == response.agent_token[-4:]
    assert token_row.created_at != OLD_CREATED_AT
    assert token_row.created_at.tzinfo is not None
    assert token_row.revoked_at is None
    assert verify_agent_token(response.agent_token, token_row.token_hash) is True
    assert _is_agent_token(response.agent_token)
    assert session.commits == 1
    assert auth_failures.failures(HOST_ID) == 0
