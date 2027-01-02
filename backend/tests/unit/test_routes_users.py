"""Unit tests for ``app.api.routes_users``: hashing off the loop and live-credential revocation.

Both routes that write a password — ``POST /users`` and ``PATCH /users/{id}`` — hand the
plaintext to :func:`app.security.passwords.hash_password` and store only the argon2id
encoding (plan 0.4.7). This suite holds that work to plan 0.14.1's "no blocking calls on the
event loop": the hasher is wrapped so each call records the thread it ran on and proves the
event loop kept running while it did — the wrapper hands a coroutine to the loop from its
worker thread and waits for the loop to run it, which can only complete when the digest is
not computed on the loop's own thread.

The same file holds ``PATCH /users/{id}``'s revocation pass to plan 0.7.2 and 0.4.5: a new
password or a deactivation revokes the account's live ``sessions`` rows inside the change's
own transaction and then voids its tickets and closes its dashboard sockets; a role-only
change and a reactivation do none of it.

The handlers are driven directly with a stub session, because what is asserted is which
thread the hash runs on, which statement the revocation issues and what the row receives,
not the HTTP contract; the session answers the one uniqueness SELECT ``create_user`` issues
and the ``session.get`` and ``session.refresh`` calls both routes make, and records every
statement, commit and write in order.
"""

from __future__ import annotations

import asyncio
import threading
from datetime import UTC, datetime
from typing import Any

import pytest

from app.api import routes_users
from app.db.models import User
from app.schemas.users import UserCreate, UserUpdate
from app.security.passwords import verify_password

# Fixture values, never a credential supplied through an environment.
NEW_PASSWORD = "correct horse battery staple"
OLD_DIGEST = "the-digest-of-the-previous-password"
ADMIN_EMAIL = "admin@fleetview.test"
NEW_EMAIL = "new.operator@fleetview.test"


class _Result:
    """The one read ``create_user``'s uniqueness check takes from a statement's result."""

    def __init__(self, first: Any = None) -> None:
        self._first = first

    def first(self) -> Any:
        return self._first


class _StubSession:
    """Answers the statements the two user routes issue, and records every write."""

    def __init__(self, *, existing: User | None = None, email_taken: bool = False) -> None:
        self._existing = existing
        self._email_taken = email_taken
        self.statements: list[Any] = []
        self.added: list[User] = []
        self.commits = 0
        # The order the handler drives the session, so a case can assert that the session
        # revocation executed before the commit and the teardown ran after it.
        self.events: list[str] = []

    async def execute(self, statement: Any) -> _Result:
        self.events.append("execute")
        self.statements.append(statement)
        return _Result(first=(1,) if self._email_taken else None)

    async def get(self, _model: Any, ident: int) -> User | None:
        if self._existing is not None and self._existing.id == ident:
            return self._existing
        return None

    def add(self, row: User) -> None:
        self.added.append(row)

    async def commit(self) -> None:
        self.commits += 1
        self.events.append("commit")

    async def refresh(self, row: User) -> None:
        """Supply what PostgreSQL would return for the columns the response model reads."""
        if row.id is None:
            row.id = 42
        if row.created_at is None:
            row.created_at = datetime.now(tz=UTC)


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


async def _tick(ticks: list[int]) -> None:
    """Run on the event loop: proof that the loop was free while argon2 worked."""
    ticks.append(len(ticks) + 1)


def _record_hash_off_loop(
    monkeypatch: pytest.MonkeyPatch,
    recorded: list[tuple[tuple[Any, ...], int]],
    ticks: list[int],
) -> None:
    """Wrap ``routes_users.hash_password`` to record its thread and prove the loop ran.

    The wrapper runs on whichever thread the route calls the hasher on. It records that
    thread's identity, then hands a coroutine to the event loop and waits for the loop to run
    it: the handshake can only complete while the digest is computed off the loop's own
    thread, because a loop blocked inside the call could never run the coroutine being waited
    on. The wait is bounded so a regression that put the hash back on the loop fails the test
    instead of hanging the run.
    """
    loop = asyncio.get_running_loop()
    loop_thread = threading.get_ident()
    original = routes_users.hash_password

    def wrapper(*args: Any) -> str:
        recorded.append((args, threading.get_ident()))
        if threading.get_ident() == loop_thread:
            raise AssertionError("hash_password was called on the event-loop thread")
        asyncio.run_coroutine_threadsafe(_tick(ticks), loop).result(timeout=5)
        return original(*args)

    monkeypatch.setattr(routes_users, "hash_password", wrapper)


async def test_create_user_hashes_the_password_on_a_worker_thread(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``POST /users`` computes the argon2id digest off the loop and stores only that digest."""
    loop_thread = threading.get_ident()
    recorded: list[tuple[tuple[Any, ...], int]] = []
    ticks: list[int] = []
    _record_hash_off_loop(monkeypatch, recorded, ticks)
    session = _StubSession()

    response = await routes_users.create_user(
        payload=UserCreate(email=NEW_EMAIL, role="viewer", password=NEW_PASSWORD),
        admin=_admin(),
        session=session,  # type: ignore[arg-type]
    )

    assert recorded == [((NEW_PASSWORD,), recorded[0][1])]
    assert recorded[0][1] != loop_thread
    assert ticks == [1]
    assert len(session.added) == 1
    stored = session.added[0]
    assert stored.email == NEW_EMAIL
    assert stored.password_hash.startswith("$argon2id$")
    assert stored.password_hash != NEW_PASSWORD
    assert verify_password(NEW_PASSWORD, stored.password_hash) is True
    assert session.commits == 1
    assert response.user.email == NEW_EMAIL
    assert response.user.id == 42


async def test_update_user_hashes_a_new_password_on_a_worker_thread(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``PATCH /users/{id}`` computes the new argon2id digest off the loop and stores it."""
    loop_thread = threading.get_ident()
    recorded: list[tuple[tuple[Any, ...], int]] = []
    ticks: list[int] = []
    _record_hash_off_loop(monkeypatch, recorded, ticks)
    existing = User(
        id=9,
        email=NEW_EMAIL,
        password_hash=OLD_DIGEST,
        role="viewer",
        is_active=True,
        created_at=datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC),
    )
    session = _StubSession(existing=existing)

    response = await routes_users.update_user(
        9,
        payload=UserUpdate(password=NEW_PASSWORD),
        admin=_admin(),
        session=session,  # type: ignore[arg-type]
    )

    assert recorded == [((NEW_PASSWORD,), recorded[0][1])]
    assert recorded[0][1] != loop_thread
    assert ticks == [1]
    assert existing.password_hash.startswith("$argon2id$")
    assert verify_password(NEW_PASSWORD, existing.password_hash) is True
    assert session.commits == 1
    assert response.user.id == 9


def _existing_user(user_id: int, *, is_active: bool = True) -> User:
    """Return the row ``PATCH /users/{id}`` loads: a viewer, so the admin guard stays idle."""
    return User(
        id=user_id,
        email=NEW_EMAIL,
        password_hash=OLD_DIGEST,
        role="viewer",
        is_active=is_active,
        created_at=datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC),
    )


def _record_revocation(
    monkeypatch: pytest.MonkeyPatch, events: list[str]
) -> tuple[list[int], list[tuple[int, int, str | None]]]:
    """Spy on the ticket store and the realtime hub, recording the teardown calls in order.

    Both are spied on through the names ``update_user`` reaches them by — the
    ``routes_users.tickets`` singleton and ``routes_users.realtime.hub`` — so the store and
    the hub stay the real objects and only the two calls are intercepted.
    """
    revoked: list[int] = []
    closed: list[tuple[int, int, str | None]] = []

    async def _revoke(user_id: int) -> int:
        events.append("revoke_tickets")
        revoked.append(user_id)
        return 0

    async def _close(user_id: int, code: int = 1000, reason: str | None = None) -> int:
        events.append("close_sockets")
        closed.append((user_id, code, reason))
        return 0

    monkeypatch.setattr(routes_users.tickets, "revoke_for_user", _revoke)
    monkeypatch.setattr(routes_users.realtime.hub, "close_user", _close)
    return revoked, closed


def _session_revocations(session: _StubSession) -> list[Any]:
    """Return the recorded statements whose compiled SQL updates the ``sessions`` table."""
    return [statement for statement in session.statements if "UPDATE sessions" in str(statement)]


@pytest.mark.parametrize(
    ("payload", "reason"),
    [
        (UserUpdate(password=NEW_PASSWORD), "credentials changed"),
        (UserUpdate(is_active=False), "account deactivated"),
        (UserUpdate(password=NEW_PASSWORD, is_active=False), "credentials changed"),
    ],
    ids=["password", "deactivated", "password-and-deactivated"],
)
async def test_update_user_revokes_live_credentials_when_access_is_withdrawn(
    monkeypatch: pytest.MonkeyPatch,
    payload: UserUpdate,
    reason: str,
) -> None:
    """A new password or a deactivation revokes sessions before commit and teardown after."""
    existing = _existing_user(9)
    session = _StubSession(existing=existing)
    revoked, closed = _record_revocation(monkeypatch, session.events)

    response = await routes_users.update_user(
        9,
        payload=payload,
        admin=_admin(),
        session=session,  # type: ignore[arg-type]
    )

    assert response.user.id == 9
    revocations = _session_revocations(session)
    assert len(revocations) == 1, "the change revokes the account's live sessions in one UPDATE"
    assert "revoked_at" in str(revocations[0])
    assert revoked == [9]
    assert closed == [(9, 1000, reason)], "the socket closes with the normal code and the reason"
    assert session.events == ["execute", "commit", "revoke_tickets", "close_sockets"], (
        "the session revocation lands in the change's transaction and the teardown after it"
    )


@pytest.mark.parametrize(
    ("payload", "initially_active"),
    [
        (UserUpdate(role="operator"), True),
        (UserUpdate(is_active=True), False),
    ],
    ids=["role-only", "reactivation"],
)
async def test_update_user_leaves_live_credentials_alone_when_access_is_not_withdrawn(
    monkeypatch: pytest.MonkeyPatch,
    payload: UserUpdate,
    initially_active: bool,
) -> None:
    """A role-only change and a reactivation revoke no session, ticket or socket."""
    existing = _existing_user(9, is_active=initially_active)
    session = _StubSession(existing=existing)
    revoked, closed = _record_revocation(monkeypatch, session.events)

    response = await routes_users.update_user(
        9,
        payload=payload,
        admin=_admin(),
        session=session,  # type: ignore[arg-type]
    )

    assert response.user.id == 9
    assert session.statements == [], "no sessions UPDATE is issued"
    assert revoked == []
    assert closed == []
    assert session.events == ["commit"]
