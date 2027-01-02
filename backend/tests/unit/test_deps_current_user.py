"""Unit tests for the dashboard credential gate's store-outage contract in ``app.api.deps``.

``get_current_user`` reads the caller's ``users`` row by primary key, and that read is the
first store access on every authenticated dashboard route. While PostgreSQL is unreachable
the driver raises a connectivity failure — ``ConnectionRefusedError``, an ``OSError``, when
the engine cannot connect at all, and ``sqlalchemy.exc.OperationalError`` when a pooled
connection drops mid-session — and without classification that exception reaches
``app.main.handle_unhandled_exception`` as ``500 internal_error``. The gate classifies it
through ``app.db.session.database_unavailable`` and answers ``503 storage_unavailable`` in
the uniform envelope instead (plan 0.3.3, 0.14.1).

What the suite pins:

* a connectivity failure on the row read answers ``503`` with code ``storage_unavailable``,
  the one fixed sentence and empty ``details`` — never the driver's own text, which can
  name the target — with the driver's exception as the ``AppError``'s cause;
* one WARNING line names the gate, ``dashboard authentication``, and the exception class
  only;
* nothing else is reclassified: an ``AppError`` a gate already chose and a programming
  defect (``RuntimeError``) propagate unchanged and log nothing;
* the credential is checked before the store is read, so a missing bearer token is the
  same ``401`` whatever state the store is in;
* the success path is unchanged: the row is loaded once by primary key and the identity is
  stashed on ``request.state.user``.

No database, no network and no sleep is touched: the session is a fake whose only method
is ``get``, the token claims are handed to the gate by a monkeypatched ``decode_token``,
and the request is built from an ASGI scope alone.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest
import sqlalchemy as sa
from starlette.requests import Request

from app.api import deps
from app.db.models import User
from app.schemas.common import AppError, ErrorCode
from app.security.jwt import TokenClaims

# The account every signed-in caller in this suite is; a plain integer id like the ones
# ``users.id`` assigns.
USER_ID = 7

# The one sentence an unreachable relational store answers with (``app.db.session``).
UNAVAILABLE_MESSAGE = "the relational store is unavailable"

# The WARNING line the gate writes: the gate's name and the exception class only.
DASHBOARD_OUTAGE_WARNING = (
    "dashboard authentication could not reach PostgreSQL (%s); answering storage_unavailable"
)

# The bearer credential a signed-in caller presents; the signature is checked by
# ``decode_token``, which every test here monkeypatches past.
BEARER = "unit-dashboard-access-token"

# The claims a live access token verifies to; the gate reads only ``user_id`` from them,
# and the other members are filled so the dataclass is complete.
NOW = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
CLAIMS = TokenClaims(
    user_id=USER_ID,
    role="viewer",
    jti="01J2Q3R4S5T6V7W8X9Y0Z1A2B3",
    issued_at=NOW,
    expires_at=NOW + timedelta(minutes=15),
)


class FakeSession:
    """The request-scoped session as the dashboard gate uses it: one ``get`` by key.

    ``error`` makes that read raise whatever a test configured; otherwise the row a test
    prepared is answered. Every ``(entity, ident)`` pair is recorded, so a test can prove
    which row was asked for and that a refused credential asked for none.
    """

    def __init__(self, row: object | None = None, error: Exception | None = None) -> None:
        self.row = row
        self.error = error
        self.keys: list[tuple[object, object]] = []

    async def get(self, entity: object, ident: object) -> object | None:
        self.keys.append((entity, ident))
        if self.error is not None:
            raise self.error
        return self.row


def _user_row(*, active: bool = True) -> SimpleNamespace:
    """Return the ``users`` row the gate loads by primary key."""
    return SimpleNamespace(id=USER_ID, role="viewer", is_active=active)


def _request(token: str | None) -> Request:
    """Return a request carrying ``token`` as its ``Authorization: Bearer`` credential."""
    headers = [(b"host", b"testserver")]
    if token is not None:
        headers.append((b"authorization", f"Bearer {token}".encode()))
    scope: dict[str, Any] = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": "/api/v1/hosts",
        "raw_path": b"/api/v1/hosts",
        "query_string": b"",
        "headers": headers,
        "client": ("127.0.0.1", 50000),
        "server": ("testserver", 80),
        "state": {},
    }
    return Request(scope)


def _verified_token(monkeypatch: pytest.MonkeyPatch) -> None:
    """Hand the gate the claims a verified access token carries, verifying nothing."""
    monkeypatch.setattr(deps, "decode_token", lambda _token: CLAIMS)


def _connection_refused() -> OSError:
    """Return what a connect attempt raises while PostgreSQL is down."""
    return ConnectionRefusedError(111, "Connection refused")


def _connection_lost() -> sa.exc.OperationalError:
    """Return what SQLAlchemy raises when a pooled connection drops mid-session."""
    return sa.exc.OperationalError("SELECT users.id FROM users", {}, _connection_refused())


@pytest.mark.parametrize(
    ("make_error", "class_name"),
    [
        pytest.param(_connection_refused, "ConnectionRefusedError", id="connect-refused"),
        pytest.param(_connection_lost, "OperationalError", id="connection-lost"),
    ],
)
async def test_a_store_outage_on_the_user_read_answers_storage_unavailable(
    make_error: Callable[[], Exception],
    class_name: str,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A connectivity failure on the row read is the 503 envelope, not an unhandled 500."""
    _verified_token(monkeypatch)
    error = make_error()
    session = FakeSession(error=error)
    request = _request(BEARER)

    with (
        caplog.at_level(logging.WARNING, logger="app.api.deps"),
        pytest.raises(AppError) as refused,
    ):
        await deps.get_current_user(request, session)

    answer = refused.value
    assert answer.status_code == 503
    assert answer.code == ErrorCode.storage_unavailable
    assert answer.message == UNAVAILABLE_MESSAGE
    assert answer.details == {}
    assert answer.__cause__ is error
    assert session.keys == [(User, USER_ID)], "the failure is the one primary-key read"
    assert not hasattr(request.state, "user"), "a refused caller is stashed nowhere"
    records = [record for record in caplog.records if record.name == "app.api.deps"]
    assert [record.getMessage() for record in records] == [DASHBOARD_OUTAGE_WARNING % class_name]
    assert all("Connection refused" not in record.getMessage() for record in records)


async def test_a_defect_on_the_user_read_is_re_raised_unchanged(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A programming defect is not an outage: it propagates and warns about nothing."""
    _verified_token(monkeypatch)
    defect = RuntimeError("boom")

    with (
        caplog.at_level(logging.WARNING, logger="app.api.deps"),
        pytest.raises(RuntimeError) as raised,
    ):
        await deps.get_current_user(_request(BEARER), FakeSession(error=defect))

    assert raised.value is defect
    assert [record for record in caplog.records if record.name == "app.api.deps"] == []


async def test_an_app_error_the_gate_already_chose_is_never_reclassified(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An ``AppError`` is a decision, not an outage: it propagates as it stands."""
    _verified_token(monkeypatch)
    decided = AppError(
        code=ErrorCode.unauthorized, message="access token is not valid", status_code=401
    )

    with pytest.raises(AppError) as raised:
        await deps.get_current_user(_request(BEARER), FakeSession(error=decided))

    assert raised.value is decided
    assert raised.value.status_code == 401
    assert raised.value.code == ErrorCode.unauthorized


async def test_a_missing_credential_is_refused_before_the_store_is_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No bearer token is the same ``401`` whatever state the store is in."""
    _verified_token(monkeypatch)
    session = FakeSession(error=_connection_refused())

    with pytest.raises(AppError) as refused:
        await deps.get_current_user(_request(token=None), session)

    assert refused.value.status_code == 401
    assert refused.value.code == ErrorCode.unauthorized
    assert session.keys == []


async def test_a_live_token_loads_the_row_by_primary_key_and_stashes_the_user(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The success path is unchanged: one keyed read, then the row is stashed on state."""
    _verified_token(monkeypatch)
    user = _user_row()
    session = FakeSession(row=user)
    request = _request(BEARER)

    returned = await deps.get_current_user(request, session)

    assert returned is user
    assert session.keys == [(User, USER_ID)]
    assert request.state.user is user
