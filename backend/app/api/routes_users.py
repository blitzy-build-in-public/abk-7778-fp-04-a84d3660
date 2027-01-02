"""Admin-only administration of the dashboard accounts (plan 0.7.3).

Three routes and nothing else: ``GET /users`` lists the accounts, ``POST /users`` creates
one and ``PATCH /users/{id}`` changes the role, the active flag or the password of an
existing one. Every one of them is admin-only, and that is the whole of the authorization:
each route declares :data:`app.api.deps.AdminDep`, the alias of ``require_role("admin")``,
so a handler receives a caller who has already been authorised and never inspects
``user.role`` itself (plan 0.14.2, "authorization checked in a dependency, not inside
handlers").

Plan 0.9.2 puts the rest of account management out of scope, and none of it is here: no
single sign-on, no invitation or password-reset email, no multi-factor authentication and
no organisation or tenant scoping. Accounts are local; an administrator creates one with a
password and changes that password directly.

Four decisions are recorded here because a reader would otherwise expect the opposite:

* **The plaintext password reaches one call and nowhere else.** It is handed to
  :func:`app.security.passwords.hash_password` through ``asyncio.to_thread``, so the
  argon2id digest is computed on a worker thread and the event loop keeps serving while it
  runs (plan 0.14.1); the row keeps only the argon2id encoding, and
  :class:`~app.schemas.users.UserRead` declares no field for a hash or a password — so the
  response model, not a handler's memory, is what keeps a credential off the wire
  (plan 0.4.7). No message raised here repeats an address, a password or a hash.
* **Email uniqueness is case-insensitive; the stored address keeps the caller's casing.**
  The check compares ``lower(users.email)`` against the stripped, lower-cased input, so
  ``Ops@example.com`` cannot be created beside an existing ``ops@example.com``, while the
  row stores the address as it was written (minus surrounding whitespace) — the behaviour
  :mod:`app.schemas.users` documents for its ``EmailAddress`` type, and what lets a seeded
  administrator echo back unchanged.
* **The last active admin cannot be locked out.** Deactivating or demoting the only active
  ``admin`` would leave a fleet nobody can administer, because every route that could
  restore an admin — this one included — is admin-only; that one change is refused with
  ``409 conflict``. Everything else follows the request's fields verbatim.
* **A credential or status change ends every live credential the account holds.** Setting
  a password or deactivating an account revokes that account's live ``sessions`` rows in
  the same transaction as the change, so a refresh cookie captured beforehand cannot mint
  another access token for the rest of its 7-day life (plan 0.7.2), and after the commit
  voids its outstanding single-use tickets and closes its open dashboard sockets, the
  teardown logout performs (plan 0.4.5). A role-only change revokes nothing:
  :func:`app.api.deps.get_current_user` reads ``users.role`` on every request, so the next
  request already sees the new role (plan 0.3.2).

Both mutations answer with :class:`~app.schemas.users.UserResponse` — plan 0.7.3's
``{user}`` shape, which the dashboard client reads — and ``GET /users`` answers with a
plain list of :class:`~app.schemas.users.UserRead`.

The SQL lives in this module rather than in an ``app.services`` module. Each operation is
one statement over one table plus, at most, a uniqueness check and a count of the
remaining admins; a service module would be a passthrough for every function in it. The
convention of :mod:`app.api` that routers delegate to ``app.services`` is about business
logic worth its own module, and this surface has none.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from typing import Any, Final

from fastapi import APIRouter, status
from sqlalchemy import func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import AdminDep, SessionDep
from app.db.models import Role as DbRole
from app.db.models import Session as SessionRow
from app.db.models import User
from app.schemas.common import AppError, ErrorCode, ErrorEnvelope
from app.schemas.users import UserCreate, UserRead, UserResponse, UserUpdate
from app.security.passwords import hash_password
from app.security.tickets import tickets
from app.services import realtime

__all__ = ["router"]

# Every route in this module is mounted by ``app.main`` under ``/api/v1``, so the two
# paths below are published as ``/api/v1/users`` and ``/api/v1/users/{id}``. The list and
# create routes register an empty path under the prefix: with a prefix in place that is
# the collection URL itself, whereas a ``"/"`` path would publish a trailing slash and
# rely on a redirect for the URL clients actually call.
router = APIRouter(prefix="/users", tags=["users"])

# "admin" as the persistence layer spells it. Taken from the ``Role`` enum rather than
# restated, so the last-admin guard below and the SQL that counts the remaining admins
# cannot drift from the value ``users.role`` is constrained to.
_ADMIN_ROLE: Final[str] = DbRole.admin.value

# PostgreSQL's SQLSTATE for a unique-constraint violation. It is what turns a creation that
# slips past the pre-check into ``409 conflict`` instead of a ``500``.
_UNIQUE_VIOLATION: Final[str] = "23505"

# The most accounts one list read returns. Plan 0.7.3 publishes ``GET /users`` as a flat
# array with no pagination envelope, so this ceiling is what bounds the accounts a single
# request can read; 500 seats far past the administrative accounts the plan sizes for.
_MAX_USER_ROWS: Final[int] = 500

# Fixed refusal texts. None of them repeats an address, a password or a hash: the duplicate
# refusal is worded so that it identifies the caller's own mistake without confirming which
# other account, if any, holds the address.
_EMAIL_TAKEN: Final[str] = "an account with this email address already exists"
_LAST_ADMIN: Final[str] = "the last active admin account cannot be demoted or deactivated"
_USER_NOT_FOUND: Final[str] = "no user has this id"

# The close reasons the realtime hub carries on the frame that ends an account's open
# dashboard sockets when its live credentials are withdrawn (plan 0.4.5). Fixed strings,
# never anything the request wrote: the frame tells the browser why it was closed without
# echoing a field of the payload back to it.
_CREDENTIALS_CHANGED: Final[str] = "credentials changed"
_ACCOUNT_DEACTIVATED: Final[str] = "account deactivated"

# The two refusals every route here can answer with, declared so the OpenAPI document
# describes them: FastAPI documents only the success shape otherwise. The 401 is
# ``get_current_user``'s — no valid, unexpired access token — and the 403 is
# ``require_role("admin")``'s, returned both for a role below admin and for a deactivated
# account.
_ADMIN_RESPONSES: dict[int | str, dict[str, Any]] = {
    401: {"model": ErrorEnvelope, "description": "No valid access token was presented."},
    403: {"model": ErrorEnvelope, "description": "The caller's role does not include admin."},
}


def _conflict(message: str) -> AppError:
    """Return the ``409 conflict`` a collision with existing state answers with."""
    return AppError(code=ErrorCode.conflict, message=message, status_code=409)


async def _email_in_use(session: AsyncSession, email: str) -> bool:
    """Return ``True`` when any account already holds ``email``, ignoring case.

    The comparison is ``lower(users.email) = lower(:email)``: the stored address keeps the
    casing the caller created it with, so an exact match would let ``Ops@example.com`` and
    ``ops@example.com`` exist side by side as two accounts an operator cannot tell apart.
    The search is over the whole table, which is what makes this a uniqueness check rather
    than a lookup: the users table is a control-plane table of accounts, not a fleet-scale
    one, so a sequential scan is the right plan here.
    """
    statement = select(User.id).where(func.lower(User.email) == email.strip().lower()).limit(1)
    return (await session.execute(statement)).first() is not None


async def _other_active_admins(session: AsyncSession, *, excluding_id: int) -> int:
    """Return how many active administrators remain besides the account ``excluding_id``."""
    statement = (
        select(func.count())
        .select_from(User)
        .where(
            User.role == _ADMIN_ROLE,
            User.is_active.is_(True),
            User.id != excluding_id,
        )
    )
    return int(await session.scalar(statement) or 0)


def _is_unique_violation(error: IntegrityError) -> bool:
    """Return ``True`` when ``error`` is PostgreSQL's unique violation (SQLSTATE 23505).

    Only that code becomes a ``409``; any other integrity error — a constraint this handler
    has no business meeting — is re-raised, because reporting it as a duplicate address
    would send an operator looking for a cause that is not there. The driver's own message
    is never repeated: it carries the offending key value, which is the address.
    """
    return getattr(error.orig, "pgcode", None) == _UNIQUE_VIOLATION


@router.get(
    "",
    response_model=list[UserRead],
    responses=_ADMIN_RESPONSES,
    summary="List the dashboard accounts",
)
async def list_users(admin: AdminDep, session: SessionDep) -> list[UserRead]:
    """Return the dashboard accounts, oldest first.

    Ordered by ``created_at`` with the id as a tiebreaker: accounts the seed CLI creates in
    one transaction share a transaction timestamp, and a listing whose order could change
    between two requests is one an operator comparing two screens — or a test — cannot read
    reliably.

    Each row is read through :class:`~app.schemas.users.UserRead`, which names the columns
    it returns: the ``password_hash`` the query loads has no field to land in, so it cannot
    reach the response by being added to the model here.

    At most ``_MAX_USER_ROWS`` (500) accounts are returned: plan 0.7.3 publishes the list as
    a flat array with no pagination, so the ceiling bounds a single read.
    """
    statement = select(User).order_by(User.created_at, User.id).limit(_MAX_USER_ROWS)
    rows = (await session.execute(statement)).scalars().all()
    return [UserRead.model_validate(row) for row in rows]


@router.post(
    "",
    response_model=UserResponse,
    status_code=status.HTTP_201_CREATED,
    responses={
        **_ADMIN_RESPONSES,
        409: {
            "model": ErrorEnvelope,
            "description": "An account with this email address already exists.",
        },
    },
    summary="Create a dashboard account",
)
async def create_user(payload: UserCreate, admin: AdminDep, session: SessionDep) -> UserResponse:
    """Create one local account from ``payload`` and return it under ``user``.

    The address arrives stripped and validated by
    :class:`~app.schemas.users.UserCreate`, is checked case-insensitively for uniqueness
    and is stored as the caller wrote it. The plaintext password goes to
    :func:`app.security.passwords.hash_password`, on a worker thread, and nowhere else, so
    the row holds the argon2id encoding and neither the message of a refusal nor a log line
    can carry it.

    The pre-check produces the ``409`` in the ordinary case; the unique index on
    ``users.email`` is the guarantee. Two concurrent creations of one address can both pass
    the pre-check, so the insert's ``IntegrityError`` is mapped to the same ``409`` rather
    than surfacing as a ``500``.
    """
    if await _email_in_use(session, payload.email):
        raise _conflict(_EMAIL_TAKEN)

    user = User(
        email=payload.email,
        role=payload.role,
        password_hash=await asyncio.to_thread(hash_password, payload.password),
        is_active=True,
    )
    session.add(user)
    try:
        await session.commit()
    except IntegrityError as error:
        # Rolled back before the refusal is raised: a session whose flush failed cannot run
        # another statement, and the request's teardown would otherwise be the first to deal
        # with a transaction left in that state.
        await session.rollback()
        if not _is_unique_violation(error):
            raise
        raise _conflict(_EMAIL_TAKEN) from error

    # ``created_at`` is the column's server default, so the row is re-read once to carry the
    # value the database gave it into the response instead of leaving the field unset.
    await session.refresh(user)
    return UserResponse(user=UserRead.model_validate(user))


@router.patch(
    "/{id}",
    response_model=UserResponse,
    responses={
        **_ADMIN_RESPONSES,
        404: {"model": ErrorEnvelope, "description": "No user has this id."},
        409: {
            "model": ErrorEnvelope,
            "description": "The change would leave no active admin account.",
        },
    },
    summary="Change an account's role, active flag or password",
)
async def update_user(
    id: int, payload: UserUpdate, admin: AdminDep, session: SessionDep
) -> UserResponse:
    """Apply the fields ``payload`` set to the account ``id`` and return it under ``user``.

    Only the fields the request actually sent are applied: ``model_dump(exclude_unset=True)``
    drops what the caller left out, and an explicit ``null`` is dropped with it, because
    none of the three columns is nullable and ``None`` is
    :class:`~app.schemas.users.UserUpdate`'s "leave this column alone" value. A caller who
    deactivates an account therefore cannot rewrite its role by accident, and a request
    that sets nothing updates nothing.

    Two refusals beyond the schema's own: ``404`` when no account has this id, and ``409``
    when the change would leave the fleet with no active administrator — the one guard this
    route adds to the request's fields. The count is a single query, and it runs only when
    the change actually takes this account's active-admin status away.

    A supplied password is hashed exactly as it is on creation — on a worker thread, so the
    event loop keeps serving while argon2 runs — and reaches nothing else.

    Setting a password or deactivating the account revokes every live credential it holds.
    Its unrevoked ``sessions`` rows are revoked in the same transaction as the change, so a
    refresh cookie captured beforehand cannot mint another access token for the rest of the
    refresh TTL (plan 0.7.2); after the commit, its outstanding single-use tickets are
    voided before its dashboard sockets are closed (plan 0.4.5, plan 0.3.2), the order
    logout uses so no ticket can open a socket after the close. When one request sets both
    a password and ``is_active: false`` that is a single revocation pass, and the close
    reason is ``"credentials changed"``. A role-only change and a reactivation revoke
    nothing: :func:`app.api.deps.get_current_user` reads the role on every request, and a
    reactivated account has no live session to end.
    """
    user = await session.get(User, id)
    if user is None:
        raise AppError(code=ErrorCode.not_found, message=_USER_NOT_FOUND, status_code=404)

    changes: dict[str, Any] = {
        field: value
        for field, value in payload.model_dump(exclude_unset=True).items()
        if value is not None
    }
    if not changes:
        # Nothing was set: the row is returned as it stands, with no UPDATE issued for a
        # request that asked for no change.
        return UserResponse(user=UserRead.model_validate(user))

    new_role: str = changes.get("role", user.role)
    new_active: bool = changes.get("is_active", user.is_active)
    is_active_admin = user.role == _ADMIN_ROLE and user.is_active
    # Short-circuited so the count runs only when the change actually takes this account's
    # active-admin status away: a password change or a rename is never blocked by it.
    if (
        is_active_admin
        and (new_role != _ADMIN_ROLE or not new_active)
        and await _other_active_admins(session, excluding_id=user.id) == 0
    ):
        raise _conflict(_LAST_ADMIN)

    if "role" in changes:
        user.role = new_role
    if "is_active" in changes:
        user.is_active = new_active
    if "password" in changes:
        user.password_hash = await asyncio.to_thread(hash_password, changes["password"])

    # A new password or deactivation invalidates everything the account could still present:
    # a stolen refresh cookie would otherwise keep minting access tokens for the rest of its
    # 7-day life, and a signed-in socket would outlive the deactivation (plan 0.7.2, 0.4.5).
    # The session rows are revoked in the change's own transaction, so the credential and
    # the revocation land together or not at all. A role change needs none of this —
    # ``get_current_user`` reads ``users.role`` per request (plan 0.3.2) — and neither does
    # a reactivation, which only ever restores access.
    revokes = "password" in changes or ("is_active" in changes and not new_active)
    if revokes:
        await session.execute(
            update(SessionRow)
            .where(SessionRow.user_id == user.id, SessionRow.revoked_at.is_(None))
            .values(revoked_at=datetime.now(UTC))
        )

    await session.commit()

    if revokes:
        # Tickets first, sockets second: a ticket presented between a socket close and a
        # ticket revocation could open a socket nothing afterwards closes.
        await tickets.revoke_for_user(user.id)
        # The module-level hop through ``realtime`` rather than a bound import of its
        # ``hub`` is deliberate: ``realtime.reset_hub`` rebinds that name, and a bound
        # import would leave this route closing sockets on a hub the process no longer
        # publishes to.
        reason = _CREDENTIALS_CHANGED if "password" in changes else _ACCOUNT_DEACTIVATED
        await realtime.hub.close_user(user.id, reason=reason)

    await session.refresh(user)
    return UserResponse(user=UserRead.model_validate(user))
