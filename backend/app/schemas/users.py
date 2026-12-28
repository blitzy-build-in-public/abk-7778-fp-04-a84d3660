"""The user account contract and the single declaration of the dashboard role.

These models are the whole body surface of the admin-only user administration
endpoints of plan 0.7.3: ``POST /users`` takes :class:`UserCreate`,
``PATCH /users/{id}`` takes :class:`UserUpdate`, and ``GET /users``,
``POST /users`` and ``PATCH /users/{id}`` answer with :class:`UserRead`. Nothing
here reaches a store or a repository layer, so routers, services and the seed
CLI can import this module without closing an import cycle.

The plaintext ``password`` exists only on the two inbound models. The handler
hands it to ``app.security.passwords.hash_password`` and keeps only the argon2id
encoding in the ``users`` row; the response model declares no field that could
carry a hash or any other credential, so a hash cannot reach a client by being
added to a row and read back through :class:`UserRead` (plan 0.4.7).
"""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict, EmailStr, Field

from app.schemas.common import UtcDatetime

__all__ = ["ROLES", "Role", "UserCreate", "UserRead", "UserUpdate"]

# The one declaration of the dashboard role vocabulary. `app/schemas/auth.py`
# imports this name for `MeResponse`, and `app/api/deps.py` builds
# `require_role(...)` from it, so login, `/auth/me` and every route guard speak
# the same type: a fourth role, or a renamed one, fails the build instead of
# drifting between three separate literals. It is the only cross-module import
# direction allowed inside `app.schemas`.
Role = Literal["admin", "operator", "viewer"]

# Iterable form for validators and the seed CLI, which have to walk the
# vocabulary rather than name its members. Annotating it as `tuple[Role, ...]`
# makes removing a member from `Role` fail mypy on this assignment instead of
# leaving a stale entry behind.
ROLES: tuple[Role, ...] = ("admin", "operator", "viewer")


class UserCreate(BaseModel):
    """Body of ``POST /users``: an admin creates one local account.

    ``password`` is the plaintext a human typed. It is passed to
    ``app.security.passwords.hash_password`` and never echoed back: it is
    excluded from the model's repr, so a body formatted into a log line or a
    traceback does not print it at all, and no response model has a field that
    could return it. The 12-character floor is the bootstrap rule of plan 0.4.7
    applied to every created account, and the 256-character ceiling bounds the
    argon2id work one request may ask for.
    """

    model_config = ConfigDict(extra="forbid")

    email: EmailStr
    role: Role
    # repr=False keeps the plaintext out of logs and tracebacks; it changes
    # neither validation nor serialisation, and `exclude_unset` dumps still see
    # the field the caller sent.
    password: str = Field(min_length=12, max_length=256, repr=False)


class UserUpdate(BaseModel):
    """Body of ``PATCH /users/{id}``: a partial update of one existing account.

    Every field is optional and ``None`` is the "leave this column alone" value,
    so the handler passes only the fields the request actually set
    (``model_dump(exclude_unset=True)``): a caller who deactivates an account
    must not thereby rewrite its role. None of the three columns behind these
    fields is nullable, so there is no value a caller could send that would
    legitimately have to be cleared.
    """

    model_config = ConfigDict(extra="forbid")

    role: Role | None = None
    is_active: bool | None = None
    # Same 12..256 bound and repr exclusion as `UserCreate.password`: the same
    # plaintext is hashed by the same function and returned just as little.
    password: str | None = Field(default=None, min_length=12, max_length=256, repr=False)


class UserRead(BaseModel):
    """A dashboard user as the user administration endpoints return it.

    ``from_attributes=True`` lets ``UserRead.model_validate(user_row)`` read a
    SQLAlchemy ``users`` row directly, which is what the routers do (plan
    0.7.2 columns, plan 0.7.3 responses). The row carries a hash column the
    model deliberately does not declare: pydantic reads the attributes it names
    and ignores the rest, so the hash on the row has no path into a response and
    no handler has to remember to strip it.

    ``last_login_at`` is ``None`` until the account's first successful login;
    ``created_at`` is always present.
    """

    model_config = ConfigDict(extra="forbid", from_attributes=True)

    id: int
    email: EmailStr
    role: Role
    is_active: bool
    created_at: UtcDatetime
    last_login_at: UtcDatetime | None = None
