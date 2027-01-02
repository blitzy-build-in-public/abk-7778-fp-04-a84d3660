"""The user account contract and the single declaration of the dashboard role.

These models are the whole body surface of the admin-only user administration
endpoints of plan 0.7.3: ``POST /users`` takes :class:`UserCreate`,
``PATCH /users/{id}`` takes :class:`UserUpdate`, ``GET /users`` answers with a
list of :class:`UserRead`, and the two mutations answer with
:class:`UserResponse`, whose ``user`` field is the :class:`UserRead` of the
affected account — the ``{user}`` shape plan 0.7.3 publishes and the dashboard
client reads. Nothing here reaches a store or a repository layer, so routers,
services and the seed CLI can import this module without closing an import
cycle.

The dashboard role vocabulary (:data:`ROLES`) and its hierarchy (:data:`ROLE_RANK`,
:func:`role_satisfies`) are declared here once, for the API, security and service layers
alike, because this module sits below all of them and imports only
:mod:`app.schemas.common`: the route dependency, the ticket mint, the terminal gate and
the stream topic fan-out all rank a role through this one declaration instead of keeping
tables of their own that could drift apart.

The plaintext ``password`` exists only on the two inbound models. The handler
hands it to ``app.security.passwords.hash_password`` and keeps only the argon2id
encoding in the ``users`` row; the response model declares no field that could
carry a hash or any other credential, so a hash cannot reach a client by being
added to a row and read back through :class:`UserRead` (plan 0.4.7).

``email`` is validated with the same reserved-domain waiver ``app.settings`` applies
to ``FLEETVIEW_BOOTSTRAP_ADMIN_EMAIL``: the seed CLI writes that settings-validated
address (``admin@fleetview.local`` in the local stack) into ``users.email``, and the
account endpoints have to echo the stored row back. Both apply the one definition in
:mod:`app.schemas.common`, so the two cannot drift apart. The address is kept
verbatim, so the row the seed created round-trips through the API unchanged.
"""

from __future__ import annotations

from typing import Annotated, Final, Literal

from pydantic import AfterValidator, BaseModel, ConfigDict, Field

from app.schemas.common import UtcDatetime, validate_email_address

__all__ = [
    "ROLES",
    "ROLE_RANK",
    "EmailAddress",
    "Role",
    "UserCreate",
    "UserRead",
    "UserResponse",
    "UserUpdate",
    "role_satisfies",
]

# The account email type: a validated address that keeps the value it was given (stripped,
# never case-normalised), so :class:`UserRead` echoes a stored ``users.email`` byte-for-
# byte. ``app.schemas.auth`` imports this name for ``MeResponse`` alongside ``Role``.
# Validation is :func:`app.schemas.common.validate_email_address`, the one definition of
# the reserved-domain waiver ``app.settings`` applies to FLEETVIEW_BOOTSTRAP_ADMIN_EMAIL,
# imported from ``common`` because schemas sit below ``app.settings`` in the import graph
# and may not import it.
EmailAddress = Annotated[str, AfterValidator(validate_email_address)]

# The single declaration of the dashboard role vocabulary for the API and
# security layers. `app/schemas/auth.py` imports this name for `MeResponse`,
# `app/api/deps.py` builds `require_role(...)` from it, and `app/security/jwt.py`
# derives its `ROLES` membership set from `ROLES` below rather than restating
# the three values, so login, `/auth/me`, token verification and every route
# guard speak the same vocabulary and a fourth role or a renamed one reaches all
# of them from this line.
#
# `app/db/models.py`'s `Role` (a `StrEnum` in the persistence layer, which sits
# below the schemas and cannot import this module) mirrors the same three values
# and must be changed together with this one: a role added or renamed here alone
# is a stored column the API refuses, and one changed there alone is an API
# value the database cannot hold. `tests/unit/test_role_vocabulary.py` pins the
# two in agreement so either drift fails the test run.
Role = Literal["admin", "operator", "viewer"]

# Iterable form for validators and the seed CLI, which have to walk the
# vocabulary rather than name its members. Annotating it as `tuple[Role, ...]`
# makes removing a member from `Role` fail mypy on this assignment instead of
# leaving a stale entry behind.
ROLES: tuple[Role, ...] = ("admin", "operator", "viewer")

# The dashboard role hierarchy (plan 0.7.2) as ranks, lowest privilege first:
# `admin` > `operator` > `viewer`. This is the one declaration of the ladder the
# whole control plane ranks a role against — the route dependency in
# `app/api/deps.py`, the ticket mint in `app/security/tickets.py`, the terminal
# gate in `app/services/actions.py` and the stream topic fan-out in
# `app/services/realtime.py` all call `role_satisfies` below rather than keeping a
# table of their own — so a new role or a rename reaches every gate from this
# line instead of several maps that could drift apart and disagree about who may
# see or do what.
#
# A role outside this map satisfies nothing and a requirement outside it admits
# nobody, which is what keeps a typo on either side of a comparison — a route's
# `require_role` literal, a token's role claim, a subscriber's role — a refusal
# rather than a `KeyError` or, worse, a match.
ROLE_RANK: Final[dict[str, int]] = {"viewer": 0, "operator": 1, "admin": 2}


def role_satisfies(granted: str, required: str) -> bool:
    """Return ``True`` when ``granted`` reaches ``required`` in the role hierarchy.

    ``admin`` satisfies every role, ``operator`` satisfies ``operator`` and ``viewer``,
    and ``viewer`` satisfies only itself (plan 0.7.2). Both arguments are plain strings,
    because the granted role is read from ``users.role`` and the requirement comes from a
    route's literal: an unknown value on either side is a refusal rather than a
    :class:`KeyError` in a request path.
    """
    granted_rank = ROLE_RANK.get(granted)
    required_rank = ROLE_RANK.get(required)
    if granted_rank is None or required_rank is None:
        return False
    return granted_rank >= required_rank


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

    email: EmailAddress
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
    email: EmailAddress
    role: Role
    is_active: bool
    created_at: UtcDatetime
    last_login_at: UtcDatetime | None = None


class UserResponse(BaseModel):
    """Response of ``POST /users`` and ``PATCH /users/{id}``: the account under ``user``.

    Plan 0.7.3 publishes both mutations as ``{user}`` — the wrapper its other
    single-object responses use — and the dashboard client reads ``body.user``, so
    the affected account is nested under that key instead of returned flat. The
    wrapper adds no field: ``user`` is the same :class:`UserRead` ``GET /users``
    lists, so a hash still has no path into a response.
    """

    model_config = ConfigDict(extra="forbid")

    user: UserRead
