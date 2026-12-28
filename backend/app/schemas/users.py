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

``email`` is validated with the same reserved-domain waiver ``app.settings`` applies
to ``FLEETVIEW_BOOTSTRAP_ADMIN_EMAIL``: the seed CLI writes that settings-validated
address (``admin@fleetview.local`` in the local stack) into ``users.email``, and the
account endpoints have to echo the stored row back. The address is kept verbatim, so
the row the seed created round-trips through the API unchanged.
"""

from __future__ import annotations

from typing import Annotated, Literal

from email_validator import EmailNotValidError, validate_email
from pydantic import AfterValidator, BaseModel, ConfigDict, Field

from app.schemas.common import UtcDatetime

__all__ = ["ROLES", "EmailAddress", "Role", "UserCreate", "UserRead", "UserUpdate"]

# ``email-validator`` refuses addresses on the names a self-hosted control plane uses
# (``.local``, ``.test``, ``.arpa``) and dotless hosts such as ``localhost``,
# because nothing on the public internet can be delivered to them. ``app.settings``
# waives exactly that rule for ``FLEETVIEW_BOOTSTRAP_ADMIN_EMAIL`` — the local stack
# bootstraps the administrator as ``admin@fleetview.local`` — and the seed CLI stores
# that address in ``users.email``, so :class:`UserCreate` and :class:`UserRead` must
# accept it or the row the seed created cannot be read back through the API. Schemas
# sit below ``app.settings`` in the import graph and may not import it, so the rule is
# restated here; the two fragments are ``email-validator`` 2.4.0's own wording, which
# means a future pin that rewords them fails loudly rather than silently accepting an
# address.
_WAIVABLE_DOMAIN_ERRORS = ("special-use or reserved name", "should have a period")
_PROBE_DOMAIN_LABEL = "fleetview-probe"


def _validate_email_address(value: str) -> str:
    """Validate an address, waiving only the reserved-domain rule ``app.settings`` waives."""
    # Surrounding whitespace is trimmed before validation, as pydantic's own ``EmailStr``
    # accepts ``' admin@example.com'``; the trimmed value is what the model keeps.
    stripped = value.strip()
    try:
        # check_deliverability=False keeps validation offline: validating a request body
        # or serialising a row may never block on a DNS timeout.
        validate_email(stripped, check_deliverability=False)
    except EmailNotValidError as error:
        message = str(error)
        if not any(fragment in message for fragment in _WAIVABLE_DOMAIN_ERRORS):
            raise ValueError(f"not a valid email address: {message}") from error
    else:
        return stripped

    local_part, at_sign, domain = stripped.rpartition("@")
    if not at_sign:
        raise ValueError("not a valid email address")
    try:
        validate_email(f"{local_part}@{domain}.{_PROBE_DOMAIN_LABEL}", check_deliverability=False)
    except EmailNotValidError as error:
        raise ValueError(f"not a valid email address: {error}") from error
    return stripped


# The account email type: a validated address that keeps the value it was given (stripped,
# never case-normalised), so :class:`UserRead` echoes a stored ``users.email`` byte-for-
# byte. ``app.schemas.auth`` imports this name for ``MeResponse`` alongside ``Role``.
EmailAddress = Annotated[str, AfterValidator(_validate_email_address)]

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
