"""The host-action audit trail: ``GET /api/v1/host-actions``.

``app.main`` mounts this router under ``/api/v1`` and the router carries no prefix of its
own, so the single route below answers the endpoint plan 0.7.3 publishes for the audit
trail: the ``host_actions`` rows, newest first, readable by an administrator only.
``app.services.audit`` is the one writer of those rows and the one reader behind this
endpoint, so the handler parses the caller's filters, refuses an impossible window and
returns what the service answered. No SQL, no ORM model and no ``session.commit`` appears
in this file, and the role gate is the dependency ``app.api.deps`` supplies rather than a
check inside the handler (plan 0.14.1).

A plain list, not a page envelope
---------------------------------
The response body is the plain JSON list of ``HostActionRead`` rows plan 0.7.3 publishes
for this route (``[{action_row}]``): there is no ``items``/``next_cursor`` wrapper and
neither a ``cursor`` nor a ``limit`` query parameter. That is the contract, not an
omission: ``app.schemas.audit`` declares no pagination wrapper for this read and the
dashboard's ``useAudit`` consumes ``HostAction[]``, so a wrapper would break the client the
plan ships with. ``app.services.audit.list_actions`` answers ``(items, next_cursor)``; the
handler returns the items and drops the cursor, and the service's own default page bound
(200 rows) applies. That bound is a refusal, not a clamp: ``app.services.audit`` refuses a
page size outside 1-500 with ``validation_error``, the rule ``GET /api/v1/logs`` applies at
its declared ``limit`` query parameter, and ``GET /api/v1/deployments`` answers its own read
the same way. Because the API publishes neither a cursor nor a limit for this route, the
handler declares neither parameter rather than accepting one and ignoring it.

Filter inputs
-------------
The five filters plan 0.7.3 publishes are the whole contract: ``host_id``, ``user_id``,
``action``, ``from`` and ``to``. Each is optional and they combine; ``host_id``,
``user_id`` and ``action`` are exact matches against their columns, so an unknown host id
or verb answers ``200`` with an empty list rather than a refusal — "nothing matching the
filters happened" is a valid audit answer. A blank or whitespace-only value is read as an
absent filter for all five, the convention ``app.api.routes_services`` sets, because
``?host_id=`` is what a form or an HTTP client emits for a field left unset.

``user_id`` is declared as text in the query parameters and parsed here, not typed as an
integer. With ``int | None`` a blank value — the same field a form sends unset — would be
refused while its four siblings are read as absent, so the filter keeps the
blank-as-absent rule; anything that is not a decimal integer is ``422 validation_error``
naming the parameter, and so is a decimal integer too wide for the ``BIGINT`` column of
``host_actions.user_id`` — the driver refuses to bind such a parameter, which would answer
a ``500`` for a caller's typo, and no integer outside that range can name a user either
way. Neither refusal is a ``500`` from a comparison that reached PostgreSQL and neither
repeats the rejected text.

A window bound is a timestamp: a trailing ``Z`` or a numeric offset is honoured and a
naive value is read as UTC rather than as the server's local
time, the rule ``app.influx.queries.parse_window`` applies to the same two parameter
names. ``from`` additionally accepts the plan's relative look-backs (``-30m``, ``-1h``,
``-24h``, ``-7d``) because "what happened in the last hour" is the question an audit trail
is read to answer; that grammar, its units and its 730-day ceiling are
``app.influx.queries.parse_window``'s, and the router resolves the form through that
function rather than restating it. ``to`` is an instant only, as it is there: a relative
end would anchor the window at neither end an operator could predict. Neither bound
supplied leaves that end open — this route applies no default window width, so an
unfiltered read is the whole retained trail. A value that is neither an instant nor a
look-back is ``422 invalid_range`` naming the parameter, and a window that ends before it
starts is refused the same way before the service is called — ``app.services.audit.
list_actions`` states that the router rejects an inverted window with ``invalid_range``
before it gets there. A window whose ends are equal is not inverted: the half-open
``[from, to)`` interval simply matches nothing.

Errors
------
Every failure is an :class:`app.schemas.common.AppError` and none is a
:class:`fastapi.HTTPException`: ``unauthorized`` at ``401`` from
:func:`app.api.deps.get_current_user`, ``forbidden`` at ``403`` from
:func:`app.api.deps.require_role`, ``validation_error`` at ``422`` for a ``user_id`` that
is not an integer or does not fit the column's ``BIGINT`` range, and ``invalid_range`` at
``422`` for an unparseable or inverted window.
No handler inspects a role and no refusal repeats a rejected filter value, an identifier
or a request payload (plan 0.4.3, 0.14.1). No rate limit applies: plan 0.7.3 publishes
none for this read.

No user rules govern this file (plan 0.12 records that none were provided).
"""

from __future__ import annotations

import re
from datetime import UTC, datetime
from typing import Annotated, Final

from fastapi import APIRouter, Query

from app.api.deps import AdminDep, SessionDep
from app.influx.queries import parse_window
from app.schemas.audit import HostActionRead
from app.schemas.common import AppError, ErrorCode, ErrorEnvelope
from app.services import audit

__all__ = ["router"]

router = APIRouter(tags=["audit"])

# Rule statements. None of them interpolates a caller's value: a rejected filter is request
# text, and the API never echoes one (plan 0.14.1).
_RANGE_RULE: Final[str] = "the requested window ends before it starts"
_USER_ID_RULE: Final[str] = "the user_id parameter is not an integer"
_USER_ID_RANGE_RULE: Final[str] = "the user_id parameter is outside the range of a user id"

# The spelling a ``user_id`` filter accepts: an optional sign and ASCII digits. ``int()``
# alone would also take ``7.0`` or ``1_0``, and the filter is an identifier rather than a
# Python numeric literal.
_USER_ID_PATTERN: Final[re.Pattern[str]] = re.compile(r"[+-]?[0-9]+")

# The bounds of the signed 64-bit integer ``host_actions.user_id`` is declared as. A
# syntactically valid decimal integer outside them cannot be bound to the column's type —
# the driver refuses the parameter and the request would answer ``500 internal_error`` for a
# caller's typo, which is a client mistake, not an invariant failure — and it can name no
# user row, because ``users.id`` is the same ``BIGINT`` type.
_USER_ID_MIN: Final[int] = -(2**63)
_USER_ID_MAX: Final[int] = 2**63 - 1


def _filter_value(raw: str | None) -> str | None:
    """Return ``raw`` as a filter value, or ``None`` when the parameter carries nothing.

    An empty or whitespace-only value is read as an absent filter rather than as a value to
    match: ``?host_id=`` is what an HTML form and several HTTP clients emit for a field left
    unset, and answering it with an empty trail would tell an administrator that nothing was
    ever audited when the query simply named nothing.
    """
    if raw is None:
        return None
    value = raw.strip()
    return value or None


def _parsed_user_id(raw: str | None) -> int | None:
    """Return the ``user_id`` filter as an integer, or ``None`` when the filter is absent.

    The query parameter is declared as text so a blank value is read as absent like the
    route's other four filters: a typed ``int`` parameter would have FastAPI refuse
    ``?user_id=`` while ``?host_id=`` was treated as unset. Anything that is not a decimal
    integer, and any decimal integer outside the signed 64-bit range of the ``BIGINT``
    column the filter is compared against, is ``422 validation_error`` naming the parameter
    — so neither reaches the comparison in PostgreSQL, where the driver would refuse to
    bind the out-of-range value and the request would answer ``500`` — and the rejected
    text is not echoed.
    """
    value = _filter_value(raw)
    if value is None:
        return None
    if _USER_ID_PATTERN.fullmatch(value) is None:
        raise AppError(
            code=ErrorCode.validation_error,
            message=_USER_ID_RULE,
            status_code=422,
            details={"parameter": "user_id"},
        )
    parsed = int(value)
    if not _USER_ID_MIN <= parsed <= _USER_ID_MAX:
        raise AppError(
            code=ErrorCode.validation_error,
            message=_USER_ID_RANGE_RULE,
            status_code=422,
            details={"parameter": "user_id"},
        )
    return parsed


def _parse_moment(raw: str | None, parameter: str) -> datetime | None:
    """Parse one ``from``/``to`` filter as an aware UTC instant, or ``None`` when absent.

    The accepted spelling is the ISO-8601 one the API itself emits: a trailing ``Z`` or a
    numeric offset is honoured and a naive value is read as UTC rather than as the server's
    local time, the rule :func:`app.influx.queries.parse_window` applies to the same two
    parameter names. A blank value is read as an absent bound. Anything else is
    ``invalid_range`` at ``422`` naming the parameter; the rejected text is never echoed,
    because it is attacker-supplied and its only other destination would be a log line.
    """
    text = _filter_value(raw)
    if text is None:
        return None
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError as error:
        raise AppError(
            code=ErrorCode.invalid_range,
            message=f"the {parameter} parameter is not an ISO-8601 timestamp",
            status_code=422,
            details={"parameter": parameter},
        ) from error
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _parse_lower_bound(raw: str | None) -> datetime | None:
    """Parse the ``from`` filter: an ISO-8601 instant or one of the plan's relative forms.

    "What happened in the last hour" is the question an audit trail is read to answer, so
    ``from`` takes the relative look-backs the rest of the API takes (``-30m``, ``-1h``,
    ``-24h``, ``-7d``) as well as an instant. :func:`app.influx.queries.parse_window` owns
    that vocabulary — its grammar, its unit table and its 730-day ceiling — for every other
    ``from`` parameter, so a look-back is resolved through that function instead of a second
    copy of the table here, and the two cannot drift apart.

    The ISO attempt runs first so that an instant keeps its own reading, and a value that is
    neither an instant nor a look-back is refused with the ``invalid_range`` the ISO attempt
    raised — or, when the look-back itself is out of range, with ``parse_window``'s refusal,
    which names the ceiling. A blank value is an absent bound, leaving that end of the window
    open; this route applies no default window width, unlike the chart reads.
    """
    text = _filter_value(raw)
    if text is None:
        return None
    try:
        return _parse_moment(text, "from")
    except AppError:
        # ``parse_window`` resolves the look-back against its reference instant and also
        # owns the ceiling; the pair it answers is not this route's window, which leaves the
        # end the caller did not name open, so only its start is taken.
        reference = datetime.now(UTC)
        start, _stop = parse_window(text, reference.isoformat(), now=reference)
        return start


@router.get(
    "/host-actions",
    response_model=list[HostActionRead],
    summary="List the host-action audit trail",
    responses={
        401: {"model": ErrorEnvelope, "description": "No valid access token was presented."},
        403: {"model": ErrorEnvelope, "description": "The caller's role does not include admin."},
        422: {
            "model": ErrorEnvelope,
            "description": (
                "A filter failed validation: `user_id` is not an integer or does not fit the "
                "range of a user id, `from` is neither an ISO-8601 timestamp nor a relative "
                "look-back such as `-1h`, `to` is not an ISO-8601 timestamp, or the window "
                "ends before it starts."
            ),
        },
    },
)
async def list_host_actions(
    session: SessionDep,
    _admin: AdminDep,
    host_id: Annotated[
        str | None,
        Query(description="Restrict the trail to one host (a host ULID)."),
    ] = None,
    user_id: Annotated[
        str | None,
        Query(description="Restrict the trail to one acting user, as an integer user id."),
    ] = None,
    action: Annotated[
        str | None,
        Query(description="Restrict the trail to one verb, such as container.restart."),
    ] = None,
    from_: Annotated[
        str | None,
        Query(
            alias="from",
            description=(
                "Oldest start of the window, as an ISO-8601 timestamp or a relative look-back "
                "such as -1h or -24h."
            ),
        ),
    ] = None,
    to: Annotated[
        str | None,
        Query(description="Newest start of the window, as an ISO-8601 timestamp."),
    ] = None,
) -> list[HostActionRead]:
    """Return the host-action audit trail newest first, filtered by the five published filters.

    The page itself is ``app.services.audit.list_actions``: the order
    (``started_at DESC, id DESC``), the joins for ``host_name`` and ``user_email``, the
    half-open ``[from, to)`` window on ``started_at`` and the default row bound are that
    function's, and this handler returns its items without the cursor because the contract
    here is a plain list with no paging parameter. The handler passes no ``limit`` — the
    route publishes none — so the service's 200-row default applies, and the service refuses
    a page size outside its 1-500 bound rather than silently resizing it. A blank filter
    value is read as absent, ``user_id`` as an integer that fits the ``BIGINT`` column it
    filters, ``from`` as an ISO-8601 instant or a relative look-back such as ``-1h``, ``to``
    as an ISO-8601 instant, and a window that ends before it starts is refused ``422``
    before the service is asked. An unknown host id, user id or verb answers ``200`` with
    an empty list — nothing matching the filters is a valid answer, and ``action`` is not
    held to a vocabulary here because the service compares the column as it was given it.
    """
    lower = _parse_lower_bound(from_)
    upper = _parse_moment(to, "to")
    if lower is not None and upper is not None and lower > upper:
        # The refusal ``app.services.audit.list_actions`` expects the router to make before
        # it is called, in the wording every window refusal uses.
        raise AppError(
            code=ErrorCode.invalid_range,
            message=_RANGE_RULE,
            status_code=422,
        )
    items, _next_cursor = await audit.list_actions(
        session,
        host_id=_filter_value(host_id),
        user_id=_parsed_user_id(user_id),
        action=_filter_value(action),
        start=lower,
        stop=upper,
    )
    return items
