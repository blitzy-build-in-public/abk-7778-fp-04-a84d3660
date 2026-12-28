"""Single-use tickets for the dashboard WebSocket sockets.

A browser cannot set request headers on a WebSocket handshake, so the dashboard
sockets do not carry the access JWT. They carry a ticket instead: an ordinary
authenticated HTTP call mints one through ``POST /api/v1/stream/tickets``, or
receives one from terminal session creation, and the socket presents it as the
``ticket`` query parameter. A ticket lives 60 seconds, is bound to the user and
to the resource it was minted for, and is consumed as the socket connects
(plan 0.4.5). A missing, spent or expired ticket is refused with close code
``4401``; a ticket minted for another user, another resource or another parameter
set is refused with ``4403`` (plan 0.4.5, 0.7.3).

The store is memory-only by design. The control plane is a single uvicorn process
that owns every stateful piece of it, the agent channel registry and the realtime
hub included, and horizontal scale-out is out of scope (plan 0.9.2). A
process-local table is therefore all the shared state a ticket needs, and a
Redis or database backend would put an availability dependency on the cheapest
step of every socket handshake. Making this a shared store starts with making the
socket hub and the agent registry shared.

A ticket value is a bearer credential for the whole of its 60-second life: it is
never logged, never echoed in an error message and never serialised.
:class:`Ticket` exists for server-side routing, and the value leaves the process
once, in the response to the call that minted it.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import secrets
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum

from app.schemas.common import AppError, ErrorCode

__all__ = [
    "MAX_TICKETS",
    "RESOURCE_REQUIRED_ROLE",
    "TICKET_TTL",
    "Ticket",
    "TicketResource",
    "TicketStore",
    "params_digest",
    "reset_tickets",
    "tickets",
]

# One ticket lives 60 seconds from minting and is single use (plan 0.4.5). The
# window is long enough for a browser to open its socket after the HTTP call that
# minted the ticket, and short enough that a value captured from a proxy access
# log is already dead.
TICKET_TTL = timedelta(seconds=60)

# The memory bound of the ticket table. A ticket is a few hundred bytes, so a
# full table stays far under a megabyte: the process's ticket state is bounded
# by this number, not by how many sockets are opened against it (plan 0.4.5).
MAX_TICKETS = 10_000

# Close codes carried on AppError.status_code. A browser socket cannot receive an
# HTTP error status after the handshake, so the routers translate these onto the
# WebSocket close frame (plan 0.4.5, 0.7.3); they never leave as an HTTP 4xx body.
_UNAUTHORIZED_CLOSE_CODE = 4401
_FORBIDDEN_CLOSE_CODE = 4403

_UNAUTHORIZED_MESSAGE = "invalid or expired ticket"
_FORBIDDEN_MESSAGE = "ticket not valid for this resource"


def _utcnow() -> datetime:
    """Return the current time as a timezone-aware UTC datetime."""
    return datetime.now(UTC)


def _unauthorized() -> AppError:
    """Return the failure for a ticket that is absent, spent or expired."""
    return AppError(
        code=ErrorCode.unauthorized,
        message=_UNAUTHORIZED_MESSAGE,
        status_code=_UNAUTHORIZED_CLOSE_CODE,
    )


def _forbidden() -> AppError:
    """Return the failure for a ticket minted for other credentials."""
    return AppError(
        code=ErrorCode.forbidden,
        message=_FORBIDDEN_MESSAGE,
        status_code=_FORBIDDEN_CLOSE_CODE,
    )


class TicketResource(StrEnum):
    """The browser socket surfaces a ticket can be minted for (plan 0.7.3).

    The member spelling is the wire spelling: ``POST /api/v1/stream/tickets``
    accepts exactly these three values and stores the one it was given, so a
    ticket minted for one socket cannot open another.
    """

    stream = "stream"
    logs = "logs"
    containers = "containers"


# The minimum role of the surface each ticket is for (plan 0.7.3): viewer+ for
# the dashboard stream, operator+ for log tails and container logs. The mint
# enforces this map itself, so a ticket can never be used to reach a surface the
# caller could not open directly, whichever route minted it.
RESOURCE_REQUIRED_ROLE: dict[TicketResource, str] = {
    TicketResource.stream: "viewer",
    TicketResource.logs: "operator",
    TicketResource.containers: "operator",
}

# The dashboard role hierarchy, admin > operator > viewer (plan 0.7.2). A role
# reaches the mint as the access token's claim string (``app.security.jwt.ROLES``
# holds the same spellings as ``app.schemas.users.Role``), so the check ranks the
# string rather than a type: "operator+" means operator or admin, "viewer+" any
# of the three, and a claim outside this map is refused like one below the
# requirement.
_ROLE_RANK: dict[str, int] = {"viewer": 1, "operator": 2, "admin": 3}

# Minting happens inside an authenticated HTTP call, so a role refusal is an HTTP
# 403; the 4403 close code above belongs to the socket handshake that consumes a
# ticket.
_ROLE_FORBIDDEN_STATUS_CODE = 403


def _require_role(resource: TicketResource, role: str) -> None:
    """Raise ``forbidden`` unless ``role`` may open the surface ``resource`` names.

    ``role`` is the access-token role claim. The refusal names the surface and
    the role it requires and carries no ticket value and no parameter, so the
    message is safe to return to the caller and to log (plan 0.7.3).
    """
    required = RESOURCE_REQUIRED_ROLE[resource]
    rank = _ROLE_RANK.get(role)
    if rank is None or rank < _ROLE_RANK[required]:
        raise AppError(
            code=ErrorCode.forbidden,
            message=f"minting a ticket for {resource.value} requires the {required} role",
            status_code=_ROLE_FORBIDDEN_STATUS_CODE,
        )


@dataclass(frozen=True, slots=True)
class Ticket:
    """One minted ticket, as the consuming route sees it.

    Instances are handles for server-side routing and are never serialised: the
    route that mints a ticket returns ``value`` and ``expires_at`` to its caller
    and the value goes nowhere else, because it is a bearer credential for its
    lifetime and no log line or error message may carry it.

    ``params_digest`` is the :func:`params_digest` of the parameters the ticket
    is bound to; ``session_id`` is set only on terminal tickets, whose router
    compares it against the session id in the socket path; ``expires_at`` is
    timezone-aware UTC.
    """

    value: str
    user_id: int
    resource: TicketResource
    params_digest: str
    expires_at: datetime
    session_id: str | None = None


def params_digest(params: Mapping[str, str] | None) -> str:
    """Return the hex SHA-256 digest of ``params`` in canonical key order.

    This is what stops a ticket minted for one log tail (``host_id`` with one
    ``source_id``, say) from opening a different one: the socket's own
    parameters are digested on consume and compared against the digest stored
    with the ticket. The parameters themselves are never retained, because the
    store has no use for them and a digest cannot be mistaken for a credential
    when the table is dumped.

    The canonical form is a JSON array of sorted ``[key, value]`` pairs with no
    whitespace (``[["host_id","h1"],["source_id","s1"]]``), and no parameters
    encode as ``[]``, so ``None`` and an empty mapping digest the same input and
    a ticket bound to no parameters has one representation. JSON escapes the
    quotes, backslashes and separators inside a key or a value, so two distinct
    parameter sets can never encode to the same text: joining the pairs
    unescaped as ``key=value&key=value`` was not injective, since
    ``{"a": "b&c=d"}`` and ``{"a": "b", "c": "d"}`` both joined to
    ``a=b&c=d`` and digested alike.

    The ordering must stay sorted: the same parameters supplied in a different
    insertion order have to produce the same digest. Mapping keys are unique, so
    sorting the items orders them by key.
    """
    canonical = json.dumps(sorted(params.items()), separators=(",", ":")) if params else "[]"
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class TicketStore:
    """The process-local table of live tickets, guarded by one lock.

    Every request-path method that mutates the table is ``async`` and holds the
    lock, because the scheduler's purge tick and a burst of socket handshakes
    share one event loop and the dict must not be mutated while another
    coroutine iterates it; :meth:`reset` is the synchronous, test-only
    exception. Each critical section is a dictionary operation: the lock is
    never held across I/O, so it orders operations without adding latency.

    ``clock`` is injected so expiry is testable without sleeping, and
    ``max_tickets`` bounds the table. Every timestamp the store produces is
    timezone-aware UTC.
    """

    def __init__(
        self,
        *,
        clock: Callable[[], datetime] = _utcnow,
        max_tickets: int = MAX_TICKETS,
    ) -> None:
        if max_tickets < 1:
            raise ValueError("max_tickets must be at least 1")
        self._tickets: dict[str, Ticket] = {}
        self._lock = asyncio.Lock()
        self._clock = clock
        self._max_tickets = max_tickets

    async def mint(
        self,
        user_id: int,
        resource: TicketResource,
        *,
        role: str,
        params: Mapping[str, str] | None = None,
        session_id: str | None = None,
        ttl: timedelta = TICKET_TTL,
        now: datetime | None = None,
    ) -> Ticket:
        """Mint a single-use ticket for ``user_id`` and ``resource``.

        ``role`` is the caller's access-token role claim, and the mint itself
        enforces the surface's minimum role (plan 0.7.3, see
        :data:`RESOURCE_REQUIRED_ROLE`) before the table is touched: a ``viewer``
        cannot mint for ``logs`` or ``containers`` whatever the calling route
        checked, and a role outside the vocabulary is refused the same way with
        :class:`AppError` carrying code ``forbidden`` and HTTP status ``403``.

        ``params`` are the values the socket must present to consume the ticket
        (``host_id`` and ``source_id`` for a log tail, ``host_id`` and
        ``container_id`` for a container log stream) and are stored only as a
        digest. ``session_id`` binds a terminal ticket to the session its socket
        path names. ``ttl`` and ``now`` exist for tests and deterministic
        callers.

        The resource binding enforced on consume is the second half of the
        check: with the role gate here it keeps a ticket minted for one surface
        from opening another, so the two together cover every socket.
        """
        _require_role(resource, role)
        async with self._lock:
            moment = self._now(now)
            if len(self._tickets) >= self._max_tickets:
                # Dead tickets give up their space first: a full table must
                # evict what can no longer be used rather than refuse to mint a
                # ticket somebody is waiting to open a socket with.
                self._purge(moment)
            if len(self._tickets) >= self._max_tickets:
                self._evict_soonest_to_expire(len(self._tickets) - self._max_tickets + 1)
            value = secrets.token_urlsafe(32)
            # 256 bits of OS entropy will not collide in practice; the loop is
            # what guarantees that a collision could never overwrite a live
            # ticket already in the table.
            while value in self._tickets:
                value = secrets.token_urlsafe(32)
            ticket = Ticket(
                value=value,
                user_id=user_id,
                resource=resource,
                params_digest=params_digest(params),
                expires_at=moment + ttl,
                session_id=session_id,
            )
            self._tickets[value] = ticket
            return ticket

    async def consume(
        self,
        value: str,
        *,
        user_id: int,
        resource: TicketResource,
        params: Mapping[str, str] | None = None,
        now: datetime | None = None,
    ) -> Ticket:
        """Consume the ticket ``value`` for ``user_id`` and ``resource``.

        The entry leaves the table before any check runs, so an attempted use
        burns the ticket whether or not it matches: a ticket presented to the
        wrong socket cannot then be replayed against the right one, and a leaked
        URL is worth nothing after its first use. Absent, already used and
        expired tickets raise :class:`AppError` carrying close code ``4401``; a
        ticket minted for another user, another resource or another parameter
        set raises ``4403``. Neither message contains the value or the
        parameters.

        ``params=None`` skips the parameter comparison: the terminal socket has
        no query parameters to bind to, and its router compares
        ``ticket.session_id`` against the session id in the path instead.
        """
        moment = self._now(now)
        async with self._lock:
            ticket = self._tickets.pop(value, None)
        if ticket is None or ticket.expires_at <= moment:
            raise _unauthorized()
        if ticket.user_id != user_id or ticket.resource != resource:
            raise _forbidden()
        if params is not None and ticket.params_digest != params_digest(params):
            raise _forbidden()
        return ticket

    async def revoke_for_user(self, user_id: int) -> int:
        """Drop every outstanding ticket minted for ``user_id``.

        ``POST /api/v1/auth/logout`` calls this before the realtime hub closes
        that user's sockets (plan 0.4.5), so a ticket they already held cannot
        open a socket after they signed out. Returns the number removed.
        """
        async with self._lock:
            return self._revoke(lambda ticket: ticket.user_id == user_id)

    async def revoke_for_session(self, session_id: str) -> int:
        """Drop the tickets minted for one terminal session.

        Called when a session closes or expires, so the table does not keep a
        credential for a session that is gone. Returns the number removed.
        """
        async with self._lock:
            return self._revoke(lambda ticket: ticket.session_id == session_id)

    async def purge_expired(self, *, now: datetime | None = None) -> int:
        """Remove every ticket whose lifetime has ended; returns the count.

        ``app/workers/scheduler.py`` calls this on a periodic tick so tickets
        whose sockets were never opened do not hold the table until it fills. A
        second call against the same clock removes nothing.
        """
        async with self._lock:
            return self._purge(self._now(now))

    def reset(self) -> None:
        """Empty the table and install a fresh lock.

        For tests, which share the module-level :data:`tickets` singleton.
        Synchronous on purpose: call it from a fixture outside any request, never
        from inside one, because it takes no lock. The lock is replaced as well
        so a later event loop cannot inherit one bound to an earlier loop.
        """
        self._tickets.clear()
        self._lock = asyncio.Lock()

    def __len__(self) -> int:
        """Return the number of tickets held, expired ones included."""
        return len(self._tickets)

    def _now(self, moment: datetime | None) -> datetime:
        """Return ``moment`` or the clock reading, normalised to UTC.

        A naive datetime is rejected rather than read as local time, the rule
        ``app.schemas.common.UtcDatetime`` applies to every timestamp in the
        control plane (plan 0.7.2).
        """
        value = self._clock() if moment is None else moment
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("datetime must be timezone-aware (UTC)")
        return value.astimezone(UTC)

    def _purge(self, moment: datetime) -> int:
        """Drop the tickets expired at ``moment``; the caller holds the lock."""
        return self._revoke(lambda ticket: ticket.expires_at <= moment)

    def _revoke(self, predicate: Callable[[Ticket], bool]) -> int:
        """Drop the tickets ``predicate`` selects; the caller holds the lock."""
        doomed = [value for value, ticket in self._tickets.items() if predicate(ticket)]
        for value in doomed:
            del self._tickets[value]
        return len(doomed)

    def _evict_soonest_to_expire(self, count: int) -> None:
        """Drop the ``count`` tickets with the least time left; lock is held.

        Only reached when the table is full of live tickets. The cap bounds this
        process's ticket memory, so something has to go, and the ticket closest
        to expiring is the one whose loss costs least.
        """
        ordered = sorted(
            self._tickets.values(),
            key=lambda ticket: (ticket.expires_at, ticket.value),
        )
        for ticket in ordered[:count]:
            del self._tickets[ticket.value]


# The process-wide store the routes and the scheduler import. The name is never
# rebound, so reset_tickets empties this instance in place.
tickets = TicketStore()


def reset_tickets() -> None:
    """Empty the module-level ticket store.

    For the test suite: it leaves one empty store behind so a test never
    consumes a ticket another test minted.
    """
    tickets.reset()
