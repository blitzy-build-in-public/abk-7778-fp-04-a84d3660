"""Authentication, WebSocket ticket and dashboard stream contracts.

This module owns the body of every call that hands out a credential or opens a
dashboard socket: the login and refresh request and response pair (plan 0.7.3),
the caller's own identity (``GET /api/v1/auth/me``), the single-use ticket minted
by ``POST /api/v1/stream/tickets`` (plan 0.4.5), and the two messages that cross
the dashboard stream socket — the envelope the server sends and the subscription
the browser sends, whose topic list is bounded here at :data:`MAX_TOPICS` so one
frame cannot name an unbounded list of topics.

It is a schema module: it reaches no store, no service, no router and no security
helper, so ``app.api``, ``app.services`` and ``app.security`` can all import it
without closing a cycle. The reverse direction is what the package forbids, which
is why the ticket surface enum is declared here in its own right rather than
imported from ``app.security.tickets``, and why :data:`MAX_TOPICS` — the bound on
one subscription message's topic list — is declared here and re-exported by
``app.services.realtime`` as the hub's per-connection cap.

Two strings in this module are bearer credentials for a short life:
``TokenResponse.access_token`` (15 minutes, plan 0.3.2) and ``TicketResponse.ticket``
(60 seconds, single use, bound to one socket surface). They are the only opaque
values declared here, both are documented as such, and both are excluded from
their model's repr so a formatted body cannot print them. The refresh token is
deliberately absent from every model — it travels in an ``HttpOnly`` cookie the
auth route sets — and no field here can carry a signing secret, an agent token
pepper or a notification endpoint (plan 0.4.7).
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any, Final, Literal, Self

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    TypeAdapter,
    ValidationError,
    field_serializer,
    field_validator,
    model_validator,
)

from app.schemas.common import ULID, UtcDatetime
from app.schemas.users import EmailAddress, Role

__all__ = [
    "MAX_TOPICS",
    "LoginRequest",
    "MeResponse",
    "StreamEnvelope",
    "SubscribeMessage",
    "TicketRequest",
    "TicketResource",
    "TicketResponse",
    "TokenResponse",
]

# The cap on the topics one connection may hold (plan 0.4.5, plan 0.7.3). A browser
# watches the fleet topic, the alert topic and the handful of hosts and deployments it
# has open, so fifty is generous while keeping one socket's fan-in bounded. Bounding
# the field with it refuses an oversized subscribe frame at message validation instead
# of after the hub has walked every entry. ``app.services.realtime`` re-exports this
# name as the hub's cap; the number is declared in this schema module because a schema
# may not import the service layer back.
MAX_TOPICS: Final[int] = 50

# The largest value a PostgreSQL bigint column can hold: the ceiling for a log
# source id, which is spelled as text inside the ticket parameters.
_MAX_BIGINT: Final[int] = 2**63 - 1

# How many decimal digits that ceiling spells. A source id whose significant
# digits run longer than this is refused before ``int()`` sees it, so a long
# string of digits never reaches Python's int-string conversion limit and turns
# the rule's own error into the interpreter's message.
_MAX_BIGINT_DIGITS: Final[int] = len(str(_MAX_BIGINT))

# The single rule text for a source id that is not a positive bigint in ASCII
# decimal text, reported whatever part of the check refused the value.
_SOURCE_ID_RULE: Final[str] = (
    "params['source_id'] must be the decimal id of a log source (a positive 64-bit integer)"
)

# The Docker container-id grammar, restated from
# ``app.security.allowlist.CONTAINER_ID_RE`` because this package imports no
# security module (the allowlist sits above the schemas in the import graph). It
# is applied with ``fullmatch`` so a trailing newline cannot slip past the ``$``.
_CONTAINER_ID_RE: Final[re.Pattern[str]] = re.compile(r"^[a-f0-9]{12,64}$")

# One shared adapter for the host-id check, so validating a ticket request does
# not rebuild the ULID schema on every call.
_HOST_ID_ADAPTER: Final[TypeAdapter[str]] = TypeAdapter(ULID)


class TicketResource(StrEnum):
    """The browser socket surfaces a ticket can be minted for (plan 0.7.3).

    The member spelling is the wire spelling: ``POST /api/v1/stream/tickets``
    accepts exactly these three values and the ticket is bound to the one it was
    given, so a ticket minted for the dashboard stream cannot open a log tail.

    ``app.security.tickets`` declares its own ``TicketResource`` with the same
    three values. It has to: the security layer imports the schemas, and a schema
    may not import the security layer back. A unit test compares the two member
    sets so neither side can gain or rename a surface without failing the run.
    """

    stream = "stream"
    logs = "logs"
    containers = "containers"


# The parameters each surface is opened with (plan 0.7.3): the dashboard stream
# takes none, a log tail names its host and source, a container log stream names
# its host and container. The tuple is the whole allowlist for that resource — a
# parameter outside it is refused rather than ignored, so a ticket is only ever
# minted for the surface whose parameters the caller actually sent.
_ALLOWED_PARAMS: Final[dict[TicketResource, tuple[str, ...]]] = {
    TicketResource.stream: (),
    TicketResource.logs: ("host_id", "source_id"),
    TicketResource.containers: ("host_id", "container_id"),
}


def _validate_host_id(value: str) -> None:
    """Reject anything that is not a 26-character ULID.

    ``params['host_id']`` becomes part of the ticket digest and of the socket's
    routing, so a malformed id must fail here rather than reaching
    ``app.security.tickets.params_digest`` as half a ticket no host can match.
    """
    try:
        _HOST_ID_ADAPTER.validate_python(value)
    except ValidationError as error:
        raise ValueError(
            "params['host_id'] must be a 26-character ULID of the Crockford alphabet"
        ) from error


def _normalise_source_id(value: str) -> str:
    """Return the canonical decimal spelling of a log source id.

    ``log_sources.id`` is a bigint identity, so the only text that can name a row
    is ASCII digits in the signed 64-bit range, counting from one. The id is
    returned in its canonical decimal spelling with no leading zeros: the socket
    handshake reads its parameters from the query string, where ``"7"`` and
    ``"007"`` name the same source, and ``params_digest`` hashes the literal text,
    so normalising here is what makes the mint-time digest and the digest of the
    socket's canonical query-string spelling agree whichever spelling the caller
    sent.

    Leading zeros are stripped before the length and range checks, so an
    arbitrarily long digit string is refused on its stripped length without ever
    reaching Python's int-string conversion limit.
    """
    if not (value.isascii() and value.isdigit()):
        raise ValueError(_SOURCE_ID_RULE)
    digits = value.lstrip("0")
    if not digits or len(digits) > _MAX_BIGINT_DIGITS or int(digits) > _MAX_BIGINT:
        raise ValueError(_SOURCE_ID_RULE)
    return digits


def _validate_container_id(value: str) -> None:
    """Reject anything that is not a Docker container id.

    This is the first of three gates: the allowlist and the agent re-check the same
    grammar before the daemon is called, so a ticket naming a malformed id fails
    before it is minted and again before any operation runs.
    """
    if not _CONTAINER_ID_RE.fullmatch(value):
        raise ValueError(
            "params['container_id'] must be 12 to 64 lower-case hexadecimal characters"
        )


class LoginRequest(BaseModel):
    """Body of ``POST /api/v1/auth/login``.

    A failed login answers the uniform ``unauthorized`` error for a wrong password,
    an unknown address and a deactivated account alike, never revealing whether an
    address exists.

    ``password`` is the plaintext a human typed: it is excluded from the model's
    repr so a body formatted into a log line or a traceback does not print it, and
    only its length is bounded here — argon2id verification decides the rest. The
    one-character floor refuses an empty password before that verification runs,
    and the ceiling bounds the work one request can ask for.
    """

    model_config = ConfigDict(extra="forbid")

    email: EmailAddress
    password: str = Field(min_length=1, max_length=256, repr=False)


class TokenResponse(BaseModel):
    """Body of both ``POST /api/v1/auth/login`` and ``POST /api/v1/auth/refresh``.

    The body is exactly the two members plan 0.7.3 publishes for both routes:
    ``access_token``, the 15-minute bearer credential for the HTTP API, and
    ``expires_in``, its lifetime in seconds, so a client can refresh before it
    lapses. No third member is declared — the token type is fixed by the auth
    scheme of the ``Authorization`` header, and echoing it back would widen a
    published shape ``frontend/src/api/types.ts`` does not describe.

    ``access_token`` is a bearer credential, so it is excluded from the model's
    repr: a body formatted into a log line or a traceback does not print it, and
    neither validation nor serialisation changes.

    The refresh token is deliberately not a field of this model: the auth route
    sets it as an ``HttpOnly`` cookie, so it never appears in a response body and
    cannot be read back by the SPA (plan 0.3.2, 0.4.5). ``extra="forbid"`` is what
    keeps an undeclared member out of that response.
    """

    model_config = ConfigDict(extra="forbid")

    # repr=False keeps the bearer token out of logs and tracebacks; it changes
    # neither validation nor serialisation, and the field order the route dumps
    # (`access_token`, `expires_in`) is unchanged.
    access_token: str = Field(repr=False)
    expires_in: int


class MeResponse(BaseModel):
    """Identity of the caller of ``GET /api/v1/auth/me``.

    ``from_attributes=True`` lets the route validate a ``users`` row directly; the
    model declares only the three attributes a client needs, so the stored
    password hash on that row has no path into the response.
    """

    model_config = ConfigDict(extra="forbid", from_attributes=True)

    id: int
    email: EmailAddress
    role: Role


class TicketRequest(BaseModel):
    """Body of ``POST /api/v1/stream/tickets``: mint one socket ticket.

    ``resource`` names the socket surface and ``params`` the objects it is scoped
    to; the shape of ``params`` is fixed by the resource and validated below, so a
    ticket can only be minted for the surface whose parameters the caller sent.
    The role check against that surface happens in the minting route and again
    inside ``app.security.tickets.TicketStore.mint``, which is where the surface's
    minimum role lives (plan 0.7.3).
    """

    model_config = ConfigDict(extra="forbid")

    resource: TicketResource
    params: dict[str, str] = Field(default_factory=dict)

    @field_validator("params", mode="before")
    @classmethod
    def _normalise_param_values(cls, value: Any) -> Any:
        """Spell an integer parameter value as its decimal text.

        The dashboard's ``TicketParams`` types ``source_id`` as a number, while the
        socket handshake reads its parameters from the query string, where every
        value is text. Normalising an integer here keeps both ends spelling the id
        the same way, so the mint-time digest and the handshake digest agree. A
        boolean is not a parameter value at all and is left for pydantic to refuse,
        as is every other non-string value.
        """
        if not isinstance(value, Mapping):
            return value
        return {
            key: str(item) if isinstance(item, int) and not isinstance(item, bool) else item
            for key, item in value.items()
        }

    @model_validator(mode="after")
    def _params_match_resource(self) -> Self:
        """Refuse a mismatched parameter set and canonicalise the source id it carries.

        The canonical spelling is written back into ``params`` rather than only
        checked, so the ticket is bound to the one text the handshake will digest.
        """
        allowed = _ALLOWED_PARAMS[self.resource]
        unexpected = sorted(key for key in self.params if key not in allowed)
        if unexpected:
            accepted = ", ".join(allowed) if allowed else "no parameters"
            raise ValueError(
                f"a {self.resource.value} ticket accepts {accepted}; "
                f"unexpected params: {', '.join(unexpected)}"
            )
        for key in allowed:
            if not self.params.get(key):
                raise ValueError(
                    f"a {self.resource.value} ticket requires a non-empty params[{key!r}]"
                )
        if "host_id" in allowed:
            _validate_host_id(self.params["host_id"])
        if "source_id" in allowed:
            self.params["source_id"] = _normalise_source_id(self.params["source_id"])
        if "container_id" in allowed:
            _validate_container_id(self.params["container_id"])
        return self


class TicketResponse(BaseModel):
    """Response of ``POST /api/v1/stream/tickets``.

    ``ticket`` is a single-use, 60-second opaque value bound to the caller and to
    the surface it was minted for: it is a credential for that one socket
    handshake and for no other surface, no other user and no other parameter set
    (plan 0.4.5). It leaves the process once, in this response body, and is never
    logged or echoed again. ``expires_at`` is when the store will refuse it.

    ``ticket`` is the same kind of bearer credential as :class:`TokenResponse`'s
    ``access_token``, so it is excluded from the model's repr as well: a body
    formatted into a log line or a traceback does not print it, and neither
    validation nor serialisation changes.
    """

    model_config = ConfigDict(extra="forbid")

    # repr=False keeps the single-use ticket out of logs and tracebacks; it
    # changes neither validation nor serialisation, and the response still
    # carries the ticket because the caller has no other way to read it.
    ticket: str = Field(repr=False)
    expires_at: UtcDatetime


class StreamEnvelope(BaseModel):
    """One envelope on the dashboard stream ``WS /api/v1/stream`` (plan 0.4.5).

    The shape is fixed: ``{"v": 1, "type": ..., "topic": ..., "ts": ..., "seq": ...,
    "data": {...}}``. ``app.services.realtime`` builds it and the stream route
    writes it to every subscribed connection; ``seq`` is per connection and
    monotonic, so a gap in it is the dropped-frame signal the client surfaces as a
    refetch. ``ts`` is the publishing instant as a UTC ISO-8601 string ending in
    ``Z`` — the spelling the plan's 0.4.5 example shows, and the one every other
    API timestamp uses — carrying the value's own precision, so a whole second has
    no fractional part and a microsecond-bearing instant keeps it.

    ``type`` is a plain ``str`` rather than a ``Literal`` over the eight types the
    plan names today — ``host.status``, ``host.metric_summary``, ``alert.state``,
    ``alert.event``, ``service.health``, ``deployment.status``, ``action.result``
    and ``stream.lagged``. That is a deliberate trade-off: the hub must be able to
    add a type without breaking the senders that build envelopes, and a schema that
    is closed on this field would turn a new hub event into a validation failure at
    the producer instead. For the same reason ``topic`` is a plain ``str``, holding
    one of ``fleet``, ``alerts``, ``host:<host_id>`` or ``deploy:<deployment_id>``:
    which topics a connection may receive is decided by the hub against its
    subscriptions and its role, not by the envelope.

    ``data`` carries the payload the frontend's ``StreamEnvelope`` union declares
    for each type. It is the one permissive member of this module, and it is a
    value, not an identifier: no credential is ever placed in it.
    """

    model_config = ConfigDict(extra="forbid")

    v: Literal[1] = 1
    type: str
    topic: str
    ts: UtcDatetime
    seq: int
    data: dict[str, Any]

    @field_serializer("ts")
    def _serialise_ts(self, value: datetime) -> str:
        """Write ``ts`` as the UTC ``Z``-suffixed ISO-8601 spelling in both dump modes.

        The envelope goes straight onto a socket, so ``model_dump()`` has to be
        JSON-encodable without a second conversion, and the text has to match the
        rest of the API: the plan's 0.4.5 example writes ``ts`` as
        ``2026-05-04T10:15:30Z``, and every REST model emits its UTC instants
        through pydantic's JSON mode in that same ``Z`` form. ``isoformat()`` alone
        would spell a UTC instant ``+00:00`` instead. ``UtcDatetime`` has already
        normalised any offset to UTC on the way in, and the value keeps whatever
        sub-second precision it carries.
        """
        return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


class SubscribeMessage(BaseModel):
    """One browser-to-server message on ``WS /api/v1/stream`` (plan 0.4.5).

    ``subscribe`` and ``unsubscribe`` carry the topics to add or drop; an empty
    list adds or drops nothing and is accepted as a no-op, because the SPA types
    ``topics`` as a list on both actions and the hub decides what a subscription
    means. ``ping`` carries none: the documented message is ``{"action": "ping"}``,
    so a ping naming topics is refused here rather than silently ignored.

    ``topics`` is bounded at :data:`MAX_TOPICS`, the 50-topic cap plan 0.4.5 sets
    for one connection, so an oversized frame is refused here at message
    validation rather than after the hub has walked every entry.

    The topic semantics stay with ``app.services.realtime`` when the subscription
    is applied, not here: the rejection of an unknown host id, the dropping of a
    topic the caller's role may not see and the cumulative cap across the messages
    one connection sends depend on the connection's identity and on the hosts the
    hub currently holds, neither of which a schema can see.
    """

    model_config = ConfigDict(extra="forbid")

    action: Literal["subscribe", "unsubscribe", "ping"]
    topics: list[str] = Field(default_factory=list, max_length=MAX_TOPICS)

    @model_validator(mode="after")
    def _ping_carries_no_topics(self) -> Self:
        """Refuse a ping that names topics: the keepalive carries none.

        The message is fixed text and names no topic the caller sent, so a
        submitted topic string cannot reach a log line or an error body through
        this rule.
        """
        if self.action == "ping" and self.topics:
            raise ValueError("a ping carries no topics")
        return self
