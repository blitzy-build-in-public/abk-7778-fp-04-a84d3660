"""The dashboard WebSocket hub behind ``WS /api/v1/stream`` (plan 0.4.5, plan 0.7.3).

Every surface that pushes state to a browser goes through this module: the host
status a liveness sweep derives, the alert transitions the evaluator makes, the
service health discovery records, the deployment progress a rollout streams and the
result of an operator action. Each of those services calls :func:`publish` with a
topic, an envelope type and a payload; the hub fans the envelope out to every
connection subscribed to that topic and touches no store, no socket and no lock.

The envelope is :class:`app.schemas.auth.StreamEnvelope` — ``{"v": 1, "type",
"topic", "ts", "seq", "data"}`` — and it is the only shape the stream carries.
``seq`` is per connection and monotonic, so a gap in it is the client's
dropped-frame signal: the hub keeps one counter per subscriber and spends it on every
envelope it builds for that connection, including the
:data:`LAGGED_TYPE` notice.

Topics
------
Exactly four spellings, no wildcard, no regex and no nested namespace (plan 0.4.5):

* ``fleet`` — fleet-level host status and metric summaries;
* ``alerts`` — alert instance transitions and incident-timeline events;
* ``host:<host_id>`` — one host's status, metric summary, service health and action
  results, where the id is the 26-character ULID of a ``hosts`` row;
* ``deploy:<deployment_id>`` — one deployment's progress, where the id is the
  decimal ``deployments.id``.

Anything else is refused rather than guessed at: a topic is a routing key a browser
names, and the hub cannot know what an unfamiliar spelling was meant to select.

Message types on the dashboard stream
-------------------------------------
The eight envelope types the dashboard stream carries are fixed by plan 0.4.5, and
the senders share them with the browser. Each is published through :func:`publish`
on behalf of another service, except :data:`LAGGED_TYPE` — the eighth name in the
list — which the hub itself builds when a connection's queue overflows::

    host.status        host.metric_summary    alert.state
    alert.event        service.health         deployment.status
    action.result      stream.lagged

``stream.closed`` is not one of them: it is the interactive-terminal termination
signal plan 0.4.5 describes — the terminal socket's ``closed`` frame carrying
``reason: host_restarted`` — and it never travels on the dashboard hub.

A payload carries ids, states, numbers and short summaries only. No token, webhook
URL, SMTP credential or raw request body is ever placed in one (plan 0.4.7), and no
log line here names a payload: logs carry the topic, the type and counts, and the
text of an exception passes through :func:`app.settings.redact` first.

Why a bounded queue per connection
----------------------------------
A browser on a slow link cannot be allowed to grow server memory, and a publish must
never wait for one that has fallen behind. Each connection therefore has a queue of
:data:`MAX_QUEUE` envelopes that :meth:`RealtimeHub.publish` fills with
``put_nowait``. When the queue is full the *oldest* envelope is discarded to make
room for a :data:`LAGGED_TYPE` envelope carrying the accumulated drop count and the
topics the connection holds, so the client refetches what it missed. The server keeps
no backlog and the client is told, rather than shown a chart that is quietly stale.

The queue only bounds what the server holds if the socket in front of it pushes back,
so a registered connection's outbound socket buffer is capped (see
:func:`_bound_outbound_buffering`). Without that cap the kernel socket send buffer
autotunes into the megabytes and swallows thousands of envelopes before the transport
reports backpressure: the queue would keep draining, a reader that stopped would cost
the server megabytes, and neither the drop-oldest bound nor the ``stream.lagged``
notice would ever run.

Why publishing is synchronous
-----------------------------
:meth:`RealtimeHub.publish` is a plain function and never awaits. It is called from
ingest, the alert evaluator, the uptime tracker, service discovery, the deployment
runner and the action service, none of which may yield control, fail or slow down
because a browser stopped reading. A publish that cannot be queued is counted and
dropped; a publish that raises while serving one subscriber is logged and the
remaining subscribers still receive it.

Single process by design
------------------------
The hub is module state inside one uvicorn process (plan 0.9.2). There is deliberately
no broker, no Redis and no cross-process fan-out: subscriptions, per-connection
sequence numbers and the bounded queues are single-writer bookkeeping, and a second
backend replica holding its own copy of this table would silently split stream routing
between them. Do not "fix" that by moving the subscriber table into Redis — the plan
settles that the hub does not scale horizontally, and a documented limit is the answer
rather than a half-built workaround.
"""

from __future__ import annotations

import asyncio
import logging
import socket
from collections import OrderedDict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, Final, Protocol, runtime_checkable

from pydantic import TypeAdapter, ValidationError

from app.schemas.auth import MAX_TOPICS, StreamEnvelope
from app.schemas.common import ULID, AppError, ErrorCode, new_ulid
from app.schemas.users import ROLE_RANK, Role, role_satisfies
from app.settings import redact

__all__ = [
    "CLOSE_NORMAL",
    "CLOSE_SERVICE_RESTART",
    "DEPLOY_TOPIC_PREFIX",
    "HOST_TOPIC_PREFIX",
    "LAGGED_TYPE",
    "MAX_KNOWN_DEPLOYMENTS",
    "MAX_KNOWN_HOSTS",
    "MAX_OUTBOUND_SOCKET_BUFFER_BYTES",
    "MAX_QUEUE",
    "MAX_TOPICS",
    "SERVER_PING_INTERVAL_SECONDS",
    "TOPIC_ALERTS",
    "TOPIC_FLEET",
    "RealtimeHub",
    "Subscriber",
    "WebSocketLike",
    "close_all",
    "close_user",
    "hub",
    "publish",
    "reset_hub",
]

logger = logging.getLogger(__name__)

# The per-connection queue bound (plan 0.4.5). A thousand envelopes is several minutes
# of fleet traffic for a browser that stopped reading, and small enough that a
# thousand stalled connections still cost a bounded amount of memory.
MAX_QUEUE: Final[int] = 1000

# The kernel send buffer a dashboard stream's socket is capped to (see
# ``_bound_outbound_buffering``). Linux autotunes a socket's send buffer into the
# megabytes, which is thousands of envelopes — several times :data:`MAX_QUEUE` — held
# for a reader that has stopped, and reaching that ceiling is the only thing that makes
# the ASGI transport report backpressure. Tens of kilobytes is a whole burst of fleet
# traffic on a link that is being read, so capping it costs a healthy browser nothing
# and makes the queue the buffer that fills first.
MAX_OUTBOUND_SOCKET_BUFFER_BYTES: Final[int] = 32 * 1024

TOPIC_FLEET: Final[str] = "fleet"
TOPIC_ALERTS: Final[str] = "alerts"
HOST_TOPIC_PREFIX: Final[str] = "host:"
DEPLOY_TOPIC_PREFIX: Final[str] = "deploy:"

# The one envelope type this module publishes: a connection's queue overflowed and
# the browser must refetch the topics it names.
LAGGED_TYPE: Final[str] = "stream.lagged"

# Close codes on the dashboard stream (plan 0.7.3): 1000 when the user logs out, and
# 1012 on backend shutdown so the client reconnects and resubscribes. The agent
# channel declares the same numbers in ``app.agent_hub.protocol``; this module may not
# import that one, so the two spellings are pinned in agreement by unit tests.
CLOSE_NORMAL: Final[int] = 1000
CLOSE_SERVICE_RESTART: Final[int] = 1012

# The server's ping cadence on the dashboard stream (plan 0.7.3), read by the stream
# route's writer loop. The hub itself sends no frames.
SERVER_PING_INTERVAL_SECONDS: Final[int] = 25

# How many host ids and deployment ids the "does this topic name something that
# exists" cache keeps. Both caches are insertion-ordered and evict the oldest entry,
# so a long-running process that sees hosts and deployments created and deleted
# forever still holds a fixed amount of memory.
MAX_KNOWN_HOSTS: Final[int] = 10_000
MAX_KNOWN_DEPLOYMENTS: Final[int] = 10_000

# The four topic kinds the classifier answers with. ``fleet`` and ``alerts`` are their
# own kinds, since their spelling carries no object id; ``host`` and ``deploy`` are
# the prefixes without the trailing colon.
_KIND_FLEET: Final[str] = TOPIC_FLEET
_KIND_ALERTS: Final[str] = TOPIC_ALERTS
_KIND_HOST: Final[str] = "host"
_KIND_DEPLOY: Final[str] = "deploy"

# The lowest role that may read each topic kind (plan 0.4.5, plan 0.7.3).
# ``fleet``, ``alerts`` and ``host:<id>`` are readable by a viewer; ``deploy:<id>`` is
# operator and above, because every deployment surface in the API is operator and
# above. The values are role names ranked through the one ladder declared in
# ``app.schemas.users``, so a topic minimum cannot come to admit a different set of
# roles from a route's requirement or a ticket's.
_TOPIC_MINIMUM_ROLE: Final[dict[str, str]] = {
    _KIND_FLEET: "viewer",
    _KIND_ALERTS: "viewer",
    _KIND_HOST: "viewer",
    _KIND_DEPLOY: "operator",
}

# The largest value a PostgreSQL bigint column holds: the ceiling for a deployment id
# spelled inside a topic. The digit count is measured from that ceiling so an
# over-long string of digits is refused before ``int()`` sees it, which keeps it from
# reaching the interpreter's int-string conversion limit.
_MAX_BIGINT: Final[int] = 2**63 - 1
_MAX_BIGINT_DIGITS: Final[int] = len(str(_MAX_BIGINT))

# One shared adapter for the host-id grammar, so classifying a topic does not rebuild
# the schema on every subscribe message. ``app.schemas.auth`` validates ticket
# parameters the same way: the Crockford pattern has one definition, in
# ``app.schemas.common.ULID``, and this module applies it rather than restating it.
_ULID_ADAPTER: Final[TypeAdapter[str]] = TypeAdapter(ULID)


@runtime_checkable
class WebSocketLike(Protocol):
    """The slice of a WebSocket the hub needs, so it depends on no server framework.

    Starlette's ``WebSocket`` satisfies it and ``routes_system.py`` passes one
    straight in; a unit test passes a recording fake with no socket and no event loop
    behind it. The two methods are the whole contract: the hub never reads from the
    socket, so a router owns its receive loop and its writer drains
    :meth:`Subscriber.drain`.
    """

    async def send_text(self, data: str) -> None:
        """Send one text frame to the browser."""

    async def close(self, code: int = CLOSE_NORMAL, reason: str | None = None) -> None:
        """Close the socket, telling the browser why with ``code`` and ``reason``."""


def _new_queue() -> asyncio.Queue[StreamEnvelope]:
    """Build one connection's bounded queue.

    ``asyncio.Queue`` binds no event loop when it is constructed — it resolves one
    lazily on the first blocking call — so a subscriber can be registered from a
    synchronous context and a queue built outside a running loop is still usable
    inside one.
    """
    return asyncio.Queue(maxsize=MAX_QUEUE)


@runtime_checkable
class _SocketOptions(Protocol):
    """The slice of a socket the outbound cap needs: ``setsockopt`` and nothing else.

    It is a protocol rather than ``socket.socket`` because the socket an event loop
    hands back is the loop's own object (uvloop's is not a ``socket.socket``), and the
    cap only ever sets one option on it.
    """

    def setsockopt(self, level: int, option: int, value: int) -> None:
        """Set one socket option."""


def _connection_socket(ws: WebSocketLike) -> _SocketOptions | None:
    """Return the socket ``ws`` writes to when the ASGI server can be reached, else ``None``.

    ASGI offers no call that reaches a connection's transport, and the socket the hub
    wants to cap belongs to the server that accepted the connection. What the socket
    object does carry is the ``send`` callable the server handed the application —
    uvicorn's own bound ``asgi_send`` method — wrapped by the framework's exception
    handler for as long as it is handled there. The transport that method sits on is
    the one holding the socket, so this follows those wrappers to the bound method and
    asks its transport for the socket.

    Nothing here is required for the stream to serve: a server whose send callable
    leads nowhere, or a transport that exposes no socket, answers ``None`` and the hub
    keeps whatever outbound buffering the kernel allows.
    """
    pending: list[Any] = [getattr(ws, "_send", None)]
    seen: set[int] = set()
    while pending:
        candidate = pending.pop()
        if candidate is None or id(candidate) in seen:
            continue
        seen.add(id(candidate))
        transport = getattr(getattr(candidate, "__self__", None), "transport", None)
        if transport is not None:
            sock = transport.get_extra_info("socket")
            return sock if isinstance(sock, _SocketOptions) else None
        for cell in getattr(candidate, "__closure__", None) or ():
            try:
                pending.append(cell.cell_contents)
            except ValueError:  # pragma: no cover - an empty closure cell holds nothing
                continue
    return None


def _bound_outbound_buffering(ws: WebSocketLike) -> None:
    """Cap the socket send buffer behind one dashboard connection, best effort.

    The frames the writer loop hands to the ASGI server go into the kernel socket's
    send buffer, and Linux autotunes that buffer into the megabytes — several times
    :data:`MAX_QUEUE` envelopes. A reader that stops reading would therefore absorb
    thousands of envelopes before the server's transport reports backpressure, which
    is what lets the queue drain instead of filling and keeps the drop-oldest bound
    and its ``stream.lagged`` notice from ever engaging. Capping the send buffer puts
    the pipeline back inside the queue's scale, so the bound the plan states is the
    one that holds.

    Every failure is swallowed and logged at debug: a socket this build cannot tune
    (another server, a transport that hides its socket, an OS that refuses the option)
    leaves the stream serving exactly as it did before. The lookup itself is inside the
    guard for the same reason — a server whose send callable leads to something that
    raises on inspection is one more server this cannot tune, never a connection that
    fails to register.
    """
    try:
        sock = _connection_socket(ws)
        if sock is None:
            return
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, MAX_OUTBOUND_SOCKET_BUFFER_BYTES)
    except Exception as error:
        logger.debug("dashboard stream send buffer could not be capped: %s", redact(str(error)))


@dataclass(slots=True, eq=False)
class Subscriber:
    """One dashboard connection and the state the hub keeps for it.

    ``ws`` is the socket the router drains; ``queue`` is the bounded buffer between
    the synchronous :meth:`RealtimeHub.publish` and that socket's writer loop. ``seq``
    is spent one at a time by :meth:`next_seq` when an envelope is built for this
    connection, and ``dropped`` counts the envelopes discarded to keep the queue inside
    :data:`MAX_QUEUE`.

    Identity matters here rather than value: ``eq=False`` leaves a subscriber compared
    and hashed as the object it is, which is what a connection handle should do and
    what lets the hub hold it in a set or use it as a dict key.
    """

    id: str
    user_id: int
    role: Role
    ws: WebSocketLike
    queue: asyncio.Queue[StreamEnvelope] = field(default_factory=_new_queue)
    topics: set[str] = field(default_factory=set)
    seq: int = 0
    dropped: int = 0
    closed: bool = False
    connected_at: datetime = field(default_factory=lambda: datetime.now(UTC))

    def next_seq(self) -> int:
        """Spend and return this connection's next sequence number, counting from 1."""
        self.seq += 1
        return self.seq

    def enqueue(self, envelope: StreamEnvelope) -> bool:
        """Offer ``envelope`` to the queue without waiting.

        Returns whether it was queued: ``False`` when the queue is full or the
        connection is closed, which is the signal :meth:`RealtimeHub.publish` acts on
        by making room and queueing a :data:`LAGGED_TYPE` notice instead. Nothing here
        blocks, so a caller on the ingest path is never held up by a slow reader.
        """
        if self.closed:
            return False
        try:
            self.queue.put_nowait(envelope)
        except asyncio.QueueFull:
            return False
        return True

    def discard_oldest(self) -> bool:
        """Drop the oldest queued envelope to make room, counting it as dropped.

        Returns whether one was dropped. The queue is FIFO, so the oldest envelope is
        the least useful one: a browser that refetches on the lagged notice gets
        fresher state than the envelope it just lost.
        """
        try:
            self.queue.get_nowait()
        except asyncio.QueueEmpty:
            return False
        self.dropped += 1
        return True

    def drain(self) -> list[StreamEnvelope]:
        """Take every envelope queued so far, oldest first, without blocking.

        The socket writer loop calls this on each turn and re-queues nothing, so an
        envelope handed out here is the caller's. An empty list means there was
        nothing to send yet.
        """
        drained: list[StreamEnvelope] = []
        while True:
            try:
                drained.append(self.queue.get_nowait())
            except asyncio.QueueEmpty:
                return drained

    def is_subscribed(self, topic: str) -> bool:
        """Whether this connection currently holds ``topic``."""
        return topic in self.topics


class RealtimeHub:
    """The connections subscribed to the dashboard stream, and the fan-out over them.

    One instance is the process-wide :data:`hub`. Every method that changes the table
    does so without awaiting — the only coroutines are :meth:`close_user` and
    :meth:`close_all`, which close sockets and therefore have to await — so the
    registry cannot be observed half-updated by another task on the event loop.
    :meth:`publish` may be called from any task, including from inside a request
    handler on the ingest path, without ever yielding control.
    """

    def __init__(self) -> None:
        # Subscribers in registration order, and the same subscribers indexed by the
        # user that owns them so a logout closes exactly one account's sockets.
        self._subscribers: OrderedDict[str, Subscriber] = OrderedDict()
        self._user_subscribers: dict[int, dict[str, Subscriber]] = {}
        # The ids the "does this topic name something that exists" gate answers from.
        # See mark_host_known for why a miss is a cache miss and not an authorization
        # decision.
        self._known_hosts: OrderedDict[str, None] = OrderedDict()
        self._known_deployments: OrderedDict[str, None] = OrderedDict()

    # ------------------------------------------------------------------ registry

    def register(
        self,
        ws: WebSocketLike,
        user_id: int,
        role: Role,
        *,
        now: datetime | None = None,
    ) -> Subscriber:
        """Track one authenticated connection and return its subscriber.

        Called by the stream route once the socket's ticket has been consumed and its
        caller is known; the route keeps the returned subscriber to drain its queue
        and passes it back to :meth:`unregister` in the socket's ``finally``. Each call
        creates a new subscriber with its own id, sequence counter and queue, so one
        user with two tabs holds two independent connections.
        """
        moment = _now(now)
        subscriber = Subscriber(
            id=new_ulid(now=moment),
            user_id=user_id,
            role=role,
            ws=ws,
            connected_at=moment,
        )
        _bound_outbound_buffering(ws)
        self._subscribers[subscriber.id] = subscriber
        self._user_subscribers.setdefault(user_id, {})[subscriber.id] = subscriber
        logger.debug("stream subscriber registered: connections=%d", len(self._subscribers))
        return subscriber

    def unregister(self, subscriber: Subscriber) -> None:
        """Forget a connection; idempotent, and a no-op for one never registered.

        Safe to call from a socket's ``finally`` on every exit path, including after
        :meth:`close_user` or :meth:`close_all` already removed the connection.
        """
        if self._subscribers.pop(subscriber.id, None) is None:
            return
        subscriber.closed = True
        user_sockets = self._user_subscribers.get(subscriber.user_id, {})
        user_sockets.pop(subscriber.id, None)
        if not user_sockets:
            self._user_subscribers.pop(subscriber.user_id, None)

    # -------------------------------------------------------------- subscriptions

    async def subscribe(
        self,
        subscriber: Subscriber,
        topics: Sequence[str],
        *,
        now: datetime | None = None,
    ) -> list[str]:
        """Apply a subscribe message and return the topics the connection now holds.

        Four rules decide each requested topic, in this order (plan 0.4.5):

        1. **Spelling.** A topic is valid only as ``fleet``, ``alerts``,
           ``host:<ULID>`` or ``deploy:<canonical bigint>``. Anything else raises
           ``AppError(not_found, "unknown topic")``, so a client learns it asked for
           something the hub has no idea how to route.
        2. **Existence.** A ``host:<id>`` whose id the hub has not been told exists
           raises ``AppError(not_found, "unknown host")``. The known-host cache is the
           fast path in front of the ``hosts`` table, which is the authority on whether
           a host exists: the stream route resolves the ids :meth:`unknown_host_ids`
           reports as missing against that table and marks the rows it finds before
           calling here, so a miss at this point is a host the table does not have
           either. The cache grants nothing, it only names what the hub has been told
           about.
        3. **Role.** A topic the connection's role may not read is dropped *silently*:
           it is left out of the returned list and raises nothing, so a stale client
           cannot tell "you may not see this" from "there is nothing to see". ``fleet``,
           ``alerts`` and ``host:<id>`` are readable by a viewer; ``deploy:<id>`` is
           operator and above (plan 0.7.3).
        4. **Cap.** The union of the topics the connection already holds and the ones
           this message adds must not exceed :data:`MAX_TOPICS`, else
           ``AppError(validation_error, "topic cap exceeded")`` is raised with
           ``details={"max_topics": 50}``.

        The call is atomic: every requested topic is validated before any is applied,
        so a message naming one bad topic changes nothing. A topic already held is
        reported again rather than repeated in the list, and a closed connection
        accepts nothing (an empty list). ``now`` is accepted for signature symmetry
        with :meth:`register` and :meth:`publish`; no subscription state is derived
        from the clock today.
        """
        del now
        if subscriber.closed:
            return []
        accepted: list[str] = []
        seen: set[str] = set()
        for topic in topics:
            classified = _classify_topic(topic)
            if classified is None:
                raise AppError(
                    code=ErrorCode.not_found,
                    message="unknown topic",
                    status_code=404,
                )
            kind, object_id = classified
            if kind == _KIND_HOST and object_id not in self._known_hosts:
                raise AppError(
                    code=ErrorCode.not_found,
                    message="unknown host",
                    status_code=404,
                )
            if not _role_may_read(subscriber.role, kind):
                continue
            if topic not in seen:
                seen.add(topic)
                accepted.append(topic)
        if len(subscriber.topics.union(accepted)) > MAX_TOPICS:
            raise AppError(
                code=ErrorCode.validation_error,
                message="topic cap exceeded",
                details={"max_topics": MAX_TOPICS},
            )
        subscriber.topics.update(accepted)
        logger.debug("stream subscription applied: accepted=%d", len(accepted))
        return accepted

    def unsubscribe(self, subscriber: Subscriber, topics: Sequence[str]) -> list[str]:
        """Drop the named topics from one connection and return the ones it held.

        An unsubscribe names what the client no longer wants, so a topic the
        connection never held — a misspelling, a host it lost interest in — is ignored
        rather than refused: there is nothing for a client to recover from.
        """
        removed: list[str] = []
        for topic in topics:
            if topic in subscriber.topics:
                subscriber.topics.discard(topic)
                removed.append(topic)
        return removed

    # ------------------------------------------------------------------ fan-out

    def publish(
        self,
        topic: str,
        type_: str,
        data: Mapping[str, Any],
        *,
        now: datetime | None = None,
    ) -> int:
        """Fan one envelope out to every connection subscribed to ``topic``.

        Synchronous and non-blocking by contract: it never awaits, never raises into
        its caller and never slows one down, so ingest, alert evaluation, uptime,
        discovery, deployments and actions can call it without a thought for the
        browsers reading.

        Each subscribed connection gets its own envelope — its own ``seq``, and its own
        copy of ``data`` so neither the caller's mapping nor another connection's
        payload can be mutated underneath it. A connection whose queue is full loses
        its oldest envelope and receives a :data:`LAGGED_TYPE` notice instead, which
        grows the queue no further than :data:`MAX_QUEUE`.

        Returns the number of connections the publish reached, counted per subscriber
        rather than per envelope: a connection told it lagged was reached too.
        """
        try:
            moment = _now(now)
            payload = dict(data)
        except Exception as error:
            # data not being a mapping is the caller's bug, and reporting it must not
            # become the caller's failure: nothing was published, and the caller's
            # ingest or alert transition goes on.
            logger.warning("stream publish dropped: %s", redact(str(error)))
            return 0

        reached = 0
        for subscriber in list(self._subscribers.values()):
            if subscriber.closed or not subscriber.is_subscribed(topic):
                continue
            try:
                self._deliver(subscriber, topic, type_, payload, moment)
            except Exception as error:
                logger.warning(
                    "stream publish on topic %s (type %s) failed for a subscriber: %s",
                    topic,
                    type_,
                    redact(str(error)),
                )
                continue
            reached += 1
        return reached

    def _deliver(
        self,
        subscriber: Subscriber,
        topic: str,
        type_: str,
        payload: Mapping[str, Any],
        moment: datetime,
    ) -> None:
        """Queue one envelope for one connection, overflowing into a lagged notice.

        A full queue loses its oldest envelope and gains the notice that says how much
        the connection missed, so the queue stays inside :data:`MAX_QUEUE` and the
        browser is told to refetch instead of being left with a stale view. The notice
        spends the sequence number the dropped envelope would have had, so the gap the
        client sees in ``seq`` is the drop itself and nothing else.
        """
        envelope = StreamEnvelope(
            v=1,
            type=type_,
            topic=topic,
            ts=moment,
            seq=subscriber.next_seq(),
            data=dict(payload),
        )
        if subscriber.enqueue(envelope):
            return
        subscriber.discard_oldest()
        lagged = StreamEnvelope(
            v=1,
            type=LAGGED_TYPE,
            topic=topic,
            ts=moment,
            seq=subscriber.next_seq(),
            data={
                "dropped": subscriber.dropped,
                "topics": sorted(subscriber.topics),
            },
        )
        subscriber.enqueue(lagged)

    # -------------------------------------------------------------------- closing

    async def close_user(
        self,
        user_id: int,
        code: int = CLOSE_NORMAL,
        reason: str = "logout",
    ) -> int:
        """Close every connection one user holds and return how many were closed.

        ``POST /api/v1/auth/logout`` calls this after revoking the user's tickets and
        refresh rows (plan 0.4.5), so a signed-out browser is not left reading a stream
        it no longer has a session for. Connections belonging to other users are
        untouched.
        """
        targets = list(self._user_subscribers.get(user_id, {}).values())
        closed = 0
        for subscriber in targets:
            if await self._close(subscriber, code=code, reason=reason):
                closed += 1
        return closed

    async def close_all(
        self,
        code: int = CLOSE_SERVICE_RESTART,
        reason: str = "backend_restart",
    ) -> int:
        """Close every connection, for the application's shutdown path.

        The default close code is ``1012`` rather than ``1000`` (plan 0.7.3): a client
        that sees it reconnects and resubscribes, where a normal close tells it the
        session ended. Sockets are closed one at a time, so a browser that has already
        gone away cannot stop the rest from being told.
        """
        closed = 0
        for subscriber in list(self._subscribers.values()):
            if await self._close(subscriber, code=code, reason=reason):
                closed += 1
        return closed

    async def _close(self, subscriber: Subscriber, *, code: int, reason: str) -> bool:
        """Close one subscriber's socket and forget it; ``False`` if it was already gone."""
        if subscriber.closed:
            self.unregister(subscriber)
            return False
        # Marked closed before the await: a publish arriving while the socket is
        # closing sees the flag and skips the connection instead of queueing an
        # envelope nobody will ever send.
        subscriber.closed = True
        try:
            await subscriber.ws.close(code=code, reason=reason)
        except Exception as error:
            logger.debug("closing a stream subscriber failed: %s", redact(str(error)))
        self.unregister(subscriber)
        return True

    # ------------------------------------------------------------------ known ids

    def unknown_host_ids(self, topics: Sequence[str]) -> list[str]:
        """Return the host ids ``topics`` names that this hub has not been told exist.

        The read side of the known-host cache, for the stream route: a ``host:<ULID>``
        topic whose id is absent here may still name a row in the ``hosts`` table, and
        the hub touches no store, so the route resolves these ids there and marks the
        ones it finds before calling :meth:`subscribe`. Ids come back in topic order
        and once each, because one subscribe message may name a host twice.

        A topic that is not a topic — an unknown spelling, a ``fleet``, ``alerts`` or
        ``deploy:<id>`` name — is ignored rather than answered: :meth:`subscribe`
        refuses the unknown spellings as ``unknown topic`` itself, and the other three
        kinds are never gated on this cache.
        """
        missing: list[str] = []
        seen: set[str] = set()
        for topic in topics:
            classified = _classify_topic(topic)
            if classified is None:
                continue
            kind, object_id = classified
            if kind != _KIND_HOST or object_id is None:
                continue
            if object_id in self._known_hosts or object_id in seen:
                continue
            seen.add(object_id)
            missing.append(object_id)
        return missing

    def mark_host_known(self, host_id: str) -> None:
        """Remember that ``host_id`` exists, so ``host:<id>`` may be subscribed to.

        The marks come from ingest on every accepted report, from the liveness sweep
        and the uptime tracker, and from the host routes when they list, read or create
        a host. This is the fast path in front of the ``hosts`` table rather than the
        authority on what exists: a miss is a cue for the stream route to look the id
        up in the table, and the cache grants nothing to anyone. A value that is not a
        ULID could never be subscribed to either, so it is ignored rather than stored.
        """
        if not _is_ulid(host_id):
            logger.debug("ignoring a known-host mark that is not a ULID")
            return
        _remember(self._known_hosts, host_id, MAX_KNOWN_HOSTS)

    def forget_host(self, host_id: str) -> None:
        """Drop a deleted host from the cache.

        Called by the host delete route once the row has gone, so a later subscribe to
        that id is resolved against the ``hosts`` table and refused instead of being
        answered from a stale entry. Connections already subscribed to that host's
        topic keep it until they unsubscribe or reconnect: a deleted host publishes
        nothing, so the stale subscription carries no data, and tearing it out under a
        live client would surprise the reconnect that is about to drop it anyway.
        """
        self._known_hosts.pop(host_id, None)

    def mark_deployment_known(self, deployment_id: int | str) -> None:
        """Remember a deployment id so its progress topic is known to the hub.

        Deployment topics are not gated on this cache the way host topics are — the
        plan rejects unknown host ids only — so a deployment id is recorded here to
        keep the bounded view of what the process has seen, and a deployment started a
        moment ago needs no further bookkeeping before a client subscribes to it.
        """
        text = _deployment_id_text(deployment_id)
        if text is None:
            logger.debug("ignoring a known-deployment mark that is not a positive bigint")
            return
        _remember(self._known_deployments, text, MAX_KNOWN_DEPLOYMENTS)

    def forget_deployment(self, deployment_id: int | str) -> None:
        """Drop a deployment id from the bounded known-deployment set."""
        text = _deployment_id_text(deployment_id)
        if text is not None:
            self._known_deployments.pop(text, None)

    # --------------------------------------------------------------------- health

    def stats(self) -> dict[str, int]:
        """Summarise the hub for ``GET /api/v1/system/health`` and for tests.

        Five counts, cheap enough to read per request: ``connections`` for the
        registered connections, ``subscribers_by_role`` for the per-role tally
        collapsed into one integer (the mapping's values are integers, so the
        breakdown is not a nested object), ``queued_envelopes`` for what is waiting to
        be sent, ``topics_total`` for the distinct topics at least one connection
        holds, and ``dropped_total`` for the envelopes the queue bound has discarded.
        """
        queued = 0
        dropped = 0
        by_role: dict[str, int] = dict.fromkeys(ROLE_RANK, 0)
        topics: set[str] = set()
        for subscriber in self._subscribers.values():
            queued += subscriber.queue.qsize()
            dropped += subscriber.dropped
            topics.update(subscriber.topics)
            if subscriber.role in by_role:
                by_role[subscriber.role] += 1
        return {
            "connections": len(self._subscribers),
            "subscribers_by_role": sum(by_role.values()),
            "queued_envelopes": queued,
            "topics_total": len(topics),
            "dropped_total": dropped,
        }


# The process-wide hub (plan 0.4.1, plan 0.9.2). Services call the module-level
# ``publish`` below rather than binding this name, so ``reset_hub`` in a test takes
# effect for every caller; a service that does ``from app.services.realtime import
# hub`` holds the instance it imported, and is the one way to get this wrong.
hub: RealtimeHub = RealtimeHub()


def publish(topic: str, type_: str, data: Mapping[str, Any], *, now: datetime | None = None) -> int:
    """Publish one envelope on the process-wide hub and return how many it reached.

    The module-level spelling services use: ``realtime.publish("fleet", "host.status",
    {"host_id": ..., "status": ...})``. See :meth:`RealtimeHub.publish` for the
    synchronous, never-raising contract.
    """
    return hub.publish(topic, type_, data, now=now)


async def close_user(user_id: int, code: int = CLOSE_NORMAL, reason: str = "logout") -> int:
    """Close every stream connection ``user_id`` holds on the process-wide hub."""
    return await hub.close_user(user_id, code=code, reason=reason)


async def close_all(code: int = CLOSE_SERVICE_RESTART, reason: str = "backend_restart") -> int:
    """Close every stream connection on the process-wide hub, for shutdown."""
    return await hub.close_all(code=code, reason=reason)


def reset_hub() -> None:
    """Replace the process-wide hub with a fresh one, for tests.

    Not a production operation: the lifespan closes sockets with :func:`close_all`, and
    nothing calls this outside the test suite. A fresh hub holds no connections, no
    known host ids and no known deployment ids, so tests cannot inherit a cache or a
    subscriber from the test before.
    """
    global hub
    hub = RealtimeHub()


# ------------------------------------------------------------------ topic grammar


def _classify_topic(topic: str) -> tuple[str, str | None] | None:
    """Classify a topic into its kind and object id, or ``None`` if it is not a topic.

    The four spellings of plan 0.4.5 and nothing else. A ``host:`` suffix must be a
    26-character ULID; a ``deploy:`` suffix must be a positive bigint in its canonical
    decimal spelling, so ``deploy:7`` is a topic and ``deploy:07`` is not — the
    canonical form is what :meth:`RealtimeHub.mark_deployment_known` stores, and one
    spelling per deployment keeps exact string matching sufficient everywhere else.
    """
    if topic == TOPIC_FLEET:
        return (_KIND_FLEET, None)
    if topic == TOPIC_ALERTS:
        return (_KIND_ALERTS, None)
    if topic.startswith(HOST_TOPIC_PREFIX):
        host_id = topic[len(HOST_TOPIC_PREFIX) :]
        return (_KIND_HOST, host_id) if _is_ulid(host_id) else None
    if topic.startswith(DEPLOY_TOPIC_PREFIX):
        text = topic[len(DEPLOY_TOPIC_PREFIX) :]
        canonical = _canonical_bigint_text(text)
        if canonical is None or canonical != text:
            return None
        return (_KIND_DEPLOY, canonical)
    return None


def _is_ulid(value: str) -> bool:
    """Whether ``value`` is a 26-character ULID of the Crockford alphabet.

    Applied through :data:`app.schemas.common.ULID`'s own schema rather than a
    restated pattern, so a host id and a topic suffix are held to one definition. The
    schema's anchors mean a trailing newline or surrounding whitespace is refused too.
    """
    try:
        _ULID_ADAPTER.validate_python(value)
    except ValidationError:
        return False
    return True


def _canonical_bigint_text(raw: str) -> str | None:
    """Return the canonical decimal spelling of a positive bigint, or ``None``.

    The grammar is the one ``app.schemas.auth`` applies to a log source id: ASCII
    digits only, leading zeros stripped before the length and range checks, so an
    arbitrarily long run of digits is refused on its stripped length without ever
    reaching the interpreter's int-string conversion limit.
    """
    if not raw or not (raw.isascii() and raw.isdigit()):
        return None
    digits = raw.lstrip("0")
    if not digits or len(digits) > _MAX_BIGINT_DIGITS or int(digits) > _MAX_BIGINT:
        return None
    return digits


def _deployment_id_text(deployment_id: int | str) -> str | None:
    """Return the canonical decimal text of a deployment id, or ``None`` if malformed.

    Accepts the id as an int (what ``deployments.id`` is in Python) or as the text a
    topic carries, so the callers that mark, forget and classify a deployment do not
    each have to spell the same normalisation. ``bool`` is refused although it is an
    ``int`` subclass: ``True`` is not deployment 1.
    """
    if isinstance(deployment_id, bool):
        return None
    if isinstance(deployment_id, int):
        if 0 < deployment_id <= _MAX_BIGINT:
            return str(deployment_id)
        return None
    return _canonical_bigint_text(deployment_id)


def _role_may_read(role: str, kind: str) -> bool:
    """Whether ``role`` may receive envelopes on a topic of ``kind``.

    The comparison is :func:`app.schemas.users.role_satisfies` against the role
    ``kind`` requires, the same ladder the route dependency and the ticket mint rank
    through. An unrecognised role ranks below every minimum, so it reads nothing: the
    ladder fails closed rather than open when a role arrives that the schema does not
    declare.
    """
    return role_satisfies(role, _TOPIC_MINIMUM_ROLE[kind])


def _remember(cache: OrderedDict[str, None], key: str, limit: int) -> None:
    """Remember ``key`` in a bounded insertion-ordered cache, evicting the oldest.

    A key already present is moved to the most-recent end rather than re-inserted, so
    a host that keeps reporting never ages out while hosts created and deleted once
    do; a new key beyond ``limit`` evicts the least recently marked entry, which is
    what keeps a long-running process from growing without bound.
    """
    if key in cache:
        cache.move_to_end(key)
        return
    if len(cache) >= limit:
        cache.popitem(last=False)
    cache[key] = None


def _as_utc(moment: datetime) -> datetime:
    """Return ``moment`` as an aware UTC datetime, reading a naive one as UTC."""
    if moment.tzinfo is None or moment.utcoffset() is None:
        return moment.replace(tzinfo=UTC)
    return moment.astimezone(UTC)


def _now(now: datetime | None) -> datetime:
    """Return the moment an envelope is stamped with, defaulting to the wall clock.

    A naive value is read as UTC rather than refused: this runs inside
    :meth:`RealtimeHub.publish`, whose contract is that it never raises, and a clock
    passed in from a caller that forgot its timezone must not become a failed ingest.
    """
    return datetime.now(UTC) if now is None else _as_utc(now)
