"""Unit tests for the dashboard stream hub's delivery contract, ``app.services.realtime``.

``WS /api/v1/stream`` is how the dashboard learns that a host went down, an alert fired
or a deploy finished (plan 0.4.5, plan 0.7.3), and ``app.services.realtime`` is the fan-out
behind it: a registry of authenticated connections, the topics each one holds, a bounded
queue per connection and one synchronous, never-raising ``publish``. Where
``tests/unit/test_realtime.py`` pins the class member by member, this module walks one
browser connection through the whole lifecycle — register, subscribe, publish, overflow,
drain, close — through the process-wide ``hub`` singleton and the module-level
``publish``/``close_user``/``close_all`` the services actually call, and asserts the four
guarantees plan 0.4.5 fixes:

* the envelope on the wire is ``{"v": 1, "type", "topic", "ts", "seq", "data"}``, with
  ``seq`` spent per connection from 1, so a gap is the client's dropped-frame signal;
* the topic families are ``fleet``, ``alerts``, ``host:<ULID>`` and ``deploy:<id>``, a
  connection receives only what it subscribed to, and a topic its role may not read is
  dropped silently;
* one connection holds at most ``MAX_TOPICS`` (50) topics and a queue of at most
  ``MAX_QUEUE`` (1,000) envelopes — an overflow loses the oldest envelope and queues a
  ``stream.lagged`` notice instead, so the queue never grows past its bound;
* ``publish`` is a plain function: a stalled browser cannot delay, fail or grow a publish
  to a healthy one.

Two behaviours are pinned as the module documents them rather than as a loose reading of
the plan would suggest, and each has a test named for the rule it asserts:

* only ``host:<ULID>`` topics are gated on the known-id cache. ``mark_deployment_known``
  records a deployment id in a bounded view, and a well-formed ``deploy:<id>`` is accepted
  without it: plan 0.4.5 says the server rejects unknown *host* ids, and ``subscribe``
  raises ``AppError(not_found, "unknown host")`` for exactly that kind.
* each overflow publish appends its own ``stream.lagged`` notice rather than coalescing a
  stalled connection's notices into one, so a queue that overflowed 501 times holds 501
  notices. What the bound guarantees is the length — the queue never exceeds
  ``MAX_QUEUE`` — and each notice carries the running drop count, so the newest is the
  authoritative one.

No database, no InfluxDB, no socket and no ASGI application takes part: the socket is the
``fake_websocket`` double of ``tests/conftest.py``, which records the close code and reason
the hub chose, and a queue is filled by publishing rather than by racing a consumer, so
nothing here sleeps and no result depends on the wall clock.
"""

from __future__ import annotations

import inspect
import json
from collections.abc import Callable, Iterator, Sequence
from datetime import datetime

import pytest

from app.schemas.auth import MAX_TOPICS, StreamEnvelope
from app.schemas.common import AppError, ErrorCode, new_ulid
from app.schemas.users import Role
from app.services import realtime
from app.services.realtime import (
    CLOSE_NORMAL,
    CLOSE_SERVICE_RESTART,
    LAGGED_TYPE,
    MAX_QUEUE,
    TOPIC_ALERTS,
    TOPIC_FLEET,
    Subscriber,
    WebSocketLike,
)
from tests.conftest import Clock

# Hosts are 26-character Crockford ULIDs: the spelling a ``hosts.id`` row carries and the
# only suffix a ``host:`` topic accepts.
HOST_A = "01ARZ3NDEKTSV4RRFFQ69G5FA1"
HOST_B = "01ARZ3NDEKTSV4RRFFQ69G5FA2"
HOST_A_TOPIC = f"host:{HOST_A}"
HOST_B_TOPIC = f"host:{HOST_B}"

# Deployment ids are the decimal ``deployments.id`` a ``deploy:`` topic carries.
DEPLOY_TOPIC = "deploy:7"
OTHER_DEPLOY_TOPIC = "deploy:8"

# User ids are the small integers ``users.id`` holds; nothing here is a credential.
VIEWER_ID = 7
OTHER_ID = 8


@pytest.fixture(autouse=True)
def _fresh_hub() -> Iterator[None]:
    """Start and end every test on an empty hub.

    ``tests/conftest.py`` resets the process-wide hub around each test already; this
    module asserts that isolation itself because every case here drives the singleton
    directly, and a subscriber outliving its test would receive the next test's envelopes
    — the one class of bug the hub exists to prevent.
    """
    realtime.reset_hub()
    yield
    realtime.reset_hub()


async def _connect(
    websocket: WebSocketLike,
    user_id: int,
    role: Role,
    topics: Sequence[str] = (),
    *,
    now: datetime,
) -> Subscriber:
    """Register one dashboard connection on the process-wide hub and subscribe it."""
    subscriber = realtime.hub.register(websocket, user_id, role, now=now)
    if topics:
        assert await realtime.hub.subscribe(subscriber, topics) == list(topics)
    return subscriber


def _known_host_topics(count: int) -> list[str]:
    """Mark ``count`` fresh hosts known and return one ``host:`` topic for each."""
    topics: list[str] = []
    for _ in range(count):
        host_id = new_ulid()
        realtime.hub.mark_host_known(host_id)
        topics.append(f"host:{host_id}")
    return topics


# ------------------------------------------------------------ envelope shape and sequence


async def test_a_published_envelope_reaches_the_browser_in_the_shape_the_plan_fixes(
    fake_websocket: Callable[..., WebSocketLike], clock: Clock
) -> None:
    """The frame the browser parses is the six-key envelope, stamped on the fleet clock."""
    subscriber = await _connect(fake_websocket(), VIEWER_ID, "viewer", [TOPIC_FLEET], now=clock.now)
    payload = {"host_id": HOST_A, "status": "down", "open_alerts": 2}

    assert realtime.publish(TOPIC_FLEET, "host.status", payload, now=clock.now) == 1

    envelope = subscriber.drain()[0]
    frame = json.loads(envelope.model_dump_json())
    assert set(frame) == {"v", "type", "topic", "ts", "seq", "data"}
    assert frame["v"] == 1
    assert frame["type"] == "host.status"
    assert frame["topic"] == TOPIC_FLEET
    assert frame["data"] == payload
    assert frame["seq"] == 1
    assert isinstance(frame["ts"], str)
    stamped = datetime.fromisoformat(frame["ts"])
    assert stamped.tzinfo is not None
    assert stamped == clock.now
    # The same bytes decoded through the schema the SPA mirrors keep the offset-bearing
    # timestamp rather than losing the zone.
    decoded = StreamEnvelope.model_validate_json(envelope.model_dump_json())
    assert decoded.ts == clock.now
    assert decoded.ts.utcoffset() is not None
    assert decoded.data == payload


async def test_the_sequence_is_spent_per_connection_and_starts_at_one_for_each(
    fake_websocket: Callable[..., WebSocketLike], clock: Clock
) -> None:
    first = await _connect(fake_websocket(), VIEWER_ID, "viewer", [TOPIC_FLEET], now=clock.now)
    second = await _connect(fake_websocket(), OTHER_ID, "viewer", [TOPIC_FLEET], now=clock.now)

    for n in (1, 2, 3):
        assert realtime.publish(TOPIC_FLEET, "host.status", {"n": n}, now=clock.now) == 2

    assert [envelope.seq for envelope in first.drain()] == [1, 2, 3]
    assert [envelope.seq for envelope in second.drain()] == [1, 2, 3]


async def test_a_publish_nobody_subscribes_to_reaches_nobody_and_spends_no_sequence(
    fake_websocket: Callable[..., WebSocketLike], clock: Clock
) -> None:
    subscriber = await _connect(fake_websocket(), VIEWER_ID, "viewer", [TOPIC_FLEET], now=clock.now)

    assert realtime.publish(TOPIC_ALERTS, "alert.state", {"instance_id": 1}, now=clock.now) == 0

    assert subscriber.queue.qsize() == 0
    assert subscriber.seq == 0
    # The first envelope this connection does get is still its first.
    assert realtime.publish(TOPIC_FLEET, "host.status", {"host_id": HOST_A}, now=clock.now) == 1
    assert subscriber.drain()[0].seq == 1


# ------------------------------------------------------------------------- topic families


async def test_the_four_topic_families_are_accepted_for_a_known_host_and_deployment(
    fake_websocket: Callable[..., WebSocketLike], clock: Clock
) -> None:
    realtime.hub.mark_host_known(HOST_A)
    realtime.hub.mark_deployment_known(7)
    requested = [TOPIC_FLEET, TOPIC_ALERTS, HOST_A_TOPIC, DEPLOY_TOPIC]
    subscriber = await _connect(fake_websocket(), VIEWER_ID, "operator", requested, now=clock.now)

    assert subscriber.topics == set(requested)
    for topic, type_ in (
        (TOPIC_FLEET, "host.status"),
        (TOPIC_ALERTS, "alert.state"),
        (HOST_A_TOPIC, "service.health"),
        (DEPLOY_TOPIC, "deployment.status"),
    ):
        assert realtime.publish(topic, type_, {"topic": topic}, now=clock.now) == 1

    assert [envelope.topic for envelope in subscriber.drain()] == requested


async def test_an_unknown_host_topic_refuses_the_whole_message_until_the_host_is_marked(
    fake_websocket: Callable[..., WebSocketLike], clock: Clock
) -> None:
    """Subscribe is atomic: the fleet topic in the same message is not applied either."""
    subscriber = realtime.hub.register(fake_websocket(), VIEWER_ID, "operator", now=clock.now)

    with pytest.raises(AppError) as excinfo:
        await realtime.hub.subscribe(subscriber, [TOPIC_FLEET, HOST_A_TOPIC])

    assert excinfo.value.code is ErrorCode.not_found
    assert excinfo.value.message == "unknown host"
    assert subscriber.topics == set()

    realtime.hub.mark_host_known(HOST_A)

    assert await realtime.hub.subscribe(subscriber, [TOPIC_FLEET, HOST_A_TOPIC]) == [
        TOPIC_FLEET,
        HOST_A_TOPIC,
    ]


async def test_a_deployment_topic_needs_no_known_deployment_mark(
    fake_websocket: Callable[..., WebSocketLike], clock: Clock
) -> None:
    """Only ``host:`` topics are gated on the known-id cache (plan 0.4.5).

    ``mark_deployment_known`` records a deployment id in the hub's bounded view of what
    the process has seen; ``subscribe`` accepts a well-formed ``deploy:<id>`` whether or
    not that id was ever marked, because the plan rejects unknown *host* ids and nothing
    else.
    """
    # Nothing has called ``mark_deployment_known`` for 987654, and the topic is still taken.
    deployment_topic = "deploy:987654"
    subscriber = await _connect(
        fake_websocket(), VIEWER_ID, "operator", [deployment_topic], now=clock.now
    )

    assert deployment_topic in subscriber.topics
    published = realtime.publish(
        deployment_topic, "deployment.status", {"status": "running"}, now=clock.now
    )
    assert published == 1


@pytest.mark.parametrize("topic", ["host:", "host:not-a-ulid", "fleet:x", "alerts:1", ""])
async def test_a_topic_outside_the_four_spellings_is_refused(
    fake_websocket: Callable[..., WebSocketLike], clock: Clock, topic: str
) -> None:
    subscriber = realtime.hub.register(fake_websocket(), VIEWER_ID, "admin", now=clock.now)

    with pytest.raises(AppError) as excinfo:
        await realtime.hub.subscribe(subscriber, [topic])

    assert excinfo.value.code is ErrorCode.not_found
    assert excinfo.value.message == "unknown topic"
    assert subscriber.topics == set()


async def test_a_connection_following_one_host_receives_no_other_hosts_envelopes(
    fake_websocket: Callable[..., WebSocketLike], clock: Clock
) -> None:
    realtime.hub.mark_host_known(HOST_A)
    realtime.hub.mark_host_known(HOST_B)
    subscriber = await _connect(
        fake_websocket(), VIEWER_ID, "viewer", [HOST_A_TOPIC], now=clock.now
    )

    assert realtime.publish(HOST_B_TOPIC, "host.status", {"host_id": HOST_B}, now=clock.now) == 0
    assert realtime.publish(HOST_A_TOPIC, "host.status", {"host_id": HOST_A}, now=clock.now) == 1

    queued = subscriber.drain()
    assert [envelope.topic for envelope in queued] == [HOST_A_TOPIC]
    assert queued[0].data == {"host_id": HOST_A}


async def test_a_deployment_topic_reaches_only_the_connection_watching_that_deployment(
    fake_websocket: Callable[..., WebSocketLike], clock: Clock
) -> None:
    watcher = await _connect(fake_websocket(), VIEWER_ID, "operator", [DEPLOY_TOPIC], now=clock.now)
    other = await _connect(
        fake_websocket(), OTHER_ID, "operator", [OTHER_DEPLOY_TOPIC], now=clock.now
    )

    assert (
        realtime.publish(DEPLOY_TOPIC, "deployment.status", {"status": "succeeded"}, now=clock.now)
        == 1
    )
    assert (
        realtime.publish(
            OTHER_DEPLOY_TOPIC, "deployment.status", {"status": "failed"}, now=clock.now
        )
        == 1
    )

    assert [envelope.data["status"] for envelope in watcher.drain()] == ["succeeded"]
    assert [envelope.data["status"] for envelope in other.drain()] == ["failed"]


# -------------------------------------------------------------------- the 50-topic cap


async def test_fifty_host_topics_fill_the_cap_and_the_fifty_first_is_refused(
    fake_websocket: Callable[..., WebSocketLike], clock: Clock
) -> None:
    topics = _known_host_topics(MAX_TOPICS)
    subscriber = realtime.hub.register(fake_websocket(), VIEWER_ID, "admin", now=clock.now)

    assert await realtime.hub.subscribe(subscriber, topics) == topics

    extra = _known_host_topics(1)[0]
    with pytest.raises(AppError) as excinfo:
        await realtime.hub.subscribe(subscriber, [extra])

    assert excinfo.value.code is ErrorCode.validation_error
    assert excinfo.value.message == "topic cap exceeded"
    assert excinfo.value.details == {"max_topics": MAX_TOPICS}
    assert subscriber.topics == set(topics)
    # The refused message changed nothing: a topic among the fifty still delivers.
    assert realtime.publish(topics[0], "host.status", {"host_id": HOST_A}, now=clock.now) == 1
    assert [envelope.topic for envelope in subscriber.drain()] == [topics[0]]


async def test_unsubscribing_frees_a_slot_for_one_more_topic(
    fake_websocket: Callable[..., WebSocketLike], clock: Clock
) -> None:
    topics = _known_host_topics(MAX_TOPICS + 1)
    subscriber = realtime.hub.register(fake_websocket(), VIEWER_ID, "admin", now=clock.now)
    await realtime.hub.subscribe(subscriber, topics[:MAX_TOPICS])

    assert realtime.hub.unsubscribe(subscriber, [topics[0]]) == [topics[0]]
    assert await realtime.hub.subscribe(subscriber, topics[MAX_TOPICS:]) == topics[MAX_TOPICS:]

    assert len(subscriber.topics) == MAX_TOPICS
    assert realtime.publish(topics[0], "host.status", {}, now=clock.now) == 0
    assert realtime.publish(topics[-1], "host.status", {}, now=clock.now) == 1
    assert [envelope.topic for envelope in subscriber.drain()] == [topics[-1]]


# ------------------------------------------------- the 1,000-envelope queue and overflow


async def test_a_thousand_envelopes_fill_the_queue_with_every_one_kept_in_order(
    fake_websocket: Callable[..., WebSocketLike], clock: Clock
) -> None:
    subscriber = await _connect(fake_websocket(), VIEWER_ID, "viewer", [TOPIC_FLEET], now=clock.now)

    for n in range(MAX_QUEUE):
        assert realtime.publish(TOPIC_FLEET, "host.status", {"n": n}, now=clock.now) == 1

    assert subscriber.queue.qsize() == MAX_QUEUE
    queued = subscriber.drain()
    assert len(queued) == MAX_QUEUE
    assert [envelope.data["n"] for envelope in queued] == list(range(MAX_QUEUE))
    assert [envelope.seq for envelope in queued] == list(range(1, MAX_QUEUE + 1))
    assert LAGGED_TYPE not in {envelope.type for envelope in queued}


async def test_the_overflow_publish_drops_the_oldest_and_queues_exactly_one_lagged_notice(
    fake_websocket: Callable[..., WebSocketLike], clock: Clock
) -> None:
    subscriber = await _connect(fake_websocket(), VIEWER_ID, "viewer", [TOPIC_FLEET], now=clock.now)
    for n in range(MAX_QUEUE + 1):
        realtime.publish(TOPIC_FLEET, "host.status", {"n": n}, now=clock.now)

    queued = subscriber.drain()
    assert len(queued) == MAX_QUEUE
    assert queued[0].data == {"n": 1}
    assert [envelope.type for envelope in queued].count(LAGGED_TYPE) == 1
    lagged = queued[-1]
    assert lagged.type == LAGGED_TYPE
    assert lagged.topic == TOPIC_FLEET
    assert lagged.data == {"dropped": 1, "topics": [TOPIC_FLEET]}
    seqs = [envelope.seq for envelope in queued]
    assert seqs == sorted(set(seqs))
    # The dropped envelope and the notice each spent a number, so the gap the client sees
    # is the one envelope it lost.
    assert lagged.seq == MAX_QUEUE + 2


async def test_each_overflow_publish_appends_its_own_lagged_notice_without_growing_the_queue(
    fake_websocket: Callable[..., WebSocketLike], clock: Clock
) -> None:
    """A stalled connection holds one notice per overflow publish, never more envelopes.

    The alternative reading — that the hub coalesces a stalled connection's notices into
    a single re-armed one — is not what ``RealtimeHub._deliver`` does: every publish that
    finds the queue full discards the oldest envelope and queues a fresh ``stream.lagged``
    carrying the running drop count, so the newest notice is the authoritative one. What
    the bound guarantees is the length: the queue stays at ``MAX_QUEUE`` however long the
    browser stays away (plan 0.4.5).
    """
    subscriber = await _connect(fake_websocket(), VIEWER_ID, "viewer", [TOPIC_FLEET], now=clock.now)
    for n in range(MAX_QUEUE + 1):
        realtime.publish(TOPIC_FLEET, "host.status", {"n": n}, now=clock.now)

    for n in range(MAX_QUEUE + 1, MAX_QUEUE + 501):
        realtime.publish(TOPIC_FLEET, "host.status", {"n": n}, now=clock.now)
        assert subscriber.queue.qsize() == MAX_QUEUE

    queued = subscriber.drain()
    assert len(queued) == MAX_QUEUE
    assert subscriber.dropped == 501
    assert [envelope.type for envelope in queued].count(LAGGED_TYPE) == 501
    assert [envelope.data["n"] for envelope in queued if envelope.type != LAGGED_TYPE] == [
        *range(501, MAX_QUEUE)
    ]
    assert queued[-1].type == LAGGED_TYPE
    assert queued[-1].data == {"dropped": 501, "topics": [TOPIC_FLEET]}


async def test_a_drained_connection_receives_again_and_its_sequence_never_resets(
    fake_websocket: Callable[..., WebSocketLike], clock: Clock
) -> None:
    subscriber = await _connect(fake_websocket(), VIEWER_ID, "viewer", [TOPIC_FLEET], now=clock.now)
    for n in range(MAX_QUEUE + 1):
        realtime.publish(TOPIC_FLEET, "host.status", {"n": n}, now=clock.now)
    subscriber.drain()
    spent = subscriber.seq
    assert spent == MAX_QUEUE + 2

    assert realtime.publish(TOPIC_FLEET, "host.status", {"n": "after"}, now=clock.now) == 1
    assert realtime.publish(TOPIC_FLEET, "host.status", {"n": "later"}, now=clock.now) == 1

    queued = subscriber.drain()
    assert [envelope.seq for envelope in queued] == [spent + 1, spent + 2]
    assert [envelope.data["n"] for envelope in queued] == ["after", "later"]


# --------------------------------------------------------- publish never blocks or fails


async def test_publish_is_a_plain_function_that_returns_while_the_queue_is_full(
    fake_websocket: Callable[..., WebSocketLike], clock: Clock
) -> None:
    subscriber = await _connect(fake_websocket(), VIEWER_ID, "viewer", [TOPIC_FLEET], now=clock.now)
    assert inspect.iscoroutinefunction(realtime.hub.publish) is False
    assert inspect.iscoroutinefunction(realtime.publish) is False
    for n in range(MAX_QUEUE):
        realtime.publish(TOPIC_FLEET, "host.status", {"n": n}, now=clock.now)

    assert realtime.publish(TOPIC_FLEET, "host.status", {"n": MAX_QUEUE}, now=clock.now) == 1
    assert realtime.publish(TOPIC_FLEET, "host.status", {"n": MAX_QUEUE + 1}, now=clock.now) == 1

    assert subscriber.queue.qsize() == MAX_QUEUE
    assert subscriber.dropped == 2


async def test_a_stalled_connection_does_not_hold_up_a_healthy_one(
    fake_websocket: Callable[..., WebSocketLike], clock: Clock
) -> None:
    stalled = await _connect(fake_websocket(), VIEWER_ID, "viewer", [TOPIC_FLEET], now=clock.now)
    for n in range(MAX_QUEUE):
        realtime.publish(TOPIC_FLEET, "host.status", {"n": n}, now=clock.now)
    healthy = await _connect(fake_websocket(), OTHER_ID, "viewer", [TOPIC_FLEET], now=clock.now)

    assert realtime.publish(TOPIC_FLEET, "host.status", {"host_id": HOST_A}, now=clock.now) == 2

    delivered = healthy.drain()
    assert [envelope.data for envelope in delivered] == [{"host_id": HOST_A}]
    assert delivered[0].seq == 1
    assert stalled.queue.qsize() == MAX_QUEUE
    assert stalled.drain()[-1].type == LAGGED_TYPE


# ------------------------------------------------------------------------- role filtering


async def test_a_viewer_loses_the_deployment_topic_silently_and_keeps_its_other_topics(
    fake_websocket: Callable[..., WebSocketLike], clock: Clock
) -> None:
    realtime.hub.mark_host_known(HOST_A)
    viewer = await _connect(fake_websocket(), VIEWER_ID, "viewer", [TOPIC_FLEET], now=clock.now)

    accepted = await realtime.hub.subscribe(viewer, [TOPIC_ALERTS, HOST_A_TOPIC, DEPLOY_TOPIC])

    assert accepted == [TOPIC_ALERTS, HOST_A_TOPIC]
    assert DEPLOY_TOPIC not in viewer.topics
    assert viewer.topics == {TOPIC_FLEET, TOPIC_ALERTS, HOST_A_TOPIC}
    assert (
        realtime.publish(DEPLOY_TOPIC, "deployment.status", {"status": "running"}, now=clock.now)
        == 0
    )


@pytest.mark.parametrize("role", ["operator", "admin"])
async def test_an_operator_and_an_admin_may_follow_a_deployment(
    fake_websocket: Callable[..., WebSocketLike], clock: Clock, role: Role
) -> None:
    subscriber = await _connect(fake_websocket(), VIEWER_ID, role, [DEPLOY_TOPIC], now=clock.now)

    assert (
        realtime.publish(DEPLOY_TOPIC, "deployment.status", {"status": "running"}, now=clock.now)
        == 1
    )
    assert [envelope.type for envelope in subscriber.drain()] == ["deployment.status"]


async def test_a_viewer_may_follow_the_fleet_alerts_and_one_host(
    fake_websocket: Callable[..., WebSocketLike], clock: Clock
) -> None:
    realtime.hub.mark_host_known(HOST_A)
    subscriber = await _connect(
        fake_websocket(),
        VIEWER_ID,
        "viewer",
        [TOPIC_FLEET, TOPIC_ALERTS, HOST_A_TOPIC],
        now=clock.now,
    )

    assert realtime.publish(TOPIC_FLEET, "host.status", {}, now=clock.now) == 1
    assert realtime.publish(TOPIC_ALERTS, "alert.state", {}, now=clock.now) == 1
    assert realtime.publish(HOST_A_TOPIC, "service.health", {}, now=clock.now) == 1

    assert [envelope.topic for envelope in subscriber.drain()] == [
        TOPIC_FLEET,
        TOPIC_ALERTS,
        HOST_A_TOPIC,
    ]


# ------------------------------------------------------------------------- closing paths


async def test_close_user_closes_only_that_accounts_sockets_with_the_logout_code(
    fake_websocket: Callable[..., WebSocketLike], clock: Clock
) -> None:
    first_socket = fake_websocket()
    second_socket = fake_websocket()
    other_socket = fake_websocket()
    await _connect(first_socket, VIEWER_ID, "viewer", [TOPIC_FLEET], now=clock.now)
    await _connect(second_socket, VIEWER_ID, "viewer", [TOPIC_FLEET], now=clock.now)
    other = await _connect(other_socket, OTHER_ID, "viewer", [TOPIC_FLEET], now=clock.now)

    assert await realtime.close_user(VIEWER_ID) == 2

    assert first_socket.close_code == CLOSE_NORMAL
    assert second_socket.close_code == CLOSE_NORMAL
    assert first_socket.close_reason == "logout"
    assert other_socket.close_code is None
    assert other_socket.close_reason is None
    assert realtime.hub.stats()["connections"] == 1
    assert realtime.publish(TOPIC_FLEET, "host.status", {"host_id": HOST_A}, now=clock.now) == 1
    assert [envelope.data for envelope in other.drain()] == [{"host_id": HOST_A}]


async def test_close_all_closes_every_connection_with_the_service_restart_code(
    fake_websocket: Callable[..., WebSocketLike], clock: Clock
) -> None:
    first_socket = fake_websocket()
    second_socket = fake_websocket()
    await _connect(first_socket, VIEWER_ID, "viewer", [TOPIC_FLEET], now=clock.now)
    await _connect(second_socket, OTHER_ID, "admin", [TOPIC_ALERTS], now=clock.now)

    assert await realtime.close_all(1012) == 2

    for socket in (first_socket, second_socket):
        assert socket.close_code == CLOSE_SERVICE_RESTART
        assert socket.close_reason == "backend_restart"
    assert realtime.hub.stats()["connections"] == 0
    assert realtime.publish(TOPIC_FLEET, "host.status", {}, now=clock.now) == 0


async def test_an_unregistered_connection_receives_nothing_and_is_no_longer_counted(
    fake_websocket: Callable[..., WebSocketLike], clock: Clock
) -> None:
    subscriber = await _connect(fake_websocket(), VIEWER_ID, "viewer", [TOPIC_FLEET], now=clock.now)
    assert realtime.publish(TOPIC_FLEET, "host.status", {"n": 1}, now=clock.now) == 1

    realtime.hub.unregister(subscriber)

    assert subscriber.closed is True
    assert realtime.publish(TOPIC_FLEET, "host.status", {"n": 2}, now=clock.now) == 0
    # What was queued before the socket went is still the socket writer's to drain.
    assert [envelope.data["n"] for envelope in subscriber.drain()] == [1]
    assert realtime.hub.stats()["connections"] == 0
    assert realtime.hub.stats()["queued_envelopes"] == 0


async def test_reset_hub_leaves_no_subscriber_for_a_later_publish_to_reach(
    fake_websocket: Callable[..., WebSocketLike], clock: Clock
) -> None:
    subscriber = await _connect(fake_websocket(), VIEWER_ID, "viewer", [TOPIC_FLEET], now=clock.now)
    realtime.hub.mark_host_known(HOST_A)

    realtime.reset_hub()

    assert realtime.hub.stats() == {
        "connections": 0,
        "subscribers_by_role": 0,
        "queued_envelopes": 0,
        "topics_total": 0,
        "dropped_total": 0,
    }
    assert realtime.publish(TOPIC_FLEET, "host.status", {"host_id": HOST_A}, now=clock.now) == 0
    assert subscriber.queue.qsize() == 0
    # The host marks went with the old hub, so a fresh connection must be told again.
    fresh = realtime.hub.register(fake_websocket(), VIEWER_ID, "viewer", now=clock.now)
    with pytest.raises(AppError):
        await realtime.hub.subscribe(fresh, [HOST_A_TOPIC])


# -------------------------------------------------------------------------------- stats


async def test_stats_follow_registrations_publishes_and_unregistrations(
    fake_websocket: Callable[..., WebSocketLike], clock: Clock
) -> None:
    realtime.hub.mark_host_known(HOST_A)
    viewer = await _connect(fake_websocket(), VIEWER_ID, "viewer", [TOPIC_FLEET], now=clock.now)
    operator = await _connect(
        fake_websocket(), OTHER_ID, "operator", [TOPIC_FLEET, HOST_A_TOPIC], now=clock.now
    )
    assert operator.topics == {TOPIC_FLEET, HOST_A_TOPIC}

    assert realtime.publish(TOPIC_FLEET, "host.status", {}, now=clock.now) == 2
    assert realtime.publish(HOST_A_TOPIC, "service.health", {}, now=clock.now) == 1

    assert realtime.hub.stats() == {
        "connections": 2,
        "subscribers_by_role": 2,
        "queued_envelopes": 3,
        "topics_total": 2,
        "dropped_total": 0,
    }

    realtime.hub.unregister(viewer)

    assert realtime.hub.stats() == {
        "connections": 1,
        "subscribers_by_role": 1,
        "queued_envelopes": 2,
        "topics_total": 2,
        "dropped_total": 0,
    }
