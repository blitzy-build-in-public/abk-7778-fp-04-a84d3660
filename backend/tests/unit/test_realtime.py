"""Unit tests for the dashboard WebSocket hub in ``app.services.realtime``.

``app.services.realtime`` is the in-process fan-out behind ``WS /api/v1/stream``
(plan 0.4.5, plan 0.7.3, plan 0.9.2): a registry of authenticated connections, the
topics each holds, a bounded queue per connection, and one synchronous
never-raising ``publish`` that every other service calls. The module's docstrings
are the specification, and this suite pins them with a recording socket and no
network, no event loop beyond the test's own and no configuration:

* registering twice for one user yields two independent subscribers, and
  unregistering an unknown subscriber is a no-op;
* a publish reaches only the connections subscribed to its topic, each with its own
  monotonic sequence number starting at 1, and returns how many it reached;
* a full queue drops its oldest envelope and queues a ``stream.lagged`` notice whose
  ``data["dropped"]`` counts what the connection lost, so the queue never grows past
  ``MAX_QUEUE``;
* subscribing is atomic: a message naming an invalid topic changes nothing. Fifty
  topics are accepted and the fifty-first raises ``AppError(validation_error)`` with
  ``details["max_topics"] == 50``;
* role filtering is silent: a viewer gets ``fleet``, ``alerts`` and ``host:<id>``
  and loses ``deploy:<id>`` without an error, while an operator gets all four;
* an unmarked host id raises ``AppError(not_found)`` until ``mark_host_known`` has
  seen it, the four topic spellings are the only ones accepted, and
  ``unknown_host_ids`` names the valid host topics the cache cannot answer, once
  each in topic order, so the stream route knows what to resolve in the hosts table;
* ``close_user`` closes exactly one account's sockets and ``close_all`` closes
  everything with the service-restart code ``1012``;
* ``publish`` is a plain function, not a coroutine, and a stalled consumer never
  makes it raise;
* ``stats`` reports connections, the collapsed per-role count, queued envelopes,
  distinct topics and total drops;
* registering a connection caps the send buffer of the socket behind it when the ASGI
  server's transport can be reached, and leaves the connection serving when it cannot;
* importing the module with no environment set exits cleanly and pulls in no store,
  no router and no agent hub.
"""

from __future__ import annotations

import asyncio
import inspect
import logging
import socket
import subprocess
import sys
from collections import OrderedDict
from collections.abc import Iterator, Mapping
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, cast

import pytest

from app.schemas.common import AppError, ErrorCode, new_ulid
from app.schemas.users import Role
from app.services import realtime
from app.services.realtime import (
    CLOSE_NORMAL,
    CLOSE_SERVICE_RESTART,
    LAGGED_TYPE,
    MAX_QUEUE,
    MAX_TOPICS,
    RealtimeHub,
    Subscriber,
    WebSocketLike,
)

NOW = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
HOST_A = "01ARZ3NDEKTSV4RRFFQ69G5FA1"
HOST_B = "01ARZ3NDEKTSV4RRFFQ69G5FA2"
HOST_C = "01ARZ3NDEKTSV4RRFFQ69G5FA3"


@pytest.fixture(autouse=True)
def _fresh_hub() -> Iterator[None]:
    """The hub is module state: replace it around every test so nothing leaks."""
    realtime.reset_hub()
    yield
    realtime.reset_hub()


# ------------------------------------------------------------------------------- fakes


class RecordingSocket:
    """A ``WebSocketLike`` that records the frames it is sent and how it closed.

    ``fail_close`` makes ``close`` raise, which is what a browser that vanished
    mid-shutdown looks like to the hub; the message carries a bearer token so the
    redaction of an exception path can be asserted rather than assumed.
    """

    def __init__(self, *, fail_close: bool = False) -> None:
        self.sent: list[str] = []
        self.closed: list[tuple[int, str | None]] = []
        self.fail_close = fail_close

    async def send_text(self, data: str) -> None:
        """Record one text frame."""
        self.sent.append(data)

    async def close(self, code: int = CLOSE_NORMAL, reason: str | None = None) -> None:
        """Record the close code and reason, or raise when told to."""
        if self.fail_close:
            raise RuntimeError("socket is gone; Authorization: Bearer CANARYVALUE")
        self.closed.append((code, reason))


def _subscriber(
    hub: RealtimeHub,
    *,
    user_id: int = 1,
    role: Role = "operator",
    socket: RecordingSocket | None = None,
) -> tuple[Subscriber, RecordingSocket]:
    """Register one connection on ``hub`` and return it with its socket."""
    ws = socket if socket is not None else RecordingSocket()
    return hub.register(ws, user_id, role, now=NOW), ws


async def _subscribe_fleet(hub: RealtimeHub, subscriber: Subscriber) -> None:
    """Subscribe one connection to the fleet topic, asserting the call accepted it."""
    assert await hub.subscribe(subscriber, [realtime.TOPIC_FLEET]) == [realtime.TOPIC_FLEET]


# --------------------------------------------------------------------------- registry


def test_register_twice_for_one_user_yields_two_independent_subscribers() -> None:
    hub = RealtimeHub()
    first, first_socket = _subscriber(hub, user_id=7, role="viewer")
    second, second_socket = _subscriber(hub, user_id=7, role="viewer")

    assert first.id != second.id
    assert first.user_id == second.user_id == 7
    assert first.ws is first_socket
    assert second.ws is second_socket
    assert first.queue is not second.queue
    assert first.queue.maxsize == MAX_QUEUE
    assert first.seq == second.seq == 0
    assert first.closed is False
    assert first.connected_at == NOW
    assert hub.stats()["connections"] == 2


def test_unregister_is_idempotent_and_ignores_an_unknown_subscriber() -> None:
    hub = RealtimeHub()
    subscriber, _ = _subscriber(hub, user_id=3)
    stranger = Subscriber(id=new_ulid(now=NOW), user_id=3, role="viewer", ws=RecordingSocket())

    hub.unregister(stranger)
    assert hub.stats()["connections"] == 1
    assert stranger.closed is False

    hub.unregister(subscriber)
    hub.unregister(subscriber)

    assert subscriber.closed is True
    assert hub.stats()["connections"] == 0


def test_a_subscriber_is_compared_by_identity() -> None:
    hub = RealtimeHub()
    first, _ = _subscriber(hub, user_id=1)
    second, _ = _subscriber(hub, user_id=1)

    assert first != second
    assert len({first, second}) == 2


# ---------------------------------------------------------------------------- fan-out


def test_publish_reaches_only_subscribers_of_the_topic() -> None:
    hub = RealtimeHub()
    fleet_subscriber, _ = _subscriber(hub, user_id=1)
    alerts_subscriber, _ = _subscriber(hub, user_id=2)
    asyncio.run(_subscribe_pair(hub, fleet_subscriber, alerts_subscriber))

    reached = hub.publish(realtime.TOPIC_FLEET, "host.status", {"host_id": HOST_A}, now=NOW)
    reached += hub.publish(realtime.TOPIC_ALERTS, "alert.state", {"instance_id": 4}, now=NOW)

    assert reached == 2
    assert fleet_subscriber.queue.qsize() == 1
    assert alerts_subscriber.queue.qsize() == 1
    fleet_envelope = fleet_subscriber.drain()[0]
    assert fleet_envelope.topic == realtime.TOPIC_FLEET
    assert fleet_envelope.type == "host.status"
    assert fleet_envelope.data == {"host_id": HOST_A}
    assert alerts_subscriber.drain()[0].type == "alert.state"


async def _subscribe_pair(
    hub: RealtimeHub,
    fleet_subscriber: Subscriber,
    alerts_subscriber: Subscriber,
) -> None:
    """Give the two connections one topic each, the fleet topic and the alert topic."""
    await hub.subscribe(fleet_subscriber, [realtime.TOPIC_FLEET])
    await hub.subscribe(alerts_subscriber, [realtime.TOPIC_ALERTS])


def test_sequence_numbers_are_per_connection_and_start_at_one() -> None:
    hub = RealtimeHub()
    first, _ = _subscriber(hub, user_id=1)
    second, _ = _subscriber(hub, user_id=2)
    asyncio.run(_subscribe_both(hub, first, second))

    hub.publish(realtime.TOPIC_FLEET, "host.status", {"n": 1}, now=NOW)
    hub.publish(realtime.TOPIC_FLEET, "host.status", {"n": 2}, now=NOW)

    first_envelopes = first.drain()
    second_envelopes = second.drain()
    assert [envelope.seq for envelope in first_envelopes] == [1, 2]
    assert [envelope.seq for envelope in second_envelopes] == [1, 2]
    assert first.seq == second.seq == 2


async def _subscribe_both(hub: RealtimeHub, first: Subscriber, second: Subscriber) -> None:
    """Subscribe two connections to the fleet topic."""
    await hub.subscribe(first, [realtime.TOPIC_FLEET])
    await hub.subscribe(second, [realtime.TOPIC_FLEET])


def test_publish_returns_the_number_of_connections_it_reached() -> None:
    hub = RealtimeHub()
    first, _ = _subscriber(hub, user_id=1)
    second, _ = _subscriber(hub, user_id=2)
    _subscriber(hub, user_id=3)
    asyncio.run(_subscribe_both(hub, first, second))

    assert hub.publish(realtime.TOPIC_FLEET, "host.status", {}, now=NOW) == 2
    assert hub.publish(realtime.TOPIC_ALERTS, "alert.state", {}, now=NOW) == 0


def test_publish_builds_the_envelope_shape_the_stream_carries() -> None:
    hub = RealtimeHub()
    subscriber, _ = _subscriber(hub, user_id=1)
    asyncio.run(_subscribe_fleet(hub, subscriber))

    hub.publish(realtime.TOPIC_FLEET, "host.metric_summary", {"cpu_percent": 41.2}, now=NOW)

    envelope = subscriber.drain()[0]
    assert envelope.v == 1
    assert envelope.type == "host.metric_summary"
    assert envelope.topic == realtime.TOPIC_FLEET
    assert envelope.seq == 1
    dumped = envelope.model_dump()
    assert dumped["ts"] == "2026-05-04T10:15:30Z"
    assert dumped["data"] == {"cpu_percent": 41.2}
    assert set(dumped) == {"v", "type", "topic", "ts", "seq", "data"}


def test_publish_defaults_the_timestamp_to_the_wall_clock_and_reads_a_naive_one_as_utc() -> None:
    hub = RealtimeHub()
    subscriber, _ = _subscriber(hub, user_id=1)
    asyncio.run(_subscribe_fleet(hub, subscriber))

    hub.publish(realtime.TOPIC_FLEET, "host.status", {})
    naive = datetime(2026, 5, 4, 12, 15, 30)
    hub.publish(realtime.TOPIC_FLEET, "host.status", {}, now=naive)

    clock_envelope, naive_envelope = subscriber.drain()
    assert clock_envelope.ts.tzinfo is not None
    assert naive_envelope.ts == naive.replace(tzinfo=UTC)
    assert naive_envelope.ts.utcoffset() == timedelta(0)


def test_publish_reads_an_offset_aware_moment_as_utc() -> None:
    hub = RealtimeHub()
    subscriber, _ = _subscriber(hub, user_id=1)
    asyncio.run(_subscribe_fleet(hub, subscriber))

    shifted = NOW.astimezone(timezone(timedelta(hours=2)))
    hub.publish(realtime.TOPIC_FLEET, "host.status", {}, now=shifted)

    assert subscriber.drain()[0].ts == NOW


def test_publish_copies_the_payload_for_each_connection() -> None:
    hub = RealtimeHub()
    first, _ = _subscriber(hub, user_id=1)
    second, _ = _subscriber(hub, user_id=2)
    asyncio.run(_subscribe_both(hub, first, second))
    payload: dict[str, Any] = {"host_id": HOST_A, "status": "up"}

    hub.publish(realtime.TOPIC_FLEET, "host.status", payload, now=NOW)
    payload["status"] = "down"

    assert first.drain()[0].data == {"host_id": HOST_A, "status": "up"}
    assert second.drain()[0].data == {"host_id": HOST_A, "status": "up"}


def test_publish_skips_a_connection_that_is_closed() -> None:
    hub = RealtimeHub()
    subscriber, _ = _subscriber(hub, user_id=1)
    asyncio.run(_subscribe_fleet(hub, subscriber))
    subscriber.closed = True

    assert hub.publish(realtime.TOPIC_FLEET, "host.status", {}, now=NOW) == 0
    assert subscriber.queue.qsize() == 0


# ---------------------------------------------------------------------------- overflow


def test_overflow_drops_the_oldest_envelope_and_queues_a_lagged_notice() -> None:
    hub = RealtimeHub()
    subscriber, _ = _subscriber(hub, user_id=1)
    asyncio.run(_subscribe_fleet(hub, subscriber))
    for index in range(MAX_QUEUE):
        hub.publish(realtime.TOPIC_FLEET, "host.status", {"n": index}, now=NOW)

    assert hub.publish(realtime.TOPIC_FLEET, "host.status", {"n": MAX_QUEUE}, now=NOW) == 1

    assert subscriber.queue.qsize() == MAX_QUEUE
    assert subscriber.dropped == 1
    queued = subscriber.drain()
    assert queued[0].data == {"n": 1}
    assert queued[-1].type == LAGGED_TYPE
    assert queued[-1].topic == realtime.TOPIC_FLEET
    assert queued[-1].data["dropped"] >= 1
    assert queued[-1].data["topics"] == [realtime.TOPIC_FLEET]
    # The dropped envelope spent its sequence number, so the gap the client sees
    # is the one it lost: 2..1000 survive and the lagged notice takes 1002.
    assert [envelope.seq for envelope in queued] == [*range(2, MAX_QUEUE + 1), MAX_QUEUE + 2]


def test_the_lagged_notice_accumulates_the_dropped_count_and_lists_held_topics() -> None:
    hub = RealtimeHub()
    subscriber, _ = _subscriber(hub, user_id=1)
    hub.mark_host_known(HOST_A)
    asyncio.run(subscribe_topics(hub, subscriber, [realtime.TOPIC_FLEET, f"host:{HOST_A}"]))
    for _ in range(MAX_QUEUE + 3):
        hub.publish(realtime.TOPIC_FLEET, "host.status", {}, now=NOW)

    newest = subscriber.drain()[-1]
    assert newest.type == LAGGED_TYPE
    assert newest.data["dropped"] == 3
    assert newest.data["topics"] == sorted([realtime.TOPIC_FLEET, f"host:{HOST_A}"])
    assert subscriber.dropped == 3


async def subscribe_topics(
    hub: RealtimeHub, subscriber: Subscriber, topics: list[str]
) -> list[str]:
    """Subscribe one connection to ``topics`` and return what was accepted."""
    return await hub.subscribe(subscriber, topics)


def test_publish_is_synchronous_and_never_raises_with_a_stalled_consumer() -> None:
    hub = RealtimeHub()
    subscriber, _ = _subscriber(hub, user_id=1)
    asyncio.run(_subscribe_fleet(hub, subscriber))

    assert inspect.iscoroutinefunction(hub.publish) is False
    assert inspect.iscoroutinefunction(realtime.publish) is False
    for index in range(10_000):
        hub.publish(realtime.TOPIC_FLEET, "host.status", {"n": index}, now=NOW)

    assert subscriber.queue.qsize() == MAX_QUEUE
    assert subscriber.dropped == 10_000 - MAX_QUEUE
    assert subscriber.drain()[-1].type == LAGGED_TYPE


def test_publish_never_raises_when_the_payload_is_not_a_mapping(
    caplog: pytest.LogCaptureFixture,
) -> None:
    hub = RealtimeHub()
    subscriber, _ = _subscriber(hub, user_id=1)
    asyncio.run(_subscribe_fleet(hub, subscriber))

    with caplog.at_level(logging.WARNING, logger="app.services.realtime"):
        reached = hub.publish(
            realtime.TOPIC_FLEET, "host.status", cast("Any", ["not", "a", "mapping"])
        )

    assert reached == 0
    assert subscriber.queue.qsize() == 0
    assert "stream publish dropped" in caplog.text


def test_publish_serves_the_other_connections_when_one_envelope_is_refused(
    caplog: pytest.LogCaptureFixture,
) -> None:
    hub = RealtimeHub()
    first, _ = _subscriber(hub, user_id=1)
    second, _ = _subscriber(hub, user_id=2)
    asyncio.run(_subscribe_both(hub, first, second))

    with caplog.at_level(logging.WARNING, logger="app.services.realtime"):
        reached = hub.publish(
            realtime.TOPIC_FLEET,
            "host.status",
            cast("Mapping[str, Any]", {1: "not a string key"}),
        )

    assert reached == 0
    assert first.queue.qsize() == 0
    assert second.queue.qsize() == 0
    assert caplog.text.count("failed for a subscriber") == 2


# ----------------------------------------------------------------------- subscriptions


def test_subscribe_accepts_fifty_topics_and_refuses_the_fifty_first() -> None:
    hub = RealtimeHub()
    subscriber, _ = _subscriber(hub, user_id=1, role="admin")
    topics = [f"host:{_known_host(hub)}" for _ in range(MAX_TOPICS)]

    accepted = asyncio.run(hub.subscribe(subscriber, topics))

    assert accepted == topics
    assert len(subscriber.topics) == MAX_TOPICS
    with pytest.raises(AppError) as excinfo:
        asyncio.run(hub.subscribe(subscriber, [f"host:{_known_host(hub)}"]))
    assert excinfo.value.code is ErrorCode.validation_error
    assert excinfo.value.details == {"max_topics": 50}
    assert excinfo.value.message == "topic cap exceeded"
    assert len(subscriber.topics) == MAX_TOPICS


def _known_host(hub: RealtimeHub) -> str:
    """Mint a ULID, mark it known on ``hub`` and return it."""
    host_id = new_ulid()
    hub.mark_host_known(host_id)
    return host_id


def test_resubscribing_a_held_topic_does_not_spend_the_topic_cap_twice() -> None:
    hub = RealtimeHub()
    subscriber, _ = _subscriber(hub, user_id=1, role="admin")
    topics = [f"host:{_known_host(hub)}" for _ in range(MAX_TOPICS)]
    asyncio.run(hub.subscribe(subscriber, topics))

    assert asyncio.run(hub.subscribe(subscriber, topics)) == topics
    assert len(subscriber.topics) == MAX_TOPICS


def test_subscribe_reports_a_repeated_topic_once() -> None:
    hub = RealtimeHub()
    subscriber, _ = _subscriber(hub, user_id=1, role="viewer")

    accepted = asyncio.run(
        hub.subscribe(
            subscriber, [realtime.TOPIC_FLEET, realtime.TOPIC_ALERTS, realtime.TOPIC_FLEET]
        )
    )

    assert accepted == [realtime.TOPIC_FLEET, realtime.TOPIC_ALERTS]
    assert subscriber.topics == {realtime.TOPIC_FLEET, realtime.TOPIC_ALERTS}


def test_subscribe_is_atomic_when_a_later_topic_is_invalid() -> None:
    hub = RealtimeHub()
    subscriber, _ = _subscriber(hub, user_id=1, role="admin")

    with pytest.raises(AppError) as excinfo:
        asyncio.run(hub.subscribe(subscriber, [realtime.TOPIC_FLEET, "../etc"]))

    assert excinfo.value.code is ErrorCode.not_found
    assert subscriber.topics == set()


def test_subscribe_ignores_a_closed_connection() -> None:
    hub = RealtimeHub()
    subscriber, _ = _subscriber(hub, user_id=1)
    subscriber.closed = True

    assert asyncio.run(hub.subscribe(subscriber, [realtime.TOPIC_FLEET])) == []
    assert subscriber.topics == set()


def test_viewer_does_not_see_a_deployment_topic_and_operator_does() -> None:
    hub = RealtimeHub()
    hub.mark_host_known(HOST_A)
    hub.mark_deployment_known(7)
    viewer, _ = _subscriber(hub, user_id=1, role="viewer")
    operator, _ = _subscriber(hub, user_id=2, role="operator")
    requested = [realtime.TOPIC_FLEET, realtime.TOPIC_ALERTS, f"host:{HOST_A}", "deploy:7"]

    viewer_accepted = asyncio.run(hub.subscribe(viewer, requested))
    operator_accepted = asyncio.run(hub.subscribe(operator, requested))

    assert viewer_accepted == [realtime.TOPIC_FLEET, realtime.TOPIC_ALERTS, f"host:{HOST_A}"]
    assert operator_accepted == requested
    assert "deploy:7" not in viewer.topics
    assert hub.publish("deploy:7", "deployment.status", {"status": "running"}) == 1


def test_an_admin_reads_every_topic_kind() -> None:
    hub = RealtimeHub()
    hub.mark_host_known(HOST_A)
    subscriber, _ = _subscriber(hub, user_id=1, role="admin")
    requested = [realtime.TOPIC_FLEET, realtime.TOPIC_ALERTS, f"host:{HOST_A}", "deploy:7"]

    assert asyncio.run(hub.subscribe(subscriber, requested)) == requested


def test_subscribe_refuses_an_unknown_host_until_it_is_marked() -> None:
    hub = RealtimeHub()
    subscriber, _ = _subscriber(hub, user_id=1, role="operator")
    topic = f"host:{HOST_A}"

    with pytest.raises(AppError) as excinfo:
        asyncio.run(hub.subscribe(subscriber, [topic]))
    assert excinfo.value.code is ErrorCode.not_found
    assert excinfo.value.message == "unknown host"
    assert subscriber.topics == set()

    hub.mark_host_known(HOST_A)

    assert asyncio.run(hub.subscribe(subscriber, [topic])) == [topic]


@pytest.mark.parametrize(
    "topic",
    [
        "host:not-a-ulid",
        "host:",
        "host:01arz3ndektsv4rrffq69g5fa1",
        f"host:{HOST_A}x",
        "deploy:",
        "deploy:0",
        "deploy:07",
        "deploy:-1",
        "deploy:1.5",
        "deploy:abc",
        "deploy:" + "9" * 20,
        "deploy:" + "9" * 40,
        "fleet:*",
        "fleet ",
        "FLEET",
        "alerts/x",
        "../etc",
        "",
    ],
)
def test_a_topic_outside_the_four_spellings_is_refused(topic: str) -> None:
    hub = RealtimeHub()
    subscriber, _ = _subscriber(hub, user_id=1, role="admin")

    with pytest.raises(AppError) as excinfo:
        asyncio.run(hub.subscribe(subscriber, [topic]))

    assert excinfo.value.code is ErrorCode.not_found
    assert excinfo.value.message == "unknown topic"
    assert subscriber.topics == set()


def test_the_largest_bigint_is_a_valid_deployment_topic() -> None:
    hub = RealtimeHub()
    subscriber, _ = _subscriber(hub, user_id=1, role="operator")
    largest = str(2**63 - 1)

    assert asyncio.run(hub.subscribe(subscriber, [f"deploy:{largest}"])) == [f"deploy:{largest}"]


def test_unsubscribe_returns_only_the_topics_the_connection_held() -> None:
    hub = RealtimeHub()
    subscriber, _ = _subscriber(hub, user_id=1, role="operator")
    hub.mark_host_known(HOST_A)
    asyncio.run(
        subscribe_topics(
            hub,
            subscriber,
            [realtime.TOPIC_FLEET, realtime.TOPIC_ALERTS, f"host:{HOST_A}"],
        )
    )

    removed = hub.unsubscribe(
        subscriber,
        [realtime.TOPIC_ALERTS, "host:" + HOST_B, "../etc", realtime.TOPIC_ALERTS],
    )

    assert removed == [realtime.TOPIC_ALERTS]
    assert subscriber.topics == {realtime.TOPIC_FLEET, f"host:{HOST_A}"}
    assert hub.publish(realtime.TOPIC_ALERTS, "alert.state", {}) == 0


# ------------------------------------------------------------------ subscriber queue


def test_enqueue_refuses_a_closed_subscriber() -> None:
    hub = RealtimeHub()
    subscriber, _ = _subscriber(hub, user_id=1)
    asyncio.run(_subscribe_fleet(hub, subscriber))
    hub.publish(realtime.TOPIC_FLEET, "host.status", {}, now=NOW)
    queued = subscriber.drain()
    assert len(queued) == 1

    subscriber.closed = True

    assert subscriber.enqueue(queued[0]) is False
    assert subscriber.queue.qsize() == 0


def test_discard_oldest_reports_nothing_to_drop_on_an_empty_queue() -> None:
    hub = RealtimeHub()
    subscriber, _ = _subscriber(hub, user_id=1)

    assert subscriber.discard_oldest() is False
    assert subscriber.dropped == 0
    assert subscriber.drain() == []


def test_drain_returns_envelopes_oldest_first_and_empties_the_queue() -> None:
    hub = RealtimeHub()
    subscriber, _ = _subscriber(hub, user_id=1)
    asyncio.run(_subscribe_fleet(hub, subscriber))
    for index in range(3):
        hub.publish(realtime.TOPIC_FLEET, "host.status", {"n": index}, now=NOW)

    drained = subscriber.drain()

    assert [envelope.data["n"] for envelope in drained] == [0, 1, 2]
    assert subscriber.queue.qsize() == 0
    assert subscriber.drain() == []


def test_is_subscribed_matches_the_topic_set() -> None:
    hub = RealtimeHub()
    subscriber, _ = _subscriber(hub, user_id=1)
    asyncio.run(_subscribe_fleet(hub, subscriber))

    assert subscriber.is_subscribed(realtime.TOPIC_FLEET) is True
    assert subscriber.is_subscribed(realtime.TOPIC_ALERTS) is False


def test_the_websocket_protocol_is_satisfied_by_a_recording_fake() -> None:
    assert isinstance(RecordingSocket(), WebSocketLike) is True
    assert isinstance(object(), WebSocketLike) is False


# ------------------------------------------------------------------------- closing


def test_close_user_closes_only_that_users_sockets() -> None:
    hub = RealtimeHub()
    first, first_socket = _subscriber(hub, user_id=1)
    second, second_socket = _subscriber(hub, user_id=1)
    other, other_socket = _subscriber(hub, user_id=2)
    asyncio.run(_subscribe_fleet(hub, other))

    closed = asyncio.run(hub.close_user(1))

    assert closed == 2
    assert first_socket.closed == [(CLOSE_NORMAL, "logout")]
    assert second_socket.closed == [(CLOSE_NORMAL, "logout")]
    assert first.closed is True
    assert second.closed is True
    assert other.closed is False
    assert other_socket.closed == []
    assert hub.stats()["connections"] == 1
    assert hub.publish(realtime.TOPIC_FLEET, "host.status", {}) == 1


def test_close_user_returns_zero_for_a_user_with_no_sockets() -> None:
    hub = RealtimeHub()
    _subscriber(hub, user_id=1)

    assert asyncio.run(hub.close_user(99)) == 0
    assert hub.stats()["connections"] == 1


def test_close_user_tolerates_a_socket_that_fails_to_close(
    caplog: pytest.LogCaptureFixture,
) -> None:
    hub = RealtimeHub()
    broken, broken_socket = _subscriber(hub, user_id=1, socket=RecordingSocket(fail_close=True))
    healthy, healthy_socket = _subscriber(hub, user_id=1)

    with caplog.at_level(logging.DEBUG, logger="app.services.realtime"):
        closed = asyncio.run(hub.close_user(1))

    assert closed == 2
    assert broken.closed is True
    assert healthy.closed is True
    assert broken_socket.closed == []
    assert healthy_socket.closed == [(CLOSE_NORMAL, "logout")]
    assert hub.stats()["connections"] == 0
    assert "CANARYVALUE" not in caplog.text


def test_close_all_closes_everything_with_the_service_restart_code() -> None:
    hub = RealtimeHub()
    first, first_socket = _subscriber(hub, user_id=1)
    second, second_socket = _subscriber(hub, user_id=2)

    closed = asyncio.run(hub.close_all())

    assert closed == 2
    assert first_socket.closed == [(CLOSE_SERVICE_RESTART, "backend_restart")]
    assert second_socket.closed == [(CLOSE_SERVICE_RESTART, "backend_restart")]
    assert first.closed is True
    assert second.closed is True
    assert hub.stats()["connections"] == 0


def test_close_all_on_an_empty_hub_closes_nothing() -> None:
    assert asyncio.run(RealtimeHub().close_all()) == 0


def test_close_all_skips_a_connection_that_is_already_closed() -> None:
    hub = RealtimeHub()
    already_closed, already_closed_socket = _subscriber(hub, user_id=1)
    live, live_socket = _subscriber(hub, user_id=2)
    already_closed.closed = True

    assert asyncio.run(hub.close_all()) == 1

    assert already_closed_socket.closed == []
    assert live_socket.closed == [(CLOSE_SERVICE_RESTART, "backend_restart")]
    assert live.closed is True
    assert hub.stats()["connections"] == 0


def test_closing_a_connection_twice_reports_it_once() -> None:
    hub = RealtimeHub()
    subscriber, socket = _subscriber(hub, user_id=1)

    assert asyncio.run(hub.close_user(1)) == 1
    assert asyncio.run(hub.close_user(1)) == 0
    assert socket.closed == [(CLOSE_NORMAL, "logout")]
    assert subscriber.closed is True


def test_a_closed_subscriber_still_registered_is_forgotten_without_reclosing() -> None:
    hub = RealtimeHub()
    subscriber, socket = _subscriber(hub, user_id=1)
    subscriber.closed = True

    assert asyncio.run(hub.close_user(1)) == 0
    assert socket.closed == []
    assert hub.stats()["connections"] == 0


# ------------------------------------------------------------------------ known ids


def test_unknown_host_ids_names_the_unmarked_hosts_in_topic_order_once_each() -> None:
    """The stream route resolves exactly the valid host topics the cache cannot answer."""
    hub = RealtimeHub()
    hub.mark_host_known(HOST_A)
    topics = [
        f"host:{HOST_B}",
        f"host:{HOST_A}",
        f"host:{HOST_B}",
        realtime.TOPIC_FLEET,
        realtime.TOPIC_ALERTS,
        "deploy:7",
        "host:not-a-ulid",
        f"host:{HOST_A.lower()}",
        "not-a-topic",
        f"host:{HOST_C}",
    ]

    assert hub.unknown_host_ids(topics) == [HOST_B, HOST_C]


def test_unknown_host_ids_answers_nothing_for_known_hosts_other_kinds_or_no_topics() -> None:
    hub = RealtimeHub()
    hub.mark_host_known(HOST_A)
    hub.mark_host_known(HOST_B)

    assert hub.unknown_host_ids([f"host:{HOST_A}", f"host:{HOST_B}"]) == []
    assert hub.unknown_host_ids([realtime.TOPIC_FLEET, realtime.TOPIC_ALERTS, "deploy:7"]) == []
    assert hub.unknown_host_ids([]) == []


def test_unknown_host_ids_follows_marks_and_forgets() -> None:
    hub = RealtimeHub()
    topic = f"host:{HOST_A}"

    assert hub.unknown_host_ids([topic]) == [HOST_A]
    hub.mark_host_known(HOST_A)
    assert hub.unknown_host_ids([topic]) == []
    hub.forget_host(HOST_A)
    assert hub.unknown_host_ids([topic]) == [HOST_A]


def test_mark_host_known_accepts_ulids_and_ignores_anything_else() -> None:
    hub = RealtimeHub()
    subscriber, _ = _subscriber(hub, user_id=1, role="operator")

    for malformed in ("", "not-a-ulid", "01arz3ndektsv4rrffq69g5fa1", f"{HOST_A}\n"):
        hub.mark_host_known(malformed)
        with pytest.raises(AppError):
            asyncio.run(hub.subscribe(subscriber, [f"host:{malformed}"]))

    hub.mark_host_known(HOST_A)
    assert asyncio.run(hub.subscribe(subscriber, [f"host:{HOST_A}"])) == [f"host:{HOST_A}"]


def test_forget_host_removes_it_from_the_cache() -> None:
    hub = RealtimeHub()
    subscriber, _ = _subscriber(hub, user_id=1, role="operator")
    hub.mark_host_known(HOST_A)
    asyncio.run(hub.subscribe(subscriber, [f"host:{HOST_A}"]))

    hub.forget_host(HOST_A)
    hub.forget_host(HOST_A)
    hub.forget_host("never-known")

    other, _ = _subscriber(hub, user_id=2, role="operator")
    with pytest.raises(AppError):
        asyncio.run(hub.subscribe(other, [f"host:{HOST_A}"]))
    assert subscriber.topics == {f"host:{HOST_A}"}


def test_the_known_host_cache_is_bounded_and_evicts_the_oldest_entry() -> None:
    hub = RealtimeHub()
    subscriber, _ = _subscriber(hub, user_id=1, role="operator")
    hosts = []
    for _ in range(realtime.MAX_KNOWN_HOSTS):
        host_id = new_ulid()
        hub.mark_host_known(host_id)
        hosts.append(host_id)
    newest = new_ulid()
    hub.mark_host_known(newest)

    with pytest.raises(AppError):
        asyncio.run(hub.subscribe(subscriber, [f"host:{hosts[0]}"]))
    assert asyncio.run(hub.subscribe(subscriber, [f"host:{hosts[-1]}"])) == [f"host:{hosts[-1]}"]
    assert asyncio.run(hub.subscribe(subscriber, [f"host:{newest}"])) == [f"host:{newest}"]


def test_marking_a_known_id_again_keeps_it_from_being_evicted() -> None:
    cache: OrderedDict[str, None] = OrderedDict()
    remember = realtime._remember
    remember(cache, "first", 2)
    remember(cache, "second", 2)
    remember(cache, "first", 2)
    remember(cache, "third", 2)

    assert list(cache) == ["first", "third"]


def test_mark_deployment_known_normalises_and_forget_deployment_drops_it() -> None:
    hub = RealtimeHub()
    hub.mark_deployment_known(7)
    hub.mark_deployment_known("8")
    hub.mark_deployment_known("0009")
    for malformed in (0, -1, 2**63, True, "abc", "", "1" * 40):
        hub.mark_deployment_known(cast("Any", malformed))

    known = hub._known_deployments
    assert list(known) == ["7", "8", "9"]
    hub.forget_deployment(8)
    hub.forget_deployment("7")
    hub.forget_deployment("not-a-number")
    assert list(known) == ["9"]


def test_the_known_deployment_cache_is_bounded() -> None:
    hub = RealtimeHub()
    for deployment_id in range(realtime.MAX_KNOWN_DEPLOYMENTS + 5):
        hub.mark_deployment_known(deployment_id + 1)

    known = hub._known_deployments
    assert len(known) == realtime.MAX_KNOWN_DEPLOYMENTS
    assert "1" not in known
    assert str(realtime.MAX_KNOWN_DEPLOYMENTS + 5) in known


# ----------------------------------------------------------------------------- stats


def test_stats_report_connections_queues_topics_and_drops() -> None:
    hub = RealtimeHub()
    assert hub.stats() == {
        "connections": 0,
        "subscribers_by_role": 0,
        "queued_envelopes": 0,
        "topics_total": 0,
        "dropped_total": 0,
    }
    first, _ = _subscriber(hub, user_id=1, role="viewer")
    second, _ = _subscriber(hub, user_id=2, role="operator")
    hub.mark_host_known(HOST_A)
    asyncio.run(subscribe_topics(hub, first, [realtime.TOPIC_FLEET, realtime.TOPIC_ALERTS]))
    asyncio.run(subscribe_topics(hub, second, [realtime.TOPIC_FLEET, f"host:{HOST_A}"]))
    hub.publish(realtime.TOPIC_FLEET, "host.status", {}, now=NOW)
    hub.publish(realtime.TOPIC_ALERTS, "alert.state", {}, now=NOW)
    hub.publish(f"host:{HOST_A}", "service.health", {}, now=NOW)

    stats = hub.stats()

    assert stats == {
        "connections": 2,
        "subscribers_by_role": 2,
        "queued_envelopes": 4,
        "topics_total": 3,
        "dropped_total": 0,
    }


def test_stats_count_an_unrecognised_role_in_connections_only() -> None:
    hub = RealtimeHub()
    hub.register(RecordingSocket(), 1, cast("Role", "superuser"), now=NOW)

    stats = hub.stats()

    assert stats["connections"] == 1
    assert stats["subscribers_by_role"] == 0


def test_an_unrecognised_role_reads_no_topic() -> None:
    hub = RealtimeHub()
    subscriber, _ = _subscriber(hub, user_id=1, role=cast("Role", "superuser"))

    assert asyncio.run(hub.subscribe(subscriber, [realtime.TOPIC_FLEET])) == []
    assert subscriber.topics == set()


def test_stats_count_dropped_envelopes() -> None:
    hub = RealtimeHub()
    subscriber, _ = _subscriber(hub, user_id=1)
    asyncio.run(_subscribe_fleet(hub, subscriber))
    for _ in range(MAX_QUEUE + 2):
        hub.publish(realtime.TOPIC_FLEET, "host.status", {}, now=NOW)

    stats = hub.stats()

    assert stats["dropped_total"] == 2
    assert stats["queued_envelopes"] == MAX_QUEUE


# ----------------------------------------------------------- module-level singletons


def test_module_publish_uses_the_current_hub() -> None:
    subscriber = realtime.hub.register(RecordingSocket(), 1, "viewer", now=NOW)
    asyncio.run(realtime.hub.subscribe(subscriber, [realtime.TOPIC_FLEET]))

    assert realtime.publish(realtime.TOPIC_FLEET, "host.status", {"host_id": HOST_A}) == 1
    assert subscriber.queue.qsize() == 1

    stale = realtime.hub
    realtime.reset_hub()

    assert realtime.hub is not stale
    assert realtime.publish(realtime.TOPIC_FLEET, "host.status", {}) == 0
    assert stale is not realtime.hub


def test_module_close_wrappers_act_on_the_current_hub() -> None:
    socket = RecordingSocket()
    subscriber = realtime.hub.register(socket, 4, "operator", now=NOW)

    assert asyncio.run(realtime.close_user(4)) == 1
    assert subscriber.closed is True
    assert socket.closed == [(CLOSE_NORMAL, "logout")]

    other_socket = RecordingSocket()
    realtime.hub.register(other_socket, 5, "viewer", now=NOW)

    assert asyncio.run(realtime.close_all()) == 1
    assert other_socket.closed == [(CLOSE_SERVICE_RESTART, "backend_restart")]


def test_reset_hub_clears_connections_and_known_ids() -> None:
    realtime.hub.mark_host_known(HOST_A)
    realtime.hub.register(RecordingSocket(), 1, "viewer", now=NOW)

    realtime.reset_hub()

    assert realtime.hub.stats()["connections"] == 0
    subscriber = realtime.hub.register(RecordingSocket(), 1, "viewer", now=NOW)
    with pytest.raises(AppError):
        asyncio.run(realtime.hub.subscribe(subscriber, [f"host:{HOST_A}"]))


# ------------------------------------------------------------------------- constants


def test_the_constants_match_the_plan() -> None:
    assert MAX_QUEUE == 1000
    assert MAX_TOPICS == 50
    assert realtime.TOPIC_FLEET == "fleet"
    assert realtime.TOPIC_ALERTS == "alerts"
    assert realtime.HOST_TOPIC_PREFIX == "host:"
    assert realtime.DEPLOY_TOPIC_PREFIX == "deploy:"
    assert realtime.LAGGED_TYPE == "stream.lagged"
    assert CLOSE_NORMAL == 1000
    assert CLOSE_SERVICE_RESTART == 1012
    assert realtime.SERVER_PING_INTERVAL_SECONDS == 25
    assert realtime.MAX_KNOWN_HOSTS == realtime.MAX_KNOWN_DEPLOYMENTS == 10_000


# ------------------------------------------------------------------ outbound bound


class _FakeSocket:
    """A socket that records the options set on it, or refuses every one of them."""

    def __init__(self, *, error: OSError | None = None) -> None:
        self.options: list[tuple[int, int, int]] = []
        self.error = error

    def setsockopt(self, level: int, option: int, value: int) -> None:
        """Record one option, or raise the error this socket was built to refuse."""
        if self.error is not None:
            raise self.error
        self.options.append((level, option, value))


class _FakeTransport:
    """The slice of an asyncio transport that hands back the connection's socket."""

    def __init__(self, sock: Any) -> None:
        self._sock = sock

    def get_extra_info(self, name: str) -> Any:
        """Answer the socket only, which is the one name the hub asks for."""
        assert name == "socket"
        return self._sock


class _FakeProtocol:
    """The slice of an ASGI server's websocket protocol that owns the transport."""

    def __init__(self, sock: Any) -> None:
        self.transport = _FakeTransport(sock)

    async def asgi_send(self, message: Mapping[str, Any]) -> None:
        """Stand in for the server's bound ASGI send callable."""
        del message


class _ServerBackedSocket(RecordingSocket):
    """A recording socket that also carries the ``send`` the ASGI server handed over.

    Starlette's ``WebSocket`` keeps the server's send callable on ``_send``; the hub
    reads the connection's socket through it, so a test that wants the hub to find a
    transport supplies one here.
    """

    def __init__(self, send: Any) -> None:
        super().__init__()
        self._send = send


def test_register_caps_the_outbound_buffer_of_the_connections_socket() -> None:
    hub = RealtimeHub()
    sock = _FakeSocket()
    ws = _ServerBackedSocket(_FakeProtocol(sock).asgi_send)

    hub.register(ws, 1, "viewer", now=NOW)

    assert sock.options == [
        (
            socket.SOL_SOCKET,
            socket.SO_SNDBUF,
            realtime.MAX_OUTBOUND_SOCKET_BUFFER_BYTES,
        )
    ]


def test_the_socket_is_found_through_the_exception_handlers_send_wrapper() -> None:
    """Starlette wraps the server's send in a closure; the cap still reaches the socket."""
    hub = RealtimeHub()
    sock = _FakeSocket()
    server_send = _FakeProtocol(sock).asgi_send

    def wrap_app_handling_exceptions(send: Any) -> Any:
        async def sender(message: Any) -> None:
            await send(message)

        return sender

    ws = _ServerBackedSocket(wrap_app_handling_exceptions(server_send))

    hub.register(ws, 1, "viewer", now=NOW)

    assert sock.options == [
        (socket.SOL_SOCKET, socket.SO_SNDBUF, realtime.MAX_OUTBOUND_SOCKET_BUFFER_BYTES)
    ]


def test_register_caps_nothing_when_the_connection_carries_no_asgi_send() -> None:
    """A socket the server hides leaves the stream serving, with no option to cap."""
    hub = RealtimeHub()
    subscriber, ws = _subscriber(hub, user_id=1)

    assert subscriber.ws is ws
    assert hub.stats()["connections"] == 1


def test_register_tolerates_a_transport_that_exposes_no_socket() -> None:
    hub = RealtimeHub()
    ws = _ServerBackedSocket(_FakeProtocol(None).asgi_send)

    subscriber = hub.register(ws, 1, "viewer", now=NOW)

    assert hub.stats()["connections"] == 1
    assert subscriber.ws is ws


def test_a_socket_that_refuses_the_option_leaves_the_connection_registered(
    caplog: pytest.LogCaptureFixture,
) -> None:
    hub = RealtimeHub()
    sock = _FakeSocket(error=OSError("operation not supported"))
    ws = _ServerBackedSocket(_FakeProtocol(sock).asgi_send)

    with caplog.at_level(logging.DEBUG, logger="app.services.realtime"):
        subscriber = hub.register(ws, 1, "viewer", now=NOW)

    assert subscriber.ws is ws
    assert hub.stats()["connections"] == 1
    assert "send buffer could not be capped" in caplog.text


def test_a_send_callable_that_cannot_be_inspected_leaves_the_connection_registered(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The lookup is guarded too: a server whose send cannot be read never fails a login."""

    class _Hostile:
        """A send callable whose every inspection raises, standing in for another server."""

        @property
        def __closure__(self) -> Any:
            raise RuntimeError("no closure here")

    hub = RealtimeHub()
    ws = _ServerBackedSocket(_Hostile())

    with caplog.at_level(logging.DEBUG, logger="app.services.realtime"):
        subscriber = hub.register(ws, 1, "viewer", now=NOW)

    assert subscriber.ws is ws
    assert hub.stats()["connections"] == 1
    assert "send buffer could not be capped" in caplog.text


# ------------------------------------------------------------------------ import check


_IMPORT_PROBE = """
import sys

import app.services.realtime as realtime

assert realtime.MAX_QUEUE == 1000
assert realtime.hub.stats()["connections"] == 0
forbidden = sorted(
    name
    for name in sys.modules
    if name in {"app.db", "app.influx", "app.api", "app.agent_hub"}
    or name.startswith(("app.db.", "app.influx.", "app.api.", "app.agent_hub."))
    or (name.startswith("app.services.") and name != "app.services.realtime")
)
print("forbidden:" + ",".join(forbidden))
"""


def test_the_module_imports_with_no_environment_and_pulls_in_no_store() -> None:
    backend = Path(__file__).resolve().parents[2]

    result = subprocess.run(  # noqa: S603 - the command is this interpreter and a literal probe
        [sys.executable, "-c", _IMPORT_PROBE],
        cwd=backend,
        env={},
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )

    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "forbidden:"
