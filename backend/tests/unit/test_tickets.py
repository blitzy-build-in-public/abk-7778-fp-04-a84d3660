"""Unit tests for the single-use WebSocket ticket store in ``app.security.tickets``.

The store is the whole of the browser socket handshake's credential check: the mint
enforces the surface's minimum role and the consume binds the ticket to the user, the
resource and the parameters the socket presents (plan 0.7.3), popping the ticket before
any comparison so a single presentation burns it whether or not it matches (plan 0.4.5).
Every test drives the injected clock explicitly; nothing waits on real time.
"""

from __future__ import annotations

import hashlib
import re
from datetime import UTC, datetime, timedelta

import pytest

from app.schemas.common import AppError, ErrorCode
from app.security.tickets import (
    MAX_TICKETS,
    RESOURCE_REQUIRED_ROLE,
    TICKET_TTL,
    TicketResource,
    TicketStore,
    params_digest,
)

NOW = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)


class _Clock:
    """A fixed, advanceable clock so expiry is exercised without sleeping."""

    def __init__(self, moment: datetime = NOW) -> None:
        self.moment = moment

    def __call__(self) -> datetime:
        return self.moment


def test_resource_required_role_maps_every_surface_to_its_minimum_role() -> None:
    expected = {
        TicketResource.stream: "viewer",
        TicketResource.logs: "operator",
        TicketResource.containers: "operator",
    }

    assert expected == RESOURCE_REQUIRED_ROLE
    assert set(RESOURCE_REQUIRED_ROLE) == set(TicketResource)


@pytest.mark.parametrize(
    ("role", "resource"),
    [
        pytest.param("viewer", TicketResource.stream, id="viewer-stream"),
        pytest.param("operator", TicketResource.stream, id="operator-stream"),
        pytest.param("operator", TicketResource.logs, id="operator-logs"),
        pytest.param("operator", TicketResource.containers, id="operator-containers"),
        pytest.param("admin", TicketResource.stream, id="admin-stream"),
        pytest.param("admin", TicketResource.logs, id="admin-logs"),
        pytest.param("admin", TicketResource.containers, id="admin-containers"),
    ],
)
async def test_mint_succeeds_when_the_role_meets_the_surface_requirement(
    role: str, resource: TicketResource
) -> None:
    clock = _Clock()
    store = TicketStore(clock=clock, max_tickets=MAX_TICKETS)

    ticket = await store.mint(7, resource, role=role)

    assert ticket.user_id == 7
    assert ticket.resource is resource
    assert ticket.expires_at == NOW + TICKET_TTL
    assert len(store) == 1


@pytest.mark.parametrize(
    ("role", "resource", "required"),
    [
        pytest.param("viewer", TicketResource.logs, "operator", id="viewer-logs"),
        pytest.param("viewer", TicketResource.containers, "operator", id="viewer-containers"),
        pytest.param("guest", TicketResource.stream, "viewer", id="unknown-role-stream"),
        pytest.param("guest", TicketResource.logs, "operator", id="unknown-role-logs"),
        pytest.param("guest", TicketResource.containers, "operator", id="unknown-role-containers"),
        pytest.param("", TicketResource.stream, "viewer", id="empty-role"),
        pytest.param("Admin", TicketResource.stream, "viewer", id="case-sensitive-role"),
        pytest.param("superuser", TicketResource.logs, "operator", id="invented-role"),
    ],
)
async def test_mint_refuses_a_role_below_the_surface_requirement(
    role: str, resource: TicketResource, required: str
) -> None:
    clock = _Clock()
    store = TicketStore(clock=clock)

    with pytest.raises(AppError) as excinfo:
        await store.mint(
            4242,
            resource,
            role=role,
            params={"host_id": "sensitive-host", "source_id": "sensitive-source"},
        )

    assert excinfo.value.code is ErrorCode.forbidden
    assert excinfo.value.status_code == 403
    assert resource.value in excinfo.value.message
    assert required in excinfo.value.message
    assert "sensitive" not in excinfo.value.message
    assert "4242" not in excinfo.value.message
    assert len(store) == 0


async def test_a_refused_mint_leaves_the_table_untouched() -> None:
    clock = _Clock()
    store = TicketStore(clock=clock, max_tickets=1)
    existing = await store.mint(7, TicketResource.stream, role="viewer")

    with pytest.raises(AppError) as excinfo:
        await store.mint(7, TicketResource.logs, role="viewer")

    assert existing.value not in excinfo.value.message
    assert len(store) == 1
    consumed = await store.consume(existing.value, user_id=7, resource=TicketResource.stream)
    assert consumed.value == existing.value


@pytest.mark.parametrize(
    ("left", "right"),
    [
        pytest.param({"a": "b&c=d"}, {"a": "b", "c": "d"}, id="ampersand-equals-in-value"),
        pytest.param({"a=b": "c"}, {"a": "b=c"}, id="equals-in-key"),
        pytest.param({"a": "1&b=2"}, {"a": "1", "b": "2"}, id="encoded-pair-in-value"),
    ],
)
def test_params_digest_separates_distinct_parameter_sets(
    left: dict[str, str], right: dict[str, str]
) -> None:
    assert params_digest(left) != params_digest(right)


def test_params_digest_is_independent_of_insertion_order() -> None:
    assert params_digest({"host_id": "h1", "source_id": "s1"}) == params_digest(
        {"source_id": "s1", "host_id": "h1"}
    )


def test_params_digest_hashes_the_canonical_json_pair_array() -> None:
    assert (
        params_digest({"source_id": "s1", "host_id": "h1"})
        == hashlib.sha256(b'[["host_id","h1"],["source_id","s1"]]').hexdigest()
    )
    assert params_digest({"host_id": "h1"}) == hashlib.sha256(b'[["host_id","h1"]]').hexdigest()
    assert params_digest(None) == hashlib.sha256(b"[]").hexdigest()


def test_params_digest_treats_none_and_an_empty_mapping_alike() -> None:
    assert params_digest(None) == params_digest({})


def test_params_digest_is_64_lowercase_hex_characters() -> None:
    digest = params_digest({"host_id": "h1"})

    assert len(digest) == 64
    assert re.fullmatch(r"[0-9a-f]{64}", digest) is not None


async def test_mint_then_consume_returns_the_same_ticket_once() -> None:
    clock = _Clock()
    store = TicketStore(clock=clock)
    minted = await store.mint(
        7,
        TicketResource.logs,
        role="operator",
        params={"host_id": "h1", "source_id": "s1"},
    )

    consumed = await store.consume(
        minted.value,
        user_id=7,
        resource=TicketResource.logs,
        params={"source_id": "s1", "host_id": "h1"},
    )

    assert consumed == minted
    assert consumed.expires_at == NOW + TICKET_TTL
    assert len(store) == 0


async def test_consume_with_different_params_is_forbidden_and_burns_the_ticket() -> None:
    clock = _Clock()
    store = TicketStore(clock=clock)
    minted = await store.mint(
        7,
        TicketResource.logs,
        role="operator",
        params={"host_id": "h1", "source_id": "s1"},
    )

    with pytest.raises(AppError) as excinfo:
        await store.consume(
            minted.value,
            user_id=7,
            resource=TicketResource.logs,
            params={"host_id": "h1", "source_id": "s2"},
        )

    assert excinfo.value.code is ErrorCode.forbidden
    assert excinfo.value.status_code == 4403
    assert minted.value not in excinfo.value.message
    assert "s2" not in excinfo.value.message
    assert len(store) == 0

    with pytest.raises(AppError) as replay:
        await store.consume(
            minted.value,
            user_id=7,
            resource=TicketResource.logs,
            params={"host_id": "h1", "source_id": "s1"},
        )

    assert replay.value.code is ErrorCode.unauthorized
    assert replay.value.status_code == 4401


async def test_consume_without_params_skips_the_parameter_comparison() -> None:
    clock = _Clock()
    store = TicketStore(clock=clock)
    minted = await store.mint(
        7,
        TicketResource.logs,
        role="operator",
        params={"host_id": "h1", "source_id": "s1"},
    )

    consumed = await store.consume(minted.value, user_id=7, resource=TicketResource.logs)

    assert consumed == minted


@pytest.mark.parametrize(
    ("user_id", "resource"),
    [
        pytest.param(8, TicketResource.stream, id="another-user"),
        pytest.param(7, TicketResource.containers, id="another-resource"),
    ],
)
async def test_consume_for_another_user_or_resource_is_forbidden(
    user_id: int, resource: TicketResource
) -> None:
    clock = _Clock()
    store = TicketStore(clock=clock)
    minted = await store.mint(7, TicketResource.stream, role="viewer")

    with pytest.raises(AppError) as excinfo:
        await store.consume(minted.value, user_id=user_id, resource=resource)

    assert excinfo.value.code is ErrorCode.forbidden
    assert excinfo.value.status_code == 4403
    assert minted.value not in excinfo.value.message
    assert len(store) == 0


async def test_consume_of_an_unknown_ticket_is_unauthorized() -> None:
    store = TicketStore(clock=_Clock())

    with pytest.raises(AppError) as excinfo:
        await store.consume("never-minted", user_id=7, resource=TicketResource.stream)

    assert excinfo.value.code is ErrorCode.unauthorized
    assert excinfo.value.status_code == 4401
    assert "never-minted" not in excinfo.value.message


async def test_consume_of_an_expired_ticket_is_unauthorized() -> None:
    clock = _Clock()
    store = TicketStore(clock=clock)
    minted = await store.mint(7, TicketResource.stream, role="viewer")

    clock.moment = NOW + TICKET_TTL

    with pytest.raises(AppError) as excinfo:
        await store.consume(minted.value, user_id=7, resource=TicketResource.stream)

    assert excinfo.value.code is ErrorCode.unauthorized
    assert excinfo.value.status_code == 4401
    assert len(store) == 0


async def test_consuming_a_ticket_twice_is_unauthorized() -> None:
    clock = _Clock()
    store = TicketStore(clock=clock)
    minted = await store.mint(7, TicketResource.stream, role="viewer")
    await store.consume(minted.value, user_id=7, resource=TicketResource.stream)

    with pytest.raises(AppError) as excinfo:
        await store.consume(minted.value, user_id=7, resource=TicketResource.stream)

    assert excinfo.value.code is ErrorCode.unauthorized
    assert excinfo.value.status_code == 4401


async def test_consume_of_a_spent_ticket_after_a_wrong_user_attempt_is_unauthorized() -> None:
    clock = _Clock()
    store = TicketStore(clock=clock)
    minted = await store.mint(7, TicketResource.stream, role="viewer")

    with pytest.raises(AppError) as wrong_user:
        await store.consume(minted.value, user_id=8, resource=TicketResource.stream)
    assert wrong_user.value.status_code == 4403

    with pytest.raises(AppError) as replay:
        await store.consume(minted.value, user_id=7, resource=TicketResource.stream)
    assert replay.value.code is ErrorCode.unauthorized


async def test_a_session_ticket_carries_its_session_id() -> None:
    clock = _Clock()
    store = TicketStore(clock=clock)
    minted = await store.mint(
        7,
        TicketResource.stream,
        role="operator",
        session_id="01J00000000000000000000000",
    )

    consumed = await store.consume(minted.value, user_id=7, resource=TicketResource.stream)

    assert consumed.session_id == "01J00000000000000000000000"
    assert minted.session_id == "01J00000000000000000000000"


async def test_revoke_for_session_drops_only_that_sessions_tickets() -> None:
    clock = _Clock()
    store = TicketStore(clock=clock)
    first = await store.mint(7, TicketResource.stream, role="operator", session_id="session-a")
    second = await store.mint(7, TicketResource.stream, role="operator", session_id="session-a")
    other = await store.mint(7, TicketResource.stream, role="operator", session_id="session-b")
    plain = await store.mint(7, TicketResource.stream, role="viewer")

    removed = await store.revoke_for_session("session-a")

    assert removed == 2
    assert len(store) == 2
    for value in (first.value, second.value):
        with pytest.raises(AppError) as excinfo:
            await store.consume(value, user_id=7, resource=TicketResource.stream)
        assert excinfo.value.code is ErrorCode.unauthorized
    assert (
        await store.consume(other.value, user_id=7, resource=TicketResource.stream)
    ).value == other.value
    assert (
        await store.consume(plain.value, user_id=7, resource=TicketResource.stream)
    ).value == plain.value


async def test_revoke_for_user_drops_only_that_users_tickets() -> None:
    clock = _Clock()
    store = TicketStore(clock=clock)
    first = await store.mint(7, TicketResource.stream, role="viewer")
    second = await store.mint(7, TicketResource.stream, role="viewer")
    other = await store.mint(8, TicketResource.stream, role="viewer")

    removed = await store.revoke_for_user(7)

    assert removed == 2
    assert len(store) == 1
    for value in (first.value, second.value):
        with pytest.raises(AppError) as excinfo:
            await store.consume(value, user_id=7, resource=TicketResource.stream)
        assert excinfo.value.code is ErrorCode.unauthorized
    assert (
        await store.consume(other.value, user_id=8, resource=TicketResource.stream)
    ).value == other.value


async def test_purge_expired_removes_only_expired_tickets_and_is_idempotent() -> None:
    clock = _Clock()
    store = TicketStore(clock=clock)
    short = await store.mint(7, TicketResource.stream, role="viewer", ttl=timedelta(seconds=10))
    long = await store.mint(7, TicketResource.stream, role="viewer", ttl=timedelta(seconds=120))

    clock.moment = NOW + timedelta(seconds=10)

    assert await store.purge_expired() == 1
    assert await store.purge_expired() == 0
    assert len(store) == 1
    with pytest.raises(AppError) as excinfo:
        await store.consume(short.value, user_id=7, resource=TicketResource.stream)
    assert excinfo.value.code is ErrorCode.unauthorized
    assert (
        await store.consume(long.value, user_id=7, resource=TicketResource.stream)
    ).value == long.value


async def test_mint_at_the_cap_evicts_the_soonest_to_expire_ticket() -> None:
    clock = _Clock()
    store = TicketStore(clock=clock, max_tickets=2)
    soonest = await store.mint(7, TicketResource.stream, role="viewer", ttl=timedelta(seconds=10))
    middle = await store.mint(7, TicketResource.stream, role="viewer", ttl=timedelta(seconds=60))
    latest = await store.mint(7, TicketResource.stream, role="viewer", ttl=timedelta(seconds=120))

    assert len(store) == 2
    with pytest.raises(AppError) as excinfo:
        await store.consume(soonest.value, user_id=7, resource=TicketResource.stream)
    assert excinfo.value.code is ErrorCode.unauthorized
    assert (
        await store.consume(middle.value, user_id=7, resource=TicketResource.stream)
    ).value == middle.value
    assert (
        await store.consume(latest.value, user_id=7, resource=TicketResource.stream)
    ).value == latest.value


async def test_mint_at_the_cap_reclaims_expired_slots_before_evicting_live_tickets() -> None:
    clock = _Clock()
    store = TicketStore(clock=clock, max_tickets=2)
    expired = await store.mint(7, TicketResource.stream, role="viewer", ttl=timedelta(seconds=10))
    live = await store.mint(7, TicketResource.stream, role="viewer", ttl=timedelta(seconds=120))

    clock.moment = NOW + timedelta(seconds=30)
    replacement = await store.mint(7, TicketResource.stream, role="viewer")

    assert len(store) == 2
    with pytest.raises(AppError) as excinfo:
        await store.consume(expired.value, user_id=7, resource=TicketResource.stream)
    assert excinfo.value.code is ErrorCode.unauthorized
    assert (
        await store.consume(live.value, user_id=7, resource=TicketResource.stream)
    ).value == live.value
    assert (
        await store.consume(replacement.value, user_id=7, resource=TicketResource.stream)
    ).value == replacement.value


@pytest.mark.parametrize("max_tickets", [0, -1, -100])
def test_a_cap_below_one_is_refused(max_tickets: int) -> None:
    with pytest.raises(ValueError, match="max_tickets"):
        TicketStore(max_tickets=max_tickets)


async def test_reset_empties_the_store_and_installs_a_fresh_lock() -> None:
    clock = _Clock()
    store = TicketStore(clock=clock)
    minted = await store.mint(7, TicketResource.stream, role="viewer")
    assert len(store) == 1

    store.reset()

    assert len(store) == 0
    with pytest.raises(AppError) as excinfo:
        await store.consume(minted.value, user_id=7, resource=TicketResource.stream)
    assert excinfo.value.code is ErrorCode.unauthorized
    fresh = await store.mint(7, TicketResource.stream, role="viewer")
    assert fresh.value != minted.value
    assert len(store) == 1


async def test_a_naive_datetime_is_refused() -> None:
    store = TicketStore(clock=_Clock())

    with pytest.raises(ValueError, match="timezone-aware"):
        await store.mint(
            7,
            TicketResource.stream,
            role="viewer",
            now=datetime(2026, 5, 4, 10, 15, 30),  # the naive input under test
        )
