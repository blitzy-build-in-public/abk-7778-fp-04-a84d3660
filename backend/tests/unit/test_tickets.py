"""Unit tests for the single-use WebSocket ticket store in ``app.security.tickets``.

The store is the whole of the browser socket handshake's credential check: the mint
enforces the surface's minimum role and the consume binds the ticket to the user, the
resource and the parameters the socket presents (plan 0.7.3), popping the ticket before
any comparison so a single presentation burns it whether or not it matches (plan 0.4.5).
Expiry is exercised through an injected clock and nothing waits on real time.
"""

from __future__ import annotations

import asyncio
import hashlib
import re
from dataclasses import FrozenInstanceError
from datetime import UTC, datetime, timedelta

import pytest

from app.schemas.common import AppError, ErrorCode
from app.security import tickets as tickets_module
from app.security.tickets import (
    MAX_TICKETS,
    RESOURCE_REQUIRED_ROLE,
    TICKET_TTL,
    Ticket,
    TicketResource,
    TicketStore,
    params_digest,
    reset_tickets,
    tickets,
)

NOW = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)

# What a container-log socket presents: the host it belongs to and the container it follows.
_CONTAINER_PARAMS = {"host_id": "h1", "container_id": "c1"}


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


def test_ticket_resource_members_are_the_wire_spellings() -> None:
    assert [resource.value for resource in TicketResource] == ["stream", "logs", "containers"]


def test_a_ticket_is_frozen() -> None:
    ticket = Ticket(
        value="test-ticket-value-not-a-real-one",
        user_id=7,
        resource=TicketResource.stream,
        params_digest=params_digest(None),
        expires_at=NOW + TICKET_TTL,
    )

    with pytest.raises(FrozenInstanceError):
        ticket.user_id = 8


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


async def test_two_mints_for_the_same_user_and_resource_get_distinct_values() -> None:
    store = TicketStore(clock=_Clock())

    first = await store.mint(7, TicketResource.stream, role="viewer")
    second = await store.mint(7, TicketResource.stream, role="viewer")

    assert first.value != second.value
    assert len(store) == 2


async def test_a_minted_value_carries_no_identifier_in_cleartext() -> None:
    store = TicketStore(clock=_Clock())
    minted = await store.mint(
        987654321,
        TicketResource.containers,
        role="operator",
        params={
            "host_id": "01JQ8Z6T9K4M2X5V7B1C3D5E7F",
            "container_id": "01JQ8Z6T9K4M2X5V7B1C3D5E7G",
        },
        session_id="01JQ8Z6T9K4M2X5V7B1C3D5E7H",
    )

    assert re.fullmatch(r"[A-Za-z0-9_-]{32,}", minted.value) is not None
    assert "987654321" not in minted.value
    assert "01JQ8Z6T9K4M2X5V7B1C3D5E7F" not in minted.value
    assert "01JQ8Z6T9K4M2X5V7B1C3D5E7G" not in minted.value
    assert "01JQ8Z6T9K4M2X5V7B1C3D5E7H" not in minted.value


async def test_mint_without_a_session_id_carries_none() -> None:
    store = TicketStore(clock=_Clock())

    minted = await store.mint(7, TicketResource.stream, role="viewer")

    assert minted.session_id is None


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


@pytest.mark.parametrize(
    "presented",
    [
        pytest.param({"host_id": "h2", "source_id": "s1"}, id="other-host"),
        pytest.param({"host_id": "h1", "source_id": "s2"}, id="other-source"),
        pytest.param({"host_id": "h2", "source_id": "s2"}, id="other-host-and-source"),
        pytest.param({"host_id": "h1"}, id="missing-source"),
        pytest.param({"host_id": "h1", "source_id": "s1", "level": "error"}, id="extra-parameter"),
        pytest.param({}, id="no-parameters"),
    ],
)
async def test_consume_with_different_params_is_forbidden_and_burns_the_ticket(
    presented: dict[str, str],
) -> None:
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
            params=presented,
        )

    assert excinfo.value.code is ErrorCode.forbidden
    assert excinfo.value.status_code == 4403
    assert minted.value not in excinfo.value.message
    for value in presented.values():
        assert value not in excinfo.value.message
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


@pytest.mark.parametrize(
    "presented",
    [
        pytest.param({"host_id": "h2", "container_id": "c1"}, id="other-host"),
        pytest.param({"host_id": "h1", "container_id": "c2"}, id="other-container"),
        pytest.param({"host_id": "h1", "source_id": "c1"}, id="log-tail-parameters"),
    ],
)
async def test_a_containers_ticket_is_bound_to_its_host_and_container(
    presented: dict[str, str],
) -> None:
    store = TicketStore(clock=_Clock())
    minted = await store.mint(
        7, TicketResource.containers, role="operator", params=_CONTAINER_PARAMS
    )

    with pytest.raises(AppError) as excinfo:
        await store.consume(
            minted.value,
            user_id=7,
            resource=TicketResource.containers,
            params=presented,
        )

    assert excinfo.value.code is ErrorCode.forbidden
    assert excinfo.value.status_code == 4403
    assert minted.value not in excinfo.value.message
    assert len(store) == 0


async def test_a_containers_ticket_consumes_with_its_own_host_and_container() -> None:
    store = TicketStore(clock=_Clock())
    minted = await store.mint(
        7, TicketResource.containers, role="operator", params=_CONTAINER_PARAMS
    )

    consumed = await store.consume(
        minted.value,
        user_id=7,
        resource=TicketResource.containers,
        params={"container_id": "c1", "host_id": "h1"},
    )

    assert consumed == minted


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

    with pytest.raises(AppError) as replay:
        await store.consume(minted.value, user_id=7, resource=TicketResource.stream)
    assert replay.value.code is ErrorCode.unauthorized
    assert replay.value.status_code == 4401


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

    with pytest.raises(AppError) as retry:
        await store.consume(minted.value, user_id=7, resource=TicketResource.stream)

    assert retry.value.code is ErrorCode.unauthorized
    assert retry.value.status_code == 4401


async def test_expiry_is_judged_against_the_moment_passed_in() -> None:
    store = TicketStore(clock=_Clock())
    minted = await store.mint(7, TicketResource.stream, role="viewer")

    with pytest.raises(AppError) as excinfo:
        await store.consume(
            minted.value,
            user_id=7,
            resource=TicketResource.stream,
            now=NOW + TICKET_TTL,
        )

    assert excinfo.value.code is ErrorCode.unauthorized
    assert excinfo.value.status_code == 4401


async def test_consuming_a_ticket_twice_is_unauthorized() -> None:
    clock = _Clock()
    store = TicketStore(clock=clock)
    minted = await store.mint(7, TicketResource.stream, role="viewer")
    await store.consume(minted.value, user_id=7, resource=TicketResource.stream)

    with pytest.raises(AppError) as excinfo:
        await store.consume(minted.value, user_id=7, resource=TicketResource.stream)

    assert excinfo.value.code is ErrorCode.unauthorized
    assert excinfo.value.status_code == 4401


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
        assert excinfo.value.status_code == 4401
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
        assert excinfo.value.status_code == 4401
    assert (
        await store.consume(other.value, user_id=8, resource=TicketResource.stream)
    ).value == other.value


async def test_revoking_an_unknown_user_or_session_removes_nothing() -> None:
    store = TicketStore(clock=_Clock())
    minted = await store.mint(7, TicketResource.stream, role="operator", session_id="session-a")

    assert await store.revoke_for_user(999_999) == 0
    assert await store.revoke_for_session("session-that-was-never-minted") == 0
    assert len(store) == 1
    assert (
        await store.consume(minted.value, user_id=7, resource=TicketResource.stream)
    ).value == minted.value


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
    assert excinfo.value.status_code == 4401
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
    assert excinfo.value.status_code == 4401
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
    assert excinfo.value.status_code == 4401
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
    assert excinfo.value.status_code == 4401
    fresh = await store.mint(7, TicketResource.stream, role="viewer")
    assert fresh.value != minted.value
    assert len(store) == 1


async def test_fifty_concurrent_mints_all_succeed_with_distinct_values() -> None:
    store = TicketStore(clock=_Clock())
    user_ids = list(range(1, 51))

    minted = await asyncio.gather(
        *(store.mint(user_id, TicketResource.stream, role="viewer") for user_id in user_ids)
    )

    assert len(store) == 50
    assert [ticket.user_id for ticket in minted] == user_ids
    assert len({ticket.value for ticket in minted}) == 50

    consumed = await asyncio.gather(
        *(
            store.consume(ticket.value, user_id=ticket.user_id, resource=TicketResource.stream)
            for ticket in minted
        )
    )

    assert [ticket.value for ticket in consumed] == [ticket.value for ticket in minted]
    assert len(store) == 0


async def test_reset_tickets_empties_the_module_singleton() -> None:
    minted = await tickets.mint(7, TicketResource.stream, role="viewer")

    assert (
        await tickets.consume(minted.value, user_id=7, resource=TicketResource.stream)
    ) == minted

    stale = await tickets.mint(7, TicketResource.stream, role="viewer")
    assert len(tickets) == 1

    reset_tickets()

    assert len(tickets) == 0
    with pytest.raises(AppError) as excinfo:
        await tickets.consume(stale.value, user_id=7, resource=TicketResource.stream)
    assert excinfo.value.code is ErrorCode.unauthorized
    assert excinfo.value.status_code == 4401


class _ScriptedTokens:
    """A ``secrets`` stand-in handing out scripted values, so a collision is reachable."""

    def __init__(self, values: list[str]) -> None:
        self._values = iter(values)

    def token_urlsafe(self, _nbytes: int) -> str:
        return next(self._values)


async def test_a_colliding_value_rerolls_instead_of_overwriting_a_live_ticket(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store = TicketStore(clock=_Clock())
    live = await store.mint(7, TicketResource.stream, role="viewer")
    fresh_value = "test-fresh-ticket-value-not-a-real-one"
    # The entropy source is the one collaborator whose output decides the table key, so it
    # is scripted here: the second mint draws the live ticket's value twice before a fresh
    # one, which is the collision the re-roll loop exists to survive.
    monkeypatch.setattr(
        tickets_module, "secrets", _ScriptedTokens([live.value, live.value, fresh_value])
    )

    fresh = await store.mint(8, TicketResource.stream, role="viewer")

    assert fresh.value == fresh_value
    assert len(store) == 2
    assert (
        await store.consume(live.value, user_id=7, resource=TicketResource.stream)
    ).value == live.value
    assert (
        await store.consume(fresh.value, user_id=8, resource=TicketResource.stream)
    ).value == fresh_value


async def test_a_naive_datetime_is_refused() -> None:
    store = TicketStore(clock=_Clock())

    with pytest.raises(ValueError, match="timezone-aware"):
        await store.mint(
            7,
            TicketResource.stream,
            role="viewer",
            now=datetime(2026, 5, 4, 10, 15, 30),  # the naive input under test
        )
