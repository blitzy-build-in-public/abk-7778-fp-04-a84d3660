"""Unit tests for the in-process token bucket limiter in ``app.security.ratelimit``.

Three contracts are pinned here. The seven ``(limit, window)`` tuples and the 10,000-bucket
cap are the numbers the API publishes, so they are asserted literally. A refused call must
surface as an ``AppError`` with ``ErrorCode.rate_limited``, status ``429``, a whole-second
``retry_after`` of at least one, and a message that names the limit but never the key. And
eviction — the work the unauthenticated, per-IP login route exposes to a spray of distinct
keys — must bound the table to the cap, drop a batch of a tenth of it per crossing in one
pass, prefer refilled buckets as victims, and never evict the key being checked.

Around those three: the allowance boundary is exercised at both ends (one token and a
hundred), a refusal is shown to stay a refusal on later calls, time spent away is shown to
bank no more than the ceiling, a window change is shown not to refund spent tokens, the
published 10,000-bucket cap is crossed the way a spray of unknown keys crosses it, and the
limits that publish the same numbers are shown to be separate declarations.

Every test drives an injected clock instead of sleeping, so no assertion waits on wall
time.
"""

from __future__ import annotations

import asyncio
from datetime import timedelta

import pytest

from app.api.deps import (
    AGENT_LOGS_LIMIT,
    AGENT_REPORTS_LIMIT,
    HOST_ACTION_LIMIT,
    SEARCH_LIMIT,
    TERMINAL_CREATE_LIMIT,
    rate_limit_key,
)
from app.schemas.common import AppError, ErrorCode
from app.security.ratelimit import (
    HOST_ACTIONS_PER_USER,
    LOGIN_PER_IP,
    LOGS_BATCHES_PER_HOST,
    MAX_BUCKETS,
    REPORTS_PER_HOST,
    SEARCH_PER_USER,
    TERMINAL_SESSIONS_PER_USER,
    TICKETS_PER_USER,
    Limiter,
    reset_limiter,
)
from app.security.ratelimit import limiter as process_limiter

PUBLISHED_LIMITS = [
    pytest.param(LOGIN_PER_IP, (5, timedelta(minutes=1)), id="login-per-ip"),
    pytest.param(REPORTS_PER_HOST, (10, timedelta(minutes=1)), id="reports-per-host"),
    pytest.param(LOGS_BATCHES_PER_HOST, (60, timedelta(minutes=1)), id="log-batches-per-host"),
    pytest.param(HOST_ACTIONS_PER_USER, (30, timedelta(minutes=1)), id="host-actions-per-user"),
    pytest.param(
        TERMINAL_SESSIONS_PER_USER,
        (10, timedelta(minutes=1)),
        id="terminal-sessions-per-user",
    ),
    pytest.param(SEARCH_PER_USER, (60, timedelta(minutes=1)), id="search-per-user"),
    pytest.param(TICKETS_PER_USER, (60, timedelta(minutes=1)), id="tickets-per-user"),
]


class FakeClock:
    """A monotonic clock the test advances by hand."""

    def __init__(self, now: float = 0.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def _reject(limiter: Limiter, key: str, limit: int, window: timedelta) -> AppError:
    """Call ``check`` expecting the refusal, and return the raised error.

    Every refusal in this module goes through here, so the parts of the contract that hold
    for all of them — the code, the 429 and a whole-second wait of at least one — are
    asserted in this one place, and the message is checked never to carry the key.
    """
    with pytest.raises(AppError) as excinfo:
        limiter.check(key, limit, window)
    error = excinfo.value
    assert error.code is ErrorCode.rate_limited
    assert error.status_code == 429
    assert isinstance(error.details["retry_after"], int)
    assert error.details["retry_after"] >= 1
    assert key not in error.message
    return error


@pytest.mark.parametrize(("published", "expected"), PUBLISHED_LIMITS)
def test_published_limit_equals_the_contract_tuple(
    published: tuple[int, timedelta], expected: tuple[int, timedelta]
) -> None:
    assert published == expected


def test_bucket_cap_is_ten_thousand_keys() -> None:
    assert MAX_BUCKETS == 10_000


def test_the_two_ten_per_minute_limits_are_separate_declarations() -> None:
    # Agent ingest and terminal session creation publish the same number today. They are
    # two bindings, neither an alias of the other, so retuning one cannot move the other.
    assert REPORTS_PER_HOST[0] == TERMINAL_SESSIONS_PER_USER[0] == 10
    assert REPORTS_PER_HOST is not TERMINAL_SESSIONS_PER_USER


def test_the_sixty_per_minute_user_limits_are_separate_declarations() -> None:
    # Log search and ticket minting publish the same number and window today. They are two
    # bindings, neither an alias of the other, so retuning one cannot move the other.
    assert TICKETS_PER_USER == SEARCH_PER_USER == (60, timedelta(minutes=1))
    assert TICKETS_PER_USER is not SEARCH_PER_USER


@pytest.mark.parametrize(("published", "expected"), PUBLISHED_LIMITS)
def test_burst_of_the_limit_passes_and_the_next_call_is_rate_limited(
    published: tuple[int, timedelta], expected: tuple[int, timedelta]
) -> None:
    limit, window = expected
    key = "203.0.113.7"
    limiter = Limiter(clock=FakeClock())

    for _ in range(limit):
        limiter.check(key, *published)

    error = _reject(limiter, key, *published)

    # The message carries the limit and the window, and _reject has checked it carries
    # no part of the key (a key may be an IP address or a host id).
    assert error.message.startswith("rate limit exceeded:")
    assert f"{limit} requests per {window.total_seconds():g}s" in error.message


@pytest.mark.parametrize(
    ("limit", "window", "retry_after"),
    [
        pytest.param(1, timedelta(minutes=1), 60, id="one-token-allowance"),
        pytest.param(100, timedelta(minutes=1), 1, id="hundred-token-allowance"),
        pytest.param(100, timedelta(seconds=100), 1, id="hundred-tokens-one-per-second"),
    ],
)
def test_the_allowance_boundary_holds_at_both_ends(
    limit: int, window: timedelta, retry_after: int
) -> None:
    limiter = Limiter(clock=FakeClock())
    key = "198.51.100.31"

    for _ in range(limit):
        limiter.check(key, limit, window)

    error = _reject(limiter, key, limit, window)

    # One more token is one refill interval away — window / limit, rounded up — so a
    # bucket of one token waits the whole window and a bucket of a hundred waits a tick.
    assert error.details["retry_after"] == retry_after
    assert limiter.retry_after_seconds(key) == retry_after


def test_a_refusal_stays_a_refusal_on_every_later_call() -> None:
    limiter = Limiter(clock=FakeClock())
    key = "198.51.100.32"
    for _ in range(LOGIN_PER_IP[0]):
        limiter.check(key, *LOGIN_PER_IP)

    # Refusals six through thirteen all raise: a rejection spends nothing and no token
    # has refilled, so a later call cannot slip past the allowance that just refused one.
    for _ in range(8):
        error = _reject(limiter, key, *LOGIN_PER_IP)
        assert error.details["retry_after"] == 12


def test_rejection_message_renders_the_limit_and_never_the_key() -> None:
    key = "203.0.113.7"
    limiter = Limiter(clock=FakeClock())
    for _ in range(LOGIN_PER_IP[0]):
        limiter.check(key, *LOGIN_PER_IP)

    error = _reject(limiter, key, *LOGIN_PER_IP)

    assert "5 requests per 60s" in error.message
    # Five tokens at one per 12s: the next one is 12 whole seconds away.
    assert error.details == {"retry_after": 12}
    assert key not in repr(error.details)


def test_sub_second_wait_still_reports_a_whole_second_and_formats_the_window() -> None:
    limiter = Limiter(clock=FakeClock())
    key = "203.0.113.8"
    window = timedelta(seconds=1.5)
    for _ in range(3):
        limiter.check(key, 3, window)

    error = _reject(limiter, key, 3, window)

    assert "3 requests per 1.5s" in error.message
    # Half a second of wait is still reported as one second, never zero.
    assert error.details["retry_after"] == 1
    assert limiter.retry_after_seconds(key) == 1


@pytest.mark.parametrize(("published", "expected"), PUBLISHED_LIMITS)
def test_a_full_window_restores_the_whole_allowance(
    published: tuple[int, timedelta], expected: tuple[int, timedelta]
) -> None:
    limit, window = expected
    clock = FakeClock()
    limiter = Limiter(clock=clock)
    key = "198.51.100.20"
    for _ in range(limit):
        limiter.check(key, *published)
    _reject(limiter, key, *published)

    clock.advance(window.total_seconds())

    for _ in range(limit):
        limiter.check(key, *published)
    _reject(limiter, key, *published)


def test_an_hour_away_banks_no_more_than_the_ceiling() -> None:
    clock = FakeClock()
    limiter = Limiter(clock=clock)
    key = "198.51.100.33"
    for _ in range(LOGIN_PER_IP[0]):
        limiter.check(key, *LOGIN_PER_IP)
    _reject(limiter, key, *LOGIN_PER_IP)

    clock.advance(3600.0)

    # A bucket stops refilling at its ceiling, so an hour away buys the five calls a
    # fresh key gets — not sixty minutes' worth of allowance piled up behind the refusal.
    assert limiter.retry_after_seconds(key) == 0
    for _ in range(LOGIN_PER_IP[0]):
        limiter.check(key, *LOGIN_PER_IP)
    _reject(limiter, key, *LOGIN_PER_IP)


def test_retry_after_seconds_is_zero_for_an_unknown_key_and_creates_no_bucket() -> None:
    limiter = Limiter(clock=FakeClock())

    assert limiter.retry_after_seconds("never-seen") == 0
    assert limiter.size() == 0


def test_retry_after_seconds_reads_without_spending_and_decays_with_the_clock() -> None:
    clock = FakeClock()
    limiter = Limiter(clock=clock)
    key = "203.0.113.9"
    for _ in range(LOGIN_PER_IP[0]):
        limiter.check(key, *LOGIN_PER_IP)
    error = _reject(limiter, key, *LOGIN_PER_IP)
    wait = error.details["retry_after"]
    assert wait == 12

    # Read-only: asking twice returns the same answer and spends no token.
    assert limiter.retry_after_seconds(key) == wait
    assert limiter.retry_after_seconds(key) == wait
    _reject(limiter, key, *LOGIN_PER_IP)

    clock.advance(4.0)
    assert limiter.retry_after_seconds(key) == 8

    clock.advance(9.0)
    assert limiter.retry_after_seconds(key) == 0
    limiter.check(key, *LOGIN_PER_IP)


def test_keys_hold_independent_allowances_even_with_different_limits() -> None:
    limiter = Limiter(clock=FakeClock())
    login_key = "203.0.113.10"
    host_key = "host-7f3a"

    for _ in range(LOGIN_PER_IP[0]):
        limiter.check(login_key, *LOGIN_PER_IP)
    _reject(limiter, login_key, *LOGIN_PER_IP)
    assert limiter.size() == 1

    for _ in range(REPORTS_PER_HOST[0]):
        limiter.check(host_key, *REPORTS_PER_HOST)
    _reject(limiter, host_key, *REPORTS_PER_HOST)
    assert limiter.size() == 2

    assert limiter.retry_after_seconds(login_key) == 12
    assert limiter.retry_after_seconds(host_key) == 6


def test_a_wider_window_is_not_a_fresh_allowance_for_a_key_already_spent() -> None:
    limiter = Limiter(clock=FakeClock())
    key = "198.51.100.34"
    for _ in range(LOGIN_PER_IP[0]):
        limiter.check(key, *LOGIN_PER_IP)

    wider = (5, timedelta(minutes=10))
    error = _reject(limiter, key, *wider)

    # The bucket belongs to the key, not to the window: the five tokens spent under the
    # one-minute window are not refunded by asking under a ten-minute one, and the wait
    # reported is the one that window implies — five per ten minutes is one per 120s.
    assert error.details["retry_after"] == 120
    assert limiter.retry_after_seconds(key) == 120
    assert limiter.size() == 1


def test_rate_limit_key_separates_each_published_limit_of_one_principal() -> None:
    host_id = "01JQ8Z6T9K4M2X5V7B1C3D5E7F"
    reports = rate_limit_key("host", host_id, *AGENT_REPORTS_LIMIT)
    logs = rate_limit_key("host", host_id, *AGENT_LOGS_LIMIT)

    # The same principal and limit always produce the same bucket key, carrying the
    # principal kind, the principal, the limit and the whole window seconds.
    assert reports == rate_limit_key("host", host_id, *AGENT_REPORTS_LIMIT)
    assert reports == f"host:{host_id}:10:60"
    # The other published limit of that principal lands in its own bucket.
    assert logs == f"host:{host_id}:60:60"
    assert reports != logs

    user_id = 42
    user_keys = {
        rate_limit_key("user", user_id, *limit)
        for limit in (HOST_ACTION_LIMIT, TERMINAL_CREATE_LIMIT, SEARCH_LIMIT)
    }
    assert len(user_keys) == 3
    # The principal kind is part of the key, so an IP and a host id that read alike
    # never share a bucket.
    assert rate_limit_key("ip", host_id, *LOGIN_PER_IP) != rate_limit_key(
        "host", host_id, *LOGIN_PER_IP
    )


def test_a_hosts_reports_and_log_batches_spend_two_independent_buckets() -> None:
    limiter = Limiter(clock=FakeClock())
    host_id = "01JQ8Z6T9K4M2X5V7B1C3D5E7F"
    reports = rate_limit_key("host", host_id, *AGENT_REPORTS_LIMIT)
    logs = rate_limit_key("host", host_id, *AGENT_LOGS_LIMIT)

    for _ in range(AGENT_REPORTS_LIMIT[0]):
        limiter.check(reports, *AGENT_REPORTS_LIMIT)
    _reject(limiter, reports, *AGENT_REPORTS_LIMIT)

    # The reports bucket is exhausted; the log batches still get their full allowance.
    for _ in range(AGENT_LOGS_LIMIT[0]):
        limiter.check(logs, *AGENT_LOGS_LIMIT)
    _reject(limiter, logs, *AGENT_LOGS_LIMIT)


def test_reset_clears_every_bucket_and_restores_the_full_allowance() -> None:
    limiter = Limiter(clock=FakeClock())
    keys = [f"198.51.100.{index}" for index in range(3)]
    for key in keys:
        for _ in range(LOGIN_PER_IP[0]):
            limiter.check(key, *LOGIN_PER_IP)
        _reject(limiter, key, *LOGIN_PER_IP)
    assert limiter.size() == 3

    limiter.reset()

    assert limiter.size() == 0
    for key in keys:
        assert limiter.retry_after_seconds(key) == 0
        for _ in range(LOGIN_PER_IP[0]):
            limiter.check(key, *LOGIN_PER_IP)


def test_reset_limiter_clears_the_process_wide_limiter() -> None:
    key = "198.51.100.99"
    try:
        for _ in range(LOGIN_PER_IP[0]):
            process_limiter.check(key, *LOGIN_PER_IP)
        _reject(process_limiter, key, *LOGIN_PER_IP)

        reset_limiter()

        assert process_limiter.retry_after_seconds(key) == 0
        for _ in range(LOGIN_PER_IP[0]):
            process_limiter.check(key, *LOGIN_PER_IP)
    finally:
        reset_limiter()


@pytest.mark.parametrize(
    ("limit", "window"),
    [
        pytest.param(0, timedelta(minutes=1), id="zero-limit"),
        pytest.param(-1, timedelta(minutes=1), id="negative-limit"),
        pytest.param(5, timedelta(0), id="zero-window"),
        pytest.param(5, timedelta(seconds=-1), id="negative-window"),
    ],
)
def test_check_refuses_a_non_positive_limit_or_window(limit: int, window: timedelta) -> None:
    limiter = Limiter(clock=FakeClock())

    with pytest.raises(ValueError, match="positive limit and a positive window"):
        limiter.check("203.0.113.11", limit, window)
    assert limiter.size() == 0


@pytest.mark.parametrize(
    "max_buckets", [pytest.param(0, id="zero"), pytest.param(-5, id="negative")]
)
def test_limiter_refuses_a_cap_below_one(max_buckets: int) -> None:
    with pytest.raises(ValueError, match="max_buckets must be at least 1"):
        Limiter(clock=FakeClock(), max_buckets=max_buckets)


def test_check_accepts_positional_and_keyword_limits() -> None:
    positional = Limiter(clock=FakeClock())
    keyword = Limiter(clock=FakeClock())
    key = "203.0.113.12"

    for _ in range(LOGIN_PER_IP[0]):
        positional.check(key, *LOGIN_PER_IP)
        keyword.check(key, limit=LOGIN_PER_IP[0], window=LOGIN_PER_IP[1])

    for limiter in (positional, keyword):
        error = _reject(limiter, key, *LOGIN_PER_IP)
        assert "5 requests per 60s" in error.message


def test_eviction_keeps_a_two_key_cap_without_rejecting_a_new_key() -> None:
    limiter = Limiter(clock=FakeClock(), max_buckets=2)

    for index in range(25):
        key = f"198.51.100.{index}"
        # A key seen for the first time starts full, so its whole burst passes.
        limiter.check(key, *LOGIN_PER_IP)
        assert limiter.size() <= 2
        for _ in range(LOGIN_PER_IP[0] - 1):
            limiter.check(key, *LOGIN_PER_IP)
        assert limiter.size() <= 2
        _reject(limiter, key, *LOGIN_PER_IP)


def test_the_key_being_checked_is_never_evicted() -> None:
    limiter = Limiter(clock=FakeClock(), max_buckets=1)
    for _ in range(LOGIN_PER_IP[0]):
        limiter.check("203.0.113.1", *LOGIN_PER_IP)
    _reject(limiter, "203.0.113.1", *LOGIN_PER_IP)

    # The newcomer crosses the cap: the exhausted bucket goes and the key being
    # checked stays, still holding the full allowance it was created with.
    limiter.check("203.0.113.2", *LOGIN_PER_IP)
    assert limiter.size() == 1
    for _ in range(LOGIN_PER_IP[0] - 1):
        limiter.check("203.0.113.2", *LOGIN_PER_IP)
    _reject(limiter, "203.0.113.2", *LOGIN_PER_IP)

    # The evicted key is treated as one never seen: a fresh, full allowance.
    for _ in range(LOGIN_PER_IP[0]):
        limiter.check("203.0.113.1", *LOGIN_PER_IP)
    _reject(limiter, "203.0.113.1", *LOGIN_PER_IP)


def test_an_existing_key_never_triggers_eviction() -> None:
    limiter = Limiter(clock=FakeClock(), max_buckets=5)
    for index in range(5):
        limiter.check(f"key-{index}", *LOGIN_PER_IP)
    assert limiter.size() == 5

    for _ in range(LOGIN_PER_IP[0] - 1):
        limiter.check("key-0", *LOGIN_PER_IP)
    assert limiter.size() == 5

    # key-1 still carries the token it spent before: four left, not a fresh five.
    for _ in range(LOGIN_PER_IP[0] - 2):
        limiter.check("key-1", *LOGIN_PER_IP)
    assert limiter.size() == 5
    limiter.check("key-1", *LOGIN_PER_IP)
    _reject(limiter, "key-1", *LOGIN_PER_IP)


def test_eviction_bounds_a_spray_of_distinct_keys() -> None:
    limiter = Limiter(clock=FakeClock(), max_buckets=20)

    for index in range(25):
        limiter.check(f"10.0.0.{index}", *LOGIN_PER_IP)
        assert limiter.size() <= 20

    # A brand-new key arriving after the spray still gets its whole allowance.
    for _ in range(LOGIN_PER_IP[0]):
        limiter.check("10.0.1.1", *LOGIN_PER_IP)
        assert limiter.size() <= 20
    _reject(limiter, "10.0.1.1", *LOGIN_PER_IP)


def test_the_published_cap_bounds_a_spray_far_wider_than_the_two_hundred_host_fleet() -> None:
    clock = FakeClock()
    limiter = Limiter(clock=clock)
    arrivals = MAX_BUCKETS + 1

    # One key before the next, a millisecond apart, all inside a single refill interval.
    # The 200-host fleet's own principals sit far inside the cap, so the cap is only ever
    # crossed by keys nobody has proved — the spray the unauthenticated login route invites.
    for index in range(arrivals):
        limiter.check(f"198.51.100.{index}", *LOGIN_PER_IP)
        clock.advance(0.001)

    # The crossing drops a tenth of the cap in one scan instead of letting the table grow.
    assert limiter.size() == arrivals - MAX_BUCKETS // 10
    assert limiter.size() <= MAX_BUCKETS

    for _ in range(LOGIN_PER_IP[0]):
        limiter.check("203.0.113.200", *LOGIN_PER_IP)
        assert limiter.size() <= MAX_BUCKETS
    _reject(limiter, "203.0.113.200", *LOGIN_PER_IP)


def test_one_crossing_drops_a_batch_of_a_tenth_of_the_cap() -> None:
    limiter = Limiter(clock=FakeClock(), max_buckets=100)
    for index in range(100):
        limiter.check(f"key-{index}", *LOGIN_PER_IP)
    assert limiter.size() == 100

    limiter.check("key-100", *LOGIN_PER_IP)

    # The single excess key takes a batch of max(1, 100 // 10) = 10 buckets with it, so
    # the next nine new keys are served without another eviction scan.
    assert limiter.size() == 91
    for index in range(101, 110):
        limiter.check(f"key-{index}", *LOGIN_PER_IP)
    assert limiter.size() == 100

    limiter.check("key-110", *LOGIN_PER_IP)
    assert limiter.size() == 91


def test_a_refilled_bucket_is_evicted_before_one_still_being_drawn_down() -> None:
    clock = FakeClock()
    limiter = Limiter(clock=clock, max_buckets=4)
    # Spent one token at t=0, so it is back at its ceiling at t=12s.
    limiter.check("refilled", *LOGIN_PER_IP)
    clock.advance(15.0)
    # Spent one token at t=15, so it is not full again until t=27s.
    limiter.check("draining", *LOGIN_PER_IP)
    limiter.check("filler-a", *LOGIN_PER_IP)
    limiter.check("filler-b", *LOGIN_PER_IP)
    assert limiter.size() == 4

    limiter.check("newcomer", *LOGIN_PER_IP)
    assert limiter.size() == 4

    # "draining" kept the token it had already spent: four remain, not a fresh five.
    for _ in range(LOGIN_PER_IP[0] - 2):
        limiter.check("draining", *LOGIN_PER_IP)
    limiter.check("draining", *LOGIN_PER_IP)
    _reject(limiter, "draining", *LOGIN_PER_IP)

    # "refilled" was the victim, so it starts again with a full allowance.
    for _ in range(LOGIN_PER_IP[0]):
        limiter.check("refilled", *LOGIN_PER_IP)
    _reject(limiter, "refilled", *LOGIN_PER_IP)


def test_the_oldest_bucket_goes_when_none_has_refilled() -> None:
    clock = FakeClock()
    limiter = Limiter(clock=clock, max_buckets=2)
    limiter.check("oldest", *LOGIN_PER_IP)
    clock.advance(1.0)
    limiter.check("middle", *LOGIN_PER_IP)
    clock.advance(1.0)

    limiter.check("newcomer", *LOGIN_PER_IP)
    assert limiter.size() == 2

    # "middle" was kept: it still has the four tokens left from its earlier spend.
    for _ in range(LOGIN_PER_IP[0] - 1):
        limiter.check("middle", *LOGIN_PER_IP)
    _reject(limiter, "middle", *LOGIN_PER_IP)

    # "oldest" was the victim: it answers with a fresh, full allowance.
    for _ in range(LOGIN_PER_IP[0]):
        limiter.check("oldest", *LOGIN_PER_IP)
    _reject(limiter, "oldest", *LOGIN_PER_IP)


async def test_concurrent_callers_cannot_overdraw_one_bucket() -> None:
    limiter = Limiter(clock=FakeClock())
    key = "198.51.100.40"
    callers = 20

    async def attempt() -> bool:
        try:
            limiter.check(key, *LOGIN_PER_IP)
        except AppError as error:
            assert error.code is ErrorCode.rate_limited
            assert error.status_code == 429
            assert error.details["retry_after"] >= 1
            return False
        return True

    outcomes = await asyncio.gather(*(attempt() for _ in range(callers)))

    # Every method is synchronous and spans no await, so each call runs to completion in
    # its caller's turn: twenty concurrent callers spend exactly the five-token allowance
    # and no two of them can pass on the same remaining token.
    assert outcomes.count(True) == LOGIN_PER_IP[0]
    assert outcomes.count(False) == callers - LOGIN_PER_IP[0]
    assert limiter.retry_after_seconds(key) == 12
