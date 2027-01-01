"""Unit tests for the ``db_session`` fixture's teardown in ``tests/conftest.py``.

``app_instance`` points the application's ``session_scope()`` at the test's single
``AsyncSession``, so a task the application left winding down — a shutdown step cancelled
at its budget, a worker it gave up on — can still be inside a ``commit()`` when the
fixture finalises. SQLAlchemy refuses to close a session whose commit is in progress
(``IllegalStateChangeError``), and that commit completes on a later turn of the event
loop, so the teardown yields to the loop and closes again instead of failing a run with
a teardown error that says nothing about the test (plan 0.14.2).

The cases below pin both halves of that contract: a session whose commit is in flight is
closed as soon as it settles, and one whose transaction never settles is closed anyway
after the bounded wait with the error raised rather than hidden. No PostgreSQL is needed:
the session is doubled, because what is under test is the teardown's retry, not SQLAlchemy.
"""

from __future__ import annotations

import pytest
import sqlalchemy as sa

from tests.conftest import _close_db_session

#: The refusal SQLAlchemy raises when ``close()`` meets a commit in progress.
_IN_FLIGHT_REFUSAL = (
    "Method 'close()' can't be called here; method 'commit()' is already in progress and "
    "this would cause an unexpected state change to <SessionTransactionState.CLOSED: 5>"
)


class _BusySession:
    """A session double whose ``close()`` is refused while a commit is in flight.

    ``refusals`` is how many attempts see the commit still running; every later attempt
    finds the transaction settled and closes, exactly as the real session does once the
    committing task has finished.
    """

    def __init__(self, refusals: int) -> None:
        self.refusals = refusals
        self.closes = 0

    async def close(self) -> None:
        self.closes += 1
        if self.refusals:
            self.refusals -= 1
            raise sa.exc.IllegalStateChangeError(_IN_FLIGHT_REFUSAL, code="isce")


async def test_closing_waits_for_an_in_flight_commit_and_then_closes() -> None:
    """The teardown yields to the loop until the commit has settled, then closes."""
    session = _BusySession(refusals=3)

    await _close_db_session(session)  # type: ignore[arg-type]

    assert session.closes == 4


async def test_a_session_that_never_settles_is_closed_anyway_and_the_error_raised(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The wait is bounded, and a session that stays mid-commit still reports the error."""
    monkeypatch.setattr("tests.conftest._SESSION_CLOSE_SETTLE_SECONDS", 0.01)
    session = _BusySession(refusals=10_000)

    with pytest.raises(sa.exc.IllegalStateChangeError):
        await _close_db_session(session)  # type: ignore[arg-type]

    assert session.closes > 1
