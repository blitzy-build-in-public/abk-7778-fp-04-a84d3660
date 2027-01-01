"""Unit tests for ``app.services.config_sync``: the outcome of a host's last push.

The agent answers a ``config.sync`` push with the counts it admitted and, when it
refused any entry, one ``rejected`` record per refusal (plan 0.4.3, plan 0.14.1). This
module holds that answer in process memory, one outcome per host, so a stored log
source or deployment target the host refused is distinguishable from one it has simply
not read yet. What is asserted here is its contract: an answer with no refusals is
``applied`` and one carrying at least one refusal is ``partial``; the ``rejected``
member is parsed defensively, so a non-list, a non-mapping item and an entry missing a
string ``list``, ``id`` or ``reason`` are skipped rather than raised, a boolean or
non-integer ``index`` becomes ``None``, and any member beside ``rejected`` is ignored;
at most :data:`MAX_REJECTED_ENTRIES` refusals survive, each reason and each failure
line is cut to :data:`MAX_TEXT_LENGTH` characters, and the map holds at most
:data:`MAX_HOSTS` hosts, oldest-pushed evicted first unless a later push moved the host
to the end; a new outcome always replaces the host's previous one; ``record_failed``
stores a ``failed`` outcome with no refusals; ``rejections_for`` answers only the
entries of one list that carry a non-empty id; ``outcome_for`` answers ``None`` for a
host that was never pushed; and ``reset`` forgets every host.

Nothing here touches PostgreSQL, InfluxDB or a control channel.
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta, timezone
from typing import get_args

import pytest

from app.services import config_sync
from app.services.config_sync import (
    LIST_DEPLOYMENT_TARGETS,
    LIST_LOG_SOURCES,
    LIST_SERVICE_CHECKS,
    MAX_HOSTS,
    MAX_REJECTED_ENTRIES,
    MAX_TEXT_LENGTH,
    STATUS_APPLIED,
    STATUS_FAILED,
    STATUS_PARTIAL,
    ConfigSyncOutcome,
    RejectedEntry,
)

_HOST_ID = "01ARZ3NDEKTSV4RRFFQ69G5FAV"
_OTHER_HOST_ID = "01ARZ3NDEKTSV4RRFFQ69G5FAW"
_NOW = datetime(2026, 1, 15, 12, 0, 0, tzinfo=UTC)


@pytest.fixture(autouse=True)
def _empty_outcomes() -> Iterator[None]:
    """Start and end every test with no recorded outcome for any host."""
    config_sync.reset()
    yield
    config_sync.reset()


def _refusal(
    list_name: str = LIST_LOG_SOURCES,
    index: int | None = 0,
    entry_id: str = "7",
    reason: str = 'log_sources[0].path "/etc/passwd" is outside the locally granted roots',
) -> dict[str, object]:
    """Return one refusal record in the shape the agent's response frame carries."""
    return {"list": list_name, "index": index, "id": entry_id, "reason": reason}


# ------------------------------------------------------------------------------ vocabulary


def test_the_list_and_status_constants_match_the_agent_and_the_schema() -> None:
    """The three list names and three statuses are the only ones the schema accepts."""
    assert (LIST_LOG_SOURCES, LIST_DEPLOYMENT_TARGETS, LIST_SERVICE_CHECKS) == (
        "log_sources",
        "deployment_targets",
        "service_checks",
    )
    assert (STATUS_APPLIED, STATUS_PARTIAL, STATUS_FAILED) == ("applied", "partial", "failed")
    assert set(get_args(config_sync.ConfigSyncState)) == {
        STATUS_APPLIED,
        STATUS_PARTIAL,
        STATUS_FAILED,
    }


# ---------------------------------------------------------------------------- record_applied


def test_an_answer_with_no_refusals_records_an_applied_outcome() -> None:
    """A response carrying only the counts is ``applied`` with no refusals and no error."""
    outcome = config_sync.record_applied(_HOST_ID, {"applied": True, "log_sources": 2}, now=_NOW)

    assert outcome == ConfigSyncOutcome(
        host_id=_HOST_ID,
        status=STATUS_APPLIED,
        at=_NOW,
        rejected=(),
        error=None,
    )
    assert config_sync.outcome_for(_HOST_ID) == outcome


def test_an_answer_carrying_a_refusal_records_a_partial_outcome() -> None:
    """One refusal makes the outcome ``partial`` and is kept in pushed order."""
    first = _refusal(LIST_LOG_SOURCES, 0, "7", "log_sources[0].path is outside the roots")
    second = _refusal(LIST_DEPLOYMENT_TARGETS, 1, "9", "deployment_targets[1].repo_path /etc")
    outcome = config_sync.record_applied(
        _HOST_ID,
        {"applied": True, "rejected": [first, second]},
        now=_NOW,
    )

    assert outcome.status == STATUS_PARTIAL
    assert outcome.at == _NOW
    assert outcome.error is None
    assert outcome.rejected == (
        RejectedEntry(
            list=LIST_LOG_SOURCES,
            index=0,
            id="7",
            reason="log_sources[0].path is outside the roots",
        ),
        RejectedEntry(
            list=LIST_DEPLOYMENT_TARGETS,
            index=1,
            id="9",
            reason="deployment_targets[1].repo_path /etc",
        ),
    )


def test_a_refusal_without_an_index_keeps_none() -> None:
    """A refusal record that omits ``index`` parses with ``index`` ``None``."""
    outcome = config_sync.record_applied(
        _HOST_ID,
        {"rejected": [{"list": LIST_SERVICE_CHECKS, "id": "3", "reason": "bad kind"}]},
    )

    assert outcome.rejected == (
        RejectedEntry(list=LIST_SERVICE_CHECKS, index=None, id="3", reason="bad kind"),
    )


def test_the_latest_push_always_replaces_the_hosts_previous_outcome() -> None:
    """A partial answer followed by a clean one leaves only ``applied`` stored."""
    config_sync.record_applied(_HOST_ID, {"rejected": [_refusal()]}, now=_NOW)
    later = _NOW + timedelta(minutes=1)

    outcome = config_sync.record_applied(_HOST_ID, {"applied": True}, now=later)

    assert outcome.status == STATUS_APPLIED
    assert outcome.rejected == ()
    assert config_sync.outcome_for(_HOST_ID) == outcome
    assert config_sync.rejections_for(_HOST_ID, LIST_LOG_SOURCES) == {}


def test_members_beside_rejected_are_ignored() -> None:
    """Only ``rejected`` is read; any other member is never stored or echoed."""
    outcome = config_sync.record_applied(
        _HOST_ID,
        {
            "applied": True,
            "token": "do-not-echo",
            "path": "/etc/shadow",
            "rejected": [_refusal()],
        },
        now=_NOW,
    )

    assert outcome.rejected == (
        RejectedEntry(
            list=LIST_LOG_SOURCES,
            index=0,
            id="7",
            reason='log_sources[0].path "/etc/passwd" is outside the locally granted roots',
        ),
    )
    assert "do-not-echo" not in repr(outcome)
    assert "/etc/shadow" not in repr(outcome)


@pytest.mark.parametrize(
    "rejected",
    [
        pytest.param(None, id="none"),
        pytest.param(7, id="integer"),
        pytest.param({"list": LIST_LOG_SOURCES}, id="mapping"),
        pytest.param("log_sources", id="string"),
        pytest.param(b"log_sources", id="bytes"),
        pytest.param([], id="empty-list"),
        pytest.param([None, 7, "x", ["list"]], id="non-mapping-items"),
    ],
)
def test_a_malformed_rejected_member_records_applied_and_no_refusals(rejected: object) -> None:
    """A ``rejected`` member that is no record list is ignored, never raised."""
    outcome = config_sync.record_applied(_HOST_ID, {"applied": True, "rejected": rejected})

    assert outcome.status == STATUS_APPLIED
    assert outcome.rejected == ()


@pytest.mark.parametrize(
    "item",
    [
        pytest.param({"id": "7", "reason": "no list"}, id="missing-list"),
        pytest.param({"list": 7, "id": "7", "reason": "int list"}, id="list-not-string"),
        pytest.param({"list": "", "id": "7", "reason": "empty list"}, id="list-empty"),
        pytest.param({"list": LIST_LOG_SOURCES, "reason": "no id"}, id="missing-id"),
        pytest.param(
            {"list": LIST_LOG_SOURCES, "id": 7, "reason": "int id"},
            id="id-not-string",
        ),
        pytest.param({"list": LIST_LOG_SOURCES, "id": "7"}, id="missing-reason"),
        pytest.param(
            {"list": LIST_LOG_SOURCES, "id": "7", "reason": None},
            id="reason-not-string",
        ),
    ],
)
def test_a_malformed_refusal_entry_is_skipped_while_its_valid_siblings_survive(
    item: dict[str, object],
) -> None:
    """Each malformed entry is dropped on its own, not the whole ``rejected`` list."""
    outcome = config_sync.record_applied(
        _HOST_ID,
        {"rejected": [item, _refusal(LIST_LOG_SOURCES, 1, "8", "bad deployment path")]},
    )

    assert outcome.status == STATUS_PARTIAL
    assert outcome.rejected == (
        RejectedEntry(list=LIST_LOG_SOURCES, index=1, id="8", reason="bad deployment path"),
    )


@pytest.mark.parametrize(
    ("raw_index", "expected"),
    [
        pytest.param(0, 0, id="zero"),
        pytest.param(12, 12, id="positive"),
        pytest.param(-1, -1, id="negative"),
        pytest.param(True, None, id="true"),
        pytest.param(False, None, id="false"),
        pytest.param(1.5, None, id="float"),
        pytest.param("1", None, id="string"),
        pytest.param(None, None, id="none"),
    ],
)
def test_only_an_integer_index_survives_the_parse(raw_index: object, expected: int | None) -> None:
    """A boolean, float, string or null index is dropped rather than coerced."""
    outcome = config_sync.record_applied(
        _HOST_ID,
        {"rejected": [_refusal(LIST_LOG_SOURCES, None) | {"index": raw_index}]},
    )

    assert outcome.rejected[0].index == expected


def test_a_refusal_reason_is_cut_to_the_text_bound() -> None:
    """A long refusal text is truncated to :data:`MAX_TEXT_LENGTH` characters."""
    reason = "x" * (MAX_TEXT_LENGTH + 100)

    outcome = config_sync.record_applied(_HOST_ID, {"rejected": [_refusal(reason=reason)]})

    assert len(outcome.rejected[0].reason) == MAX_TEXT_LENGTH
    assert outcome.rejected[0].reason == "x" * MAX_TEXT_LENGTH


def test_at_most_the_refusal_ceiling_is_kept_per_push() -> None:
    """More refusals than the ceiling keep the first ones and drop the rest."""
    entries = [
        _refusal(LIST_LOG_SOURCES, index, str(index), f"refused {index}")
        for index in range(MAX_REJECTED_ENTRIES + 5)
    ]

    outcome = config_sync.record_applied(_HOST_ID, {"rejected": entries})

    assert len(outcome.rejected) == MAX_REJECTED_ENTRIES
    assert [entry.index for entry in outcome.rejected] == list(range(MAX_REJECTED_ENTRIES))


# ----------------------------------------------------------------------------- record_failed


def test_a_failed_push_records_a_failed_outcome_with_the_bounded_line() -> None:
    """A whole-push failure keeps its line cut to the text bound and no refusals."""
    message = "agent did not answer within 10.0s " + "y" * MAX_TEXT_LENGTH

    outcome = config_sync.record_failed(_HOST_ID, message, now=_NOW)

    assert outcome == ConfigSyncOutcome(
        host_id=_HOST_ID,
        status=STATUS_FAILED,
        at=_NOW,
        rejected=(),
        error=message[:MAX_TEXT_LENGTH],
    )
    assert len(outcome.error or "") == MAX_TEXT_LENGTH
    assert config_sync.outcome_for(_HOST_ID) == outcome


def test_a_failure_replaces_an_earlier_partial_outcome_and_drops_its_refusals() -> None:
    """A later failed push leaves no refusal behind for a route to surface."""
    config_sync.record_applied(_HOST_ID, {"rejected": [_refusal()]}, now=_NOW)

    outcome = config_sync.record_failed(_HOST_ID, "agent did not answer within 10.0s")

    assert outcome.status == STATUS_FAILED
    assert outcome.rejected == ()
    assert config_sync.rejections_for(_HOST_ID, LIST_LOG_SOURCES) == {}


# ------------------------------------------------------------------------ outcome_for / stamps


def test_a_host_that_was_never_pushed_has_no_outcome() -> None:
    """Nothing is assumed for an unknown host: ``outcome_for`` answers ``None``."""
    assert config_sync.outcome_for(_HOST_ID) is None
    assert config_sync.rejections_for(_HOST_ID, LIST_LOG_SOURCES) == {}


def test_each_host_keeps_its_own_outcome() -> None:
    """Recording one host's push leaves another host's outcome untouched."""
    first = config_sync.record_applied(_HOST_ID, {"applied": True}, now=_NOW)
    second = config_sync.record_failed(_OTHER_HOST_ID, "agent offline", now=_NOW)

    assert config_sync.outcome_for(_HOST_ID) == first
    assert config_sync.outcome_for(_OTHER_HOST_ID) == second


def test_a_recorded_instant_is_always_utc() -> None:
    """A naive instant is read as UTC and an aware one is converted to it."""
    naive = config_sync.record_applied(_HOST_ID, {}, now=datetime(2026, 1, 15, 12, 0, 0))
    assert naive.at == _NOW
    assert naive.at.tzinfo is UTC

    plus_two = timezone(timedelta(hours=2))
    aware = config_sync.record_applied(
        _OTHER_HOST_ID,
        {},
        now=datetime(2026, 1, 15, 14, 0, 0, tzinfo=plus_two),
    )
    assert aware.at == _NOW
    assert aware.at.tzinfo is UTC


def test_an_outcome_recorded_without_an_instant_is_stamped_in_utc() -> None:
    """The default instant is the current UTC time."""
    before = datetime.now(UTC)
    outcome = config_sync.record_applied(_HOST_ID, {})
    after = datetime.now(UTC)

    assert outcome.at.tzinfo is UTC
    assert before <= outcome.at <= after


# ------------------------------------------------------------------------------ rejections_for


def test_rejections_for_answers_only_the_named_list_keyed_by_id() -> None:
    """Each list's refusals are looked up separately, keyed by the entry's own id."""
    config_sync.record_applied(
        _HOST_ID,
        {
            "rejected": [
                _refusal(LIST_LOG_SOURCES, 0, "7", "log path refused"),
                _refusal(LIST_LOG_SOURCES, 1, "8", "second log path refused"),
                _refusal(LIST_DEPLOYMENT_TARGETS, 0, "7", "deployment path refused"),
                _refusal(LIST_DEPLOYMENT_TARGETS, 1, "", "deployment without an id"),
            ]
        },
    )

    assert config_sync.rejections_for(_HOST_ID, LIST_LOG_SOURCES) == {
        "7": "log path refused",
        "8": "second log path refused",
    }
    assert config_sync.rejections_for(_HOST_ID, LIST_DEPLOYMENT_TARGETS) == {
        "7": "deployment path refused",
    }
    assert config_sync.rejections_for(_HOST_ID, LIST_SERVICE_CHECKS) == {}


def test_a_refusal_with_no_id_answers_no_rows() -> None:
    """An empty id cannot name a stored row, so ``rejections_for`` leaves it out."""
    config_sync.record_applied(
        _HOST_ID,
        {"rejected": [_refusal(LIST_LOG_SOURCES, 0, "", "refused without an id")]},
    )

    assert config_sync.rejections_for(_HOST_ID, LIST_LOG_SOURCES) == {}


# ------------------------------------------------------------------------------------ reset


def test_reset_forgets_every_recorded_outcome() -> None:
    """After ``reset`` the process holds no outcome for any host."""
    config_sync.record_applied(_HOST_ID, {"rejected": [_refusal()]}, now=_NOW)
    config_sync.record_failed(_OTHER_HOST_ID, "agent offline", now=_NOW)

    config_sync.reset()

    assert config_sync.outcome_for(_HOST_ID) is None
    assert config_sync.outcome_for(_OTHER_HOST_ID) is None
    assert config_sync.rejections_for(_HOST_ID, LIST_LOG_SOURCES) == {}


# ----------------------------------------------------------------------------------- eviction


def test_the_map_holds_at_most_the_host_ceiling_and_drops_the_oldest_push() -> None:
    """Recording one host beyond the ceiling evicts the host pushed longest ago."""
    first = f"{_HOST_ID}-0000"
    for index in range(MAX_HOSTS):
        config_sync.record_applied(f"{_HOST_ID}-{index:04d}", {"applied": True}, now=_NOW)
    config_sync.record_applied(_HOST_ID, {"applied": True}, now=_NOW)

    assert config_sync.outcome_for(first) is None
    assert config_sync.outcome_for(f"{_HOST_ID}-0001") is not None
    assert config_sync.outcome_for(_HOST_ID) is not None


def test_a_re_pushed_host_moves_to_the_end_and_is_not_evicted_next() -> None:
    """A fresh push for the oldest host makes the next-oldest the eviction candidate."""
    for index in range(MAX_HOSTS):
        config_sync.record_applied(f"{_HOST_ID}-{index:04d}", {"applied": True}, now=_NOW)

    config_sync.record_applied(f"{_HOST_ID}-0000", {"applied": True}, now=_NOW)
    config_sync.record_applied(_HOST_ID, {"applied": True}, now=_NOW)

    assert config_sync.outcome_for(f"{_HOST_ID}-0000") is not None
    assert config_sync.outcome_for(f"{_HOST_ID}-0001") is None
    assert config_sync.outcome_for(_HOST_ID) is not None
