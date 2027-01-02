"""The outcome of each host's last ``config.sync`` push, as its agent answered it.

The agent anchors every pushed path to what its local ``agent.yaml`` grants and
refuses only the entries outside those grants, applying the rest. Its ``response``
frame carries the counts of the entries it admitted and, when it refused any, one
``rejected`` entry per refused path — never a raw payload, never a token
(``agent/internal/channel/router.go`` ``onConfigSync``). This module holds that
answer for the control plane so a stored log source or deployment target the host
would not take is distinguishable from one it has simply not read yet, and so a
refusal that is not the whole push cannot go unnoticed (plan 0.4.3, plan 0.14.1).

The invariants this module holds
--------------------------------
* **Last push wins.** One outcome is kept per host for this backend process: a new
  push always replaces the previous one, and a host that has never been pushed has
  no outcome at all (:func:`outcome_for` answers ``None``).
* **No database column.** The outcome is a fact about the agent's answer on a live
  channel, like the topology snapshot (``app.services.topology``) and the realtime
  hub's subscriptions, so it lives in process memory. A restart forgets it and the
  next push records it again; nothing here is a durable record of configuration.
* **Nothing is echoed.** A stored outcome carries the agent's bounded refusal text
  per refused entry and its own short error line, and nothing else: no token, no
  frame payload and no arbitrary field of the push, so a response model built from
  it cannot leak what the agent never sent (plan 0.14.2).
* **Bounded in size.** At most :data:`MAX_REJECTED_ENTRIES` refusals are kept per
  push, each text field is cut to :data:`MAX_TEXT_LENGTH` characters, and the map
  holds at most :data:`MAX_HOSTS` hosts, dropping the least recently pushed host
  first. A malformed ``rejected`` member — not a list, an entry without a string
  list, id or reason — is skipped rather than raising: the push itself succeeded,
  and its answer is the agent's to shape.

Single process by design
------------------------
The map is module state inside one uvicorn process (plan 0.9.2): a second replica
would hold its own copy and answer with whatever it last pushed. That is the same
single-process assumption ``app.services.topology`` and ``app.services.realtime``
state, and the plan settles it rather than providing a shared cache.
"""

from __future__ import annotations

import logging
from collections import OrderedDict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Final, Literal

__all__ = [
    "LIST_DEPLOYMENT_TARGETS",
    "LIST_LOG_SOURCES",
    "LIST_SERVICE_CHECKS",
    "MAX_HOSTS",
    "MAX_REJECTED_ENTRIES",
    "MAX_TEXT_LENGTH",
    "STATUS_APPLIED",
    "STATUS_FAILED",
    "STATUS_PARTIAL",
    "ConfigSyncOutcome",
    "ConfigSyncState",
    "RejectedEntry",
    "outcome_for",
    "record_applied",
    "record_failed",
    "rejections_for",
    "reset",
]

logger = logging.getLogger(__name__)

# The three managed list names a refusal names, spelled as the agent's
# ``config.Rejection`` spells them (``agent/internal/config/config.go``).
LIST_LOG_SOURCES: Final[str] = "log_sources"
LIST_DEPLOYMENT_TARGETS: Final[str] = "deployment_targets"
LIST_SERVICE_CHECKS: Final[str] = "service_checks"

# The three states of a recorded push: the agent admitted every entry, it admitted
# the push and refused at least one entry, or the push itself failed.
ConfigSyncState = Literal["applied", "partial", "failed"]
STATUS_APPLIED: Final[ConfigSyncState] = "applied"
STATUS_PARTIAL: Final[ConfigSyncState] = "partial"
STATUS_FAILED: Final[ConfigSyncState] = "failed"

# At most this many refusals are kept per push. The agent reports one per refused
# entry, and a host's configuration lists are bounded well below this in practice
# (the agent admits at most 128 log sources and 128 service checks); the ceiling
# is what stops a pathological answer from growing this process's memory.
MAX_REJECTED_ENTRIES: Final[int] = 64

# The longest refusal text or failure line that is kept, in characters: enough for
# the agent's own sentence naming the member and the locally granted paths, short
# enough that a hundred hosts' worth of outcomes stays a few kilobytes.
MAX_TEXT_LENGTH: Final[int] = 300

# The most hosts whose outcome is kept, oldest-pushed evicted first: the plan sizes
# the fleet at 200 hosts (plan 0.9.2), so this leaves ample room without letting
# the map grow with every host id a caller ever names.
MAX_HOSTS: Final[int] = 1000


@dataclass(frozen=True, slots=True)
class RejectedEntry:
    """One entry of a pushed configuration the host's agent refused.

    ``list_name`` is one of :data:`LIST_LOG_SOURCES`,
    :data:`LIST_DEPLOYMENT_TARGETS` or :data:`LIST_SERVICE_CHECKS`; ``index`` is
    the entry's position in the pushed list (``None`` when the agent's answer did
    not carry one); ``id`` is the entry's own id as the push named it; ``reason``
    is the agent's refusal text, bounded to :data:`MAX_TEXT_LENGTH` characters.
    """

    list: str
    index: int | None
    id: str
    reason: str


@dataclass(frozen=True, slots=True)
class ConfigSyncOutcome:
    """The outcome of one host's last ``config.sync`` push.

    ``status`` is :data:`STATUS_APPLIED` when the agent admitted every entry,
    :data:`STATUS_PARTIAL` when it admitted the push and refused at least one
    entry (``rejected`` then holds them), or :data:`STATUS_FAILED` when the push
    itself failed (``error`` then holds its bounded line). ``at`` is the instant
    the outcome was recorded, in UTC.
    """

    host_id: str
    status: ConfigSyncState
    at: datetime
    rejected: tuple[RejectedEntry, ...] = ()
    error: str | None = None


# One outcome per host, in the order the hosts were last pushed, so the eviction
# at MAX_HOSTS drops the host whose answer is oldest.
_OUTCOMES: OrderedDict[str, ConfigSyncOutcome] = OrderedDict()


def record_applied(
    host_id: str,
    payload: Mapping[str, Any],
    *,
    now: datetime | None = None,
) -> ConfigSyncOutcome:
    """Record the answer to a ``config.sync`` push the agent accepted.

    ``payload`` is the agent's ``response`` payload: its ``rejected`` member is
    parsed defensively — at most :data:`MAX_REJECTED_ENTRIES` entries, each a
    mapping carrying a string ``list``, ``id`` and ``reason`` and an integer
    ``index`` when present, with any malformed entry skipped — and every other
    member is ignored, because the control plane has already counted the lists it
    pushed. The outcome is :data:`STATUS_PARTIAL` when at least one refusal
    survived that parse and :data:`STATUS_APPLIED` otherwise, and it replaces
    whatever outcome the host held before.
    """
    rejected = _parse_rejections(payload.get("rejected"))
    outcome = ConfigSyncOutcome(
        host_id=host_id,
        status=STATUS_PARTIAL if rejected else STATUS_APPLIED,
        at=_stamp(now),
        rejected=rejected,
        error=None,
    )
    _remember(outcome)
    return outcome


def record_failed(
    host_id: str,
    error: str,
    *,
    now: datetime | None = None,
) -> ConfigSyncOutcome:
    """Record a ``config.sync`` push that failed without an accepted answer.

    ``error`` is the bounded line the push reported — the agent's refusal of the
    whole frame or the timeout the push waited out — cut to
    :data:`MAX_TEXT_LENGTH` characters. The outcome is :data:`STATUS_FAILED` with
    no refusals, and it replaces whatever outcome the host held before.
    """
    outcome = ConfigSyncOutcome(
        host_id=host_id,
        status=STATUS_FAILED,
        at=_stamp(now),
        rejected=(),
        error=error[:MAX_TEXT_LENGTH],
    )
    _remember(outcome)
    return outcome


def outcome_for(host_id: str) -> ConfigSyncOutcome | None:
    """Return the outcome of ``host_id``'s last push, or ``None`` if none was recorded.

    ``None`` means this process has not yet recorded a push outcome for the host;
    it never means the host accepted its configuration.
    """
    return _OUTCOMES.get(host_id)


def rejections_for(host_id: str, list_name: str) -> dict[str, str]:
    """Map each refused entry's id to its refusal text for one list of one host.

    Only entries of the host's last outcome that name ``list_name`` and carry a
    non-empty id are included, so a caller can look a stored row up by its id and
    answer the refusal for it. A host with no outcome, or an outcome that refused
    nothing in that list, answers an empty mapping.
    """
    outcome = _OUTCOMES.get(host_id)
    if outcome is None:
        return {}
    return {
        entry.id: entry.reason for entry in outcome.rejected if entry.list == list_name and entry.id
    }


def reset() -> None:
    """Forget every recorded outcome.

    The map is process state shared by every test in a session, so a test that
    records an outcome calls this when it is done — in a fixture or a ``finally``
    block — so one case's refusal cannot surface in the next case's response.
    """
    _OUTCOMES.clear()


def _stamp(now: datetime | None) -> datetime:
    """Return the instant an outcome is recorded, in UTC."""
    moment = now if now is not None else datetime.now(UTC)
    if moment.tzinfo is None:
        return moment.replace(tzinfo=UTC)
    return moment.astimezone(UTC)


def _remember(outcome: ConfigSyncOutcome) -> None:
    """Store ``outcome`` as its host's last push, bounded to :data:`MAX_HOSTS` hosts."""
    _OUTCOMES[outcome.host_id] = outcome
    _OUTCOMES.move_to_end(outcome.host_id)
    while len(_OUTCOMES) > MAX_HOSTS:
        evicted, _ = _OUTCOMES.popitem(last=False)
        logger.debug(
            "config.sync outcome evicted for host_id=%s: the in-memory map holds %d hosts",
            evicted,
            MAX_HOSTS,
        )


def _parse_rejections(raw: object) -> tuple[RejectedEntry, ...]:
    """Parse the agent's ``rejected`` member, skipping anything malformed."""
    # A string is a Sequence too, so it is excluded explicitly: a ``rejected``
    # member holding one would otherwise be read as several one-character entries.
    if not isinstance(raw, Sequence) or isinstance(raw, str | bytes):
        return ()
    entries: list[RejectedEntry] = []
    for item in raw:
        if len(entries) >= MAX_REJECTED_ENTRIES:
            break
        entry = _parse_rejection(item)
        if entry is not None:
            entries.append(entry)
    return tuple(entries)


def _parse_rejection(item: object) -> RejectedEntry | None:
    """Parse one refused entry, or answer ``None`` when it is not one."""
    if not isinstance(item, Mapping):
        return None
    list_name = item.get("list")
    entry_id = item.get("id")
    reason = item.get("reason")
    if not isinstance(list_name, str) or not list_name:
        return None
    if not isinstance(entry_id, str) or not isinstance(reason, str):
        return None
    # ``bool`` is an ``int`` in Python, and a refused entry's index is never a
    # flag, so a boolean index is dropped rather than read as 0 or 1.
    raw_index = item.get("index")
    index = raw_index if isinstance(raw_index, int) and not isinstance(raw_index, bool) else None
    return RejectedEntry(
        list=list_name,
        index=index,
        id=entry_id,
        reason=reason[:MAX_TEXT_LENGTH],
    )
