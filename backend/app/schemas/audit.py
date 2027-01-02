"""Read contract for the host-action audit trail.

``app/services/audit.py`` is the only writer of ``host_actions`` rows and it
writes them through the ORM (plan 0.7.2), so this module defines a read model
alone: there is no create shape, because nothing but the service writes these
rows, and no pagination wrapper, because ``GET /host-actions`` answers with a
plain list (plan 0.7.3).

An audit row is where an argument an operator supplied would otherwise come
back out of the control plane, which makes this contract a security boundary
rather than a formatting choice. It carries a bounded, human-readable summary
and a digest of the arguments — never the arguments themselves (plan 0.4.7).
"""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict

from app.schemas.common import ULID, UtcDatetime

__all__ = ["ActionResult", "HostActionRead"]

# The cap on the human-readable argument rendering: long enough for the detail
# that identifies what an action touched (a container name and its short id, a
# deployment target and a revision), short enough that the column cannot turn
# into a transcript of the request it describes. It is the CHECK constraint
# ``ck_host_actions_args_summary_length`` on ``host_actions.args_summary`` that
# enforces it on write; the response model deliberately does not re-assert it,
# because a row that is already stored must always render instead of failing
# response validation with a 500.
_ARGS_SUMMARY_MAX_LENGTH = 500

# The three values ``host_actions.result`` records. ``denied`` is the outcome
# of an operation a host-side allowlist refused before it ran (plan 0.4.8,
# feature 3); it stands apart from ``error`` because a refusal is the proof the
# control held, not a failure of it.
ActionResult = Literal["ok", "error", "denied"]


class HostActionRead(BaseModel):
    """One audit row: who acted on which host, with what outcome, and when.

    ``action`` is the verb. The verbs the service writes are
    ``container.start``, ``container.stop``, ``container.restart``,
    ``image.pull``, ``container.logs``, ``terminal.session``, ``logs.read``,
    ``deploy.run`` and ``deploy.rollback``. It is a plain ``str`` rather than a
    literal union so that a new verb does not invalidate a client built against
    an older version of this contract.

    ``args_summary`` and ``args_digest`` are the entire record of the
    arguments, and both are always present: the columns are NOT NULL and the
    only writer is the audit service. The summary is a bounded, human-readable
    rendering — for instance ``container=web-1 (a1b2c3d4)`` — capped at 500
    characters by the column's CHECK constraint, which is where the bound
    belongs; the digest is the SHA-256 of the canonical JSON of the arguments,
    so two executions of the same action correlate with one another while the
    payload itself is neither stored nor shown. No raw payload, no command line
    and no keystroke content is ever present in any field: an interactive
    session is audited by its actor, host, duration and exit outcome, never by
    what was typed (plan 0.4.3).

    ``host_name`` and ``user_email`` are joined by the service for display
    beside the identifiers the row already holds. ``user_id`` is nullable
    because an action the platform originates on its own — the synthetic
    ``host_down`` alert path, a scheduled worker — has no human actor to name.

    ``error`` is the failure text with credentials redacted by the service
    before the row is stored. ``started_at`` is a UTC, timezone-aware
    timestamp and ``duration_ms`` a whole number of milliseconds, matching the
    integer column it is read from.
    """

    model_config = ConfigDict(extra="forbid", from_attributes=True)

    id: int
    host_id: ULID
    # Joined by the service for display; the column holds only the identifier.
    host_name: str | None = None
    # Null for an action the platform originated, which has no human actor.
    user_id: int | None = None
    user_email: str | None = None
    # The verb, e.g. "container.restart" — see the class docstring for the set.
    action: str
    # Bounded rendering such as "container=web-1 (a1b2c3d4)", never the payload. The bound
    # is ``ck_host_actions_args_summary_length`` on the column, not a check on read.
    args_summary: str
    # SHA-256 of the canonical JSON of the arguments, for correlating repeats.
    args_digest: str
    result: ActionResult
    # Failure text as stored, with credentials already redacted by the service.
    error: str | None = None
    started_at: UtcDatetime
    duration_ms: int | None = None
