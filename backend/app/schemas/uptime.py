"""Availability-interval contracts behind ``GET /api/v1/uptime``.

Availability is recorded as ``host_status_events`` rows in PostgreSQL and read
from those intervals; the InfluxDB availability count is a reconciliation
figure the SLA report shows beside the contractual number (plan 0.4.4), never
the uptime described here. Nothing in this module carries a metric value or a
sample count, so an ingest gap can never be mistaken for availability data.
"""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from app.schemas.common import ULID, UtcDatetime

__all__ = [
    "AvailabilityIntervalRead",
    "UptimeResponse",
    "UptimeStatus",
]

# The only two values `host_status_events.status` may hold. `degraded` and
# `pending` are display states of `hosts.status` — a host past 1.5 report
# intervals, or one that has never reported — and must never appear here:
# recording either as an interval would split one availability window into
# segments and change every SLA figure computed from it (plan 0.4.6).
UptimeStatus = Literal["up", "down"]


class AvailabilityIntervalRead(BaseModel):
    """One availability interval, validated straight from a ``host_status_events`` row.

    Field names and types match the entity (plan 0.7.2) so the row can be
    handed to :meth:`model_validate` without an intermediate dictionary.

    ``ended_at is None`` means the interval is still open — the host is down
    now, or up now. The dashboard renders such an interval as "ongoing" and the
    SLA report clips it at the end of the window it reports on, so no reader
    has to invent an end time.
    """

    model_config = ConfigDict(extra="forbid", from_attributes=True)

    id: int
    host_id: ULID
    status: UptimeStatus
    started_at: UtcDatetime
    ended_at: UtcDatetime | None = None
    # A short recorded cause chosen by the control plane — `agent_silent`,
    # `agent_restarted`, `backend_restart` or `recovered` — never free text
    # from a user or a host, so it can be displayed and filtered on as it is.
    reason: str | None = None


class UptimeResponse(BaseModel):
    """Response of ``GET /api/v1/uptime``: the intervals of a window and their totals.

    ``totals`` holds the figures the SLA screen reads, all in seconds over the
    requested window except ``availability_percent``:

    - ``up_seconds``: time the host spent in an ``up`` interval inside the window.
    - ``down_seconds``: time the host spent in a ``down`` interval inside the window.
    - ``total_seconds``: length of the window those two are measured against.
    - ``availability_percent``: ``up_seconds / total_seconds * 100``, and
      ``100.0`` when ``total_seconds`` is zero, because an empty window has no
      unavailable time to report.

    These totals are the interval view, never the contractual figure: the same
    window is recomputed independently by ``GET /reports/sla``, and only that
    endpoint's numbers are reported as SLA.

    An empty ``intervals`` list with ``total_seconds`` of ``0`` is the correct
    answer for a window that ends before the host was registered.
    """

    model_config = ConfigDict(extra="forbid")

    intervals: list[AvailabilityIntervalRead] = Field(
        default_factory=list,
        description="Availability intervals overlapping the requested window.",
    )
    totals: dict[str, float] = Field(
        default_factory=dict,
        description=(
            "Window totals in seconds (up_seconds, down_seconds, total_seconds) "
            "plus availability_percent."
        ),
    )
