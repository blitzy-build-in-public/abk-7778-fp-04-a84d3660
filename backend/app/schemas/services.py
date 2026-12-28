"""Discovered-service and health-history contracts for the Fleetview API.

``GET /api/v1/services`` answers with a list of :class:`ServiceWithStatus` and
``GET /api/v1/services/{id}/health`` with a :class:`ServiceHealthResponse`
(plan 0.7.3). The signature catalogue that names a discovered service is code
rather than data (plan 0.4.4), so this module carries no create or edit model:
administrator-defined checks belong to the host configuration contract as
``ServiceCheckCreate``.

The on-demand probe beside the periodic report's ``services[]`` is additive to
plan 0.7.3's endpoint table rather than a row of it: plan 0.4.3 gives the agent
an on-demand ``probe.run``, plan 0.7.5 gives the host Services screen "run an
on-demand probe" as an action, and the op already travels as a one-shot
``request`` in ``app.agent_hub.protocol.REQUEST_OPS``. What this module holds of
that action is the result contract its trigger answers with,
:class:`ServiceProbeResult`; the HTTP route that puts the probe on the host's
control channel belongs to ``app.api.routes_services`` and lands with the router
layer. No probe-request model is declared here, because what a probe carries —
the check definition or the discovered service it addresses — is
``app.services.discovery``'s to settle when that module exists.
"""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from app.schemas.common import UtcDatetime

__all__ = [
    "ServiceHealthEventRead",
    "ServiceHealthResponse",
    "ServiceProbeResult",
    "ServiceRead",
    "ServiceStatus",
    "ServiceWithStatus",
]

# The health values the agent's probes and the administrator's checks produce.
# ``unknown`` belongs to a service the agent has seen in the inventory but not
# yet probed, so a freshly discovered service reads as unprobed rather than as
# healthy.
ServiceStatus = Literal["ok", "degraded", "down", "unknown"]


class ServiceRead(BaseModel):
    """One discovered service on a managed host.

    ``signature`` is one of the fixed catalogue values (``nginx``, ``postgres``,
    ``redis``, ``mysql``, ``docker``, ``generic``). The catalogue is code rather
    than a table (plan 0.4.4), which is why the field is a plain string: a new
    signature ships as a reviewed code change, not as a row.
    """

    model_config = ConfigDict(extra="forbid", from_attributes=True)

    id: int
    signature: str
    display_name: str
    # ``unit`` is None on a host without systemd — every simulated host (plan
    # 0.10.1) — where discovery falls back to process and listening-port
    # signatures. Such a host still keeps exactly one row per service because of
    # the services table's UNIQUE NULLS NOT DISTINCT (host_id, signature, unit):
    # PostgreSQL 17 treats two null units as equal, so each report updates the
    # existing row instead of inserting a duplicate every interval.
    unit: str | None = None
    first_seen_at: UtcDatetime
    last_seen_at: UtcDatetime
    # Current health, defaulting to ``unknown`` until the first probe reports.
    status: ServiceStatus = "unknown"
    # ``ports`` comes from the agent's listening-socket inventory on each report
    # and is not a column of its own: the open socket is the evidence, and a
    # stored copy would outlive the process that held it.
    ports: list[int] = Field(default_factory=list)


class ServiceWithStatus(BaseModel):
    """One row of ``GET /api/v1/services``: the service, its status, its last check.

    ``status`` is repeated at this level because it is the current value read
    from the service's latest health event, while ``service.status`` carries the
    same value for the convenience of the table renderer, which reads the nested
    object alone. The service layer fills both from one read so the two cannot
    disagree.
    """

    model_config = ConfigDict(extra="forbid")

    service: ServiceRead
    status: ServiceStatus
    # ``last_check`` is the ``created_at`` of that latest health event, absent
    # for a service that has never been probed.
    last_check: UtcDatetime | None = None


class ServiceHealthEventRead(BaseModel):
    """One health transition of a service.

    A health event is written only when the service's status changes (plan
    0.4.4), so a service's list is a transition history rather than a per-probe
    log: a service that has stayed ``ok`` for a week has one event, not one
    every report interval.
    """

    model_config = ConfigDict(extra="forbid", from_attributes=True)

    status: ServiceStatus
    # Absent when the check could not complete: a connect timeout has no
    # round-trip time to report. A present value is whole milliseconds, the unit
    # the agent's probe publishes (``int64`` ms, sub-millisecond attempts report
    # 0 — plan 0.4.2) and the one ``services_health_events.latency_ms`` stores as
    # an INTEGER column (plan 0.7.2); ``int`` is therefore the type that
    # round-trips the stored value, so a stored 4 serialises as 4 and never 4.0.
    latency_ms: int | None = None
    # The probe's own short text (``connect timed out``, ``HTTP 502``). It must
    # never carry a credential or a full URL that embeds one: an HTTP check's
    # target can include a userinfo component or a token in its query string,
    # and this field is stored for the health history's retention window and
    # rendered in the dashboard.
    detail: str | None = None
    created_at: UtcDatetime


class ServiceHealthResponse(BaseModel):
    """Body of ``GET /api/v1/services/{id}/health``.

    An empty ``events`` list is a valid answer for a service that has never
    changed status. It is not how an unreachable host is reported: a run that
    cannot reach the agent raises an application error instead, so a caller
    never mistakes "no transitions recorded" for "the host never answered".
    """

    model_config = ConfigDict(extra="forbid")

    events: list[ServiceHealthEventRead] = Field(default_factory=list)


class ServiceProbeResult(BaseModel):
    """One check the agent's on-demand ``probe.run`` answered.

    This is the result contract the probe trigger (plan 0.4.3, 0.7.5) answers
    with, and it mirrors the agent's ``probe.Result`` field for field
    (``agent/internal/probe/health.go``): ``name`` is the check's name, falling
    back to its id, so a result is never anonymous in the dashboard; ``status``
    is what the probe found; ``latency_ms`` is whole milliseconds from the start
    of the attempt to its answer or its failure, sub-millisecond attempts
    reporting 0 — the same integer contract as
    :class:`ServiceHealthEventRead`, and absent only where the agent sent none —
    a check it ran always carries a number, 0 for a sub-millisecond attempt;
    ``detail`` is the probe's stable reason code and is empty whenever the
    status is ``ok``.
    """

    model_config = ConfigDict(extra="forbid")

    name: str
    # Required, not defaulted: the agent's probe never emits an empty status, so
    # a result that carries none is malformed rather than an unprobed service. A
    # probe emits ``ok``, ``degraded`` or ``down``; ``unknown`` is accepted for
    # vocabulary parity with the rest of this module.
    status: ServiceStatus
    latency_ms: int | None = None
    # The probe's own short text, held to the same rule as a health event's: it
    # must never carry a credential or a full URL that embeds one, because it is
    # rendered in the dashboard verbatim.
    detail: str | None = None
