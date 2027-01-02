"""The read side of service discovery: the fleet's services and their health history.

``GET /api/v1/services`` and ``GET /api/v1/services/{id}/health`` are the two views
plan 0.7.3 gives the discovered-service feature, and both are readable by any
authenticated role. Discovery itself — matching the fixed signature catalogue, upserting
the ``services`` row, computing the health status and appending a transition — happens
in ``app.services.discovery`` at ingest time. Nothing here matches a signature, derives
a status from an inventory or writes a row, and this path has no create, edit or delete
route: the catalogue is code rather than data (plan 0.4.4).

Where the two reads live, and why
---------------------------------
The list read is ``app.services.discovery.list_services``, called here with the caller's
filters and that module's own row bound; the router issues no list SQL of its own. That
function is the one read path that can attach a service's ``ports``: the listening
sockets are live inventory rather than a column of ``services`` (plan 0.7.2), so the only
current source is the in-process state of the module that derived them from the agent's
report. It also renders each service's latest health event, so the request costs a fixed
two statements whatever the fleet size rather than a query per service — the N+1 that
would turn a 200-host fleet list into 1,400 round trips.

The row bound is ``app.services.discovery.MAX_LIST_LIMIT``, 2,000 rows. The list takes no
paging parameter (plan 0.7.3 defines none), and the plan sizes the fleet at 200 hosts
with at most one row per catalogue signature (plan 0.3.3) — roughly 1,400 rows — so the
bound sits above a complete fleet listing while still keeping one request from streaming
an unbounded table into memory. Rows are ordered by host name, then signature, unit and
id: one host's services sit together in an order that does not move between refreshes,
and the trailing id makes it total.

The health history is ``app.services.discovery.health_history``: the router resolves
the window with ``app.influx.queries.parse_window`` — which owns the ``422
invalid_range`` refusal for an inverted, unparseable or over-wide window and the
six-hour default — and passes the caller's ``limit`` through to it, defaulting to
``app.services.discovery.HEALTH_HISTORY_DEFAULT_LIMIT`` (500) and bounded at the edge
by ``app.services.discovery.MAX_LIST_LIMIT`` (2,000). A window is not a row bound: the
events are a transition log and a flapping service writes one per probe, so this list
read answers one capped page like every other list endpoint instead of streaming a
month of transitions in a single body. The service owns the existence check that turns
an unknown id into ``404 not_found``, the page clamp and the half-open window rule,
``created_at >= start AND created_at < stop``, so two adjacent windows never both
report a transition on their shared boundary. Its two statements are that existence
check and the filtered history read.

What the response carries
-------------------------
``status`` comes from the service's latest health event. A service the agent has
discovered but never probed has no event: it reads ``status: "unknown"`` — the
vocabulary's own spelling for "seen in the inventory, not yet probed", and the default
``app.schemas.services.ServiceRead`` declares — with ``last_check: null``.

``last_check`` is when discovery last evaluated the service: the backend receipt time of
the host's latest accepted report (``hosts.last_report_at``), which the list read joins in
beside the host name, because every accepted report re-evaluates every service the host
has. Health events are written only on a status change, so the latest event's
``created_at`` stays at the discovery time for a service that stays healthy and would age
without bound; it is the fallback for a row whose host carries no report yet.

``unit`` is ``None`` on a host without systemd (plan 0.10.1) and is serialised as
``null``, never as an empty string: the ``services`` uniqueness contract rests on
PostgreSQL's ``NULLS NOT DISTINCT (host_id, signature, unit)``, so "no unit" is a value
one row holds, not a field left blank.

``ports`` is the set of listening sockets the latest report showed for the service, as
``app.services.discovery`` recorded them: discovery remembers the ports of each host's
last detection in process, and the list read passes them through, so the field is never
assembled or cached again here. A service that stops listening therefore reads ``[]`` as
soon as the report without it is applied, and a process that has not yet handled a report
for a host also answers ``[]`` until the next one — the same answer a stopped listener
gives. Nothing is persisted for ports: a stored copy would outlive the socket that held
it.

The on-demand ``probe.run`` lives on the host router instead:
``POST /api/v1/hosts/{id}/probe`` in ``app.api.routes_hosts``. Plan 0.4.3 runs a host's
administrator-defined ``service_checks`` rather than one discovered service, and plan
0.7.5 gives the trigger to the host Services screen, so nothing here sends a probe.

Errors and empty answers
------------------------
Failures are the uniform :class:`app.schemas.common.AppError` envelope and nothing else:
``not_found`` at ``404`` for an unknown service id, which
``app.services.discovery.health_history`` raises, ``invalid_range`` at ``422`` for a
window that is inverted, unparseable or wider than the hourly bucket's retention —
``app.influx.queries.parse_window`` decides all three — and ``validation_error`` at
``422`` for a ``limit`` outside 1..2000, which request validation refuses before the
handler runs. An empty result is never an error. A host with no discovered service
answers ``200`` with ``[]``, which the Services tab renders as an explicit message
rather than a failure (plan 0.4.8, feature 5), and a service that never changed status
answers ``200`` with an empty ``events`` list.

No user rules govern this file (plan 0.12 records that none were provided).
"""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Query

from app.api.deps import SessionDep, ViewerDep
from app.influx.queries import parse_window
from app.schemas.common import ErrorEnvelope
from app.schemas.services import ServiceHealthResponse, ServiceWithStatus
from app.services import discovery

__all__ = ["router"]

router = APIRouter(prefix="/services", tags=["services"])


def _filter_value(raw: str | None) -> str | None:
    """Return ``raw`` as a filter value, or ``None`` when the parameter carries nothing.

    An empty or whitespace-only value is read as an absent filter rather than as a value
    to match: ``?host_id=`` is what an HTML form and several HTTP clients emit for a field
    left unset, and answering it with an empty list would tell an operator that the host
    has no services when the query simply named none. A value that is present is compared
    exactly — signatures are lowercase catalogue spellings — and a host id or signature
    nothing matches yields ``[]``, which is a valid answer here.
    """
    if raw is None:
        return None
    value = raw.strip()
    return value or None


@router.get(
    "",
    response_model=list[ServiceWithStatus],
    summary="List discovered services",
)
async def list_services(
    session: SessionDep,
    _viewer: ViewerDep,
    host_id: Annotated[
        str | None,
        Query(description="Restrict the list to the services one host reports (a host ULID)."),
    ] = None,
    signature: Annotated[
        str | None,
        Query(description="Restrict the list to one signature of the fixed catalogue."),
    ] = None,
) -> list[ServiceWithStatus]:
    """Return every discovered service with its latest health status.

    Both filters are optional and combine; each is an exact match on the column it names,
    and a blank or whitespace-only value is read as an absent filter. The rows come from
    ``app.services.discovery.list_services``, ordered by host name, then signature, unit
    and id, so one host's services sit together and their order does not move between
    refreshes. ``ports`` is what the latest report showed each service listening on — the
    in-process record that module keeps — so a service that stopped listening reads
    ``[]``. A host with no recognised service, a signature nothing reports and an id
    nothing matches all answer ``200`` with an empty list — the Services screen says so in
    words (plan 0.4.8, feature 5).
    """
    return await discovery.list_services(
        session,
        host_id=_filter_value(host_id),
        signature=_filter_value(signature),
        limit=discovery.MAX_LIST_LIMIT,
    )


@router.get(
    "/{service_id}/health",
    response_model=ServiceHealthResponse,
    summary="Read one discovered service's health history",
    responses={
        404: {
            "model": ErrorEnvelope,
            "description": "No discovered service carries this id.",
        },
        422: {
            "model": ErrorEnvelope,
            "description": (
                "The window is inverted, unparseable or wider than the store retains, or "
                "`limit` is outside 1-2000."
            ),
        },
    },
)
async def read_service_health(
    service_id: int,
    session: SessionDep,
    _viewer: ViewerDep,
    from_: Annotated[
        str | None,
        Query(
            alias="from",
            description="Window start: an ISO-8601 timestamp or a look-back such as -1h.",
        ),
    ] = None,
    to: Annotated[
        str | None,
        Query(description="Window end as an ISO-8601 timestamp; defaults to now."),
    ] = None,
    limit: Annotated[
        int,
        Query(
            ge=1,
            le=discovery.MAX_LIST_LIMIT,
            description=("Page size in health transitions, 1-2000, oldest first; defaults to 500."),
        ),
    ] = discovery.HEALTH_HISTORY_DEFAULT_LIMIT,
) -> ServiceHealthResponse:
    """Return one page of a service's health transitions inside a window, oldest first.

    The events are a transition history rather than a per-probe log (plan 0.7.2): a
    service that has stayed healthy for a week has one event, not one per report
    interval. The window is half-open — ``[from, to)`` — so two adjacent windows never
    both report the transition on their shared boundary, and both ends are resolved by
    ``app.influx.queries.parse_window``, which defaults to the last six hours and refuses
    a window that is inverted, unparseable or longer than the store retains.

    The read is ``app.services.discovery.health_history``: that function owns the
    half-open predicate, the existence check and the page clamp. ``limit`` defaults to
    ``app.services.discovery.HEALTH_HISTORY_DEFAULT_LIMIT`` (500 transitions) and the
    query parameter confines it to 1..``app.services.discovery.MAX_LIST_LIMIT`` (2,000),
    so a page size outside that range is ``422 validation_error`` rather than a silently
    clamped answer. The order is oldest first, so a window holding more transitions than
    the page answers its oldest ``limit`` rows; the window alone is not a row bound,
    because a service that flaps writes a transition per probe.

    A known service with no transition in the window answers ``200`` with an empty
    ``events`` list. An id that names no service is ``404 not_found``: an operator asking
    about a service that has been deleted should be told that, not shown an empty history
    that reads like a quiet week.
    """
    start, stop = parse_window(from_, to)
    events = await discovery.health_history(
        session, service_id, start=start, stop=stop, limit=limit
    )
    return ServiceHealthResponse(events=events)
