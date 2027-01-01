"""The SLA report surface: ``GET /api/v1/reports/sla``.

``router`` carries the ``/reports`` prefix and is mounted by ``app.main`` under
``/api/v1``, so the single route below answers ``/api/v1/reports/sla`` — the SLA report of
a window for a selection of hosts (plan 0.7.3, feature 9 in plan 0.4.8). It is readable by
any authenticated role (``viewer+``): the role is enforced by the ``ViewerDep`` dependency
and never inside the handler, and the report carries no alert value or credential a viewer
may not read (plan 0.4.7).

The handler is thin by design (plan 0.7.1: one service module per responsibility with
routers kept thin). Three rules decide everything it does, and each belongs to a module
that already owns it:

* **The window** is resolved by :func:`app.influx.queries.parse_window`, which owns the
  relative look-backs (``-30m``, ``-1h``, ``-24h``, ``-7d``, ...), ISO-8601 parsing of
  either end and the ``invalid_range`` 422 for a window that is inverted, unparseable or
  wider than the store retains. A request that names neither end is answered over the last
  seven days (:data:`REPORT_DEFAULT_LOOKBACK`) rather than the six-hour width the shared
  parser defaults a chart read to; a request naming ``to`` alone keeps that shared width
  anchored at ``to``. The service refuses a window wider than the 400-day interval
  retention with the same code, so a range the record cannot answer is never answered
  with a partial history.
* **The host selection** is the repeated ``host_ids`` query key the dashboard sends
  (``?host_ids=<ulid>&host_ids=<ulid>``). A blank or whitespace-only entry is read as an
  absent filter — ``?host_ids=`` is what a form and several HTTP clients emit for a field
  left unset — and a selection with no usable entry at all is ``None``, which the service
  reads as the whole fleet. The key is bounded at the declaration with
  ``Query(max_length=sla.MAX_SELECTED_HOSTS)``, so more than 500 repeated entries are
  refused by the request validator as the uniform ``validation_error`` 422 envelope before
  the handler runs; the service applies the same ceiling to the deduplicated selection,
  so a shorter list naming more than that many distinct hosts is ``validation_error`` 422
  with ``details={"max_selected_hosts": 500}``. Validation of each remaining entry is the
  service's: a malformed id is ``invalid_host_id`` 422 and a well-formed id naming no host
  is ``not_found`` 404.
* **The report itself** — availability from the availability intervals, incident counts,
  MTTA/MTTR, the fleet roll-up, the optional InfluxDB reconciliation count and the
  incident timeline — is computed by :func:`app.services.sla.report` and returned exactly
  as that service built it. This file issues no SQL, performs no arithmetic and calls no
  InfluxDB client.

``target`` is bounded at the edge with ``Query(gt=0, le=100)``, so a non-positive or
over-100 percentage is refused by the request validator as the uniform ``validation_error``
envelope before the service is reached; the service re-checks the bound for callers that
do not come through a route, including the NaN that compares false against both limits.
The response body is ``{per_host, fleet, incidents, window, target}``, with ``window``
echoing the two concrete instants the request resolved to and ``target`` the percentage
``meets_target`` and ``hosts_below_target`` were judged against.

Errors use the uniform :class:`app.schemas.common.AppError` envelope and nothing else:
``invalid_range`` (422) for the window, ``validation_error`` (422) for the target or an
over-wide host selection, ``invalid_host_id`` (422) for a malformed host id and
``not_found`` (404) for a host id that names no host. An InfluxDB outage is not one of
them: the reconciliation figure is reported as ``null`` and the report still answers
``200`` from PostgreSQL (plan 0.4.6).

``GET /api/v1/incidents`` is deliberately not registered here. The timeline it publishes is
built once, in :func:`app.services.sla.timeline`, and served by
:mod:`app.api.routes_uptime` beside the availability intervals it is read with; the report
carries that same builder's rows in ``incidents``, so the endpoint and the report answer
alike and this file adds no second registration of the path.

No user rules govern this file (plan 0.12 records that none were provided).
"""

from __future__ import annotations

from typing import Annotated, Final

from fastapi import APIRouter, Query

from app.api.deps import SessionDep, ViewerDep
from app.influx.queries import parse_window
from app.schemas.common import ErrorEnvelope
from app.schemas.reports import DEFAULT_SLA_TARGET, SlaReportResponse
from app.services import sla

__all__ = ["REPORT_DEFAULT_LOOKBACK", "router"]

router = APIRouter(prefix="/reports", tags=["reports"])

# The window a bare report request covers when it names neither end: the last seven days.
# The plan fixes no default for this endpoint (0.4.6), and the six hours the shared
# :func:`app.influx.queries.parse_window` default gives every chart read is the widest
# window the raw bucket answers rather than a report — an availability report over a
# quarter of a day says almost nothing about a week of service. A request that names
# ``from``, and one that names ``to`` alone, keep the shared parser's own contract
# untouched, and the instants the window resolved to are echoed back in ``window``, so the
# default is stated by the response rather than left for the caller to infer.
REPORT_DEFAULT_LOOKBACK: Final[str] = "-7d"


def _selected_host_ids(host_ids: list[str] | None) -> list[str] | None:
    """Return the host filter with blank entries dropped, or ``None`` when none remain.

    A blank entry is what a form or an HTTP client emits for an unset field, so it is read
    as "no filter" rather than as an id to refuse: ``?host_ids=`` selects the whole fleet
    exactly as omitting the key does, and ``?host_ids=&host_ids=<ulid>`` selects the one
    named host. The values themselves are trimmed and passed on untouched otherwise — their
    shape is the service's to validate, so a malformed id is refused with the service's
    own ``invalid_host_id`` message.
    """
    if host_ids is None:
        return None
    selected = [value for value in (entry.strip() for entry in host_ids) if value]
    return selected or None


@router.get(
    "/sla",
    response_model=SlaReportResponse,
    summary="SLA report over a window",
    responses={
        404: {
            "model": ErrorEnvelope,
            "description": "A host_ids entry names no host.",
        },
        422: {
            "model": ErrorEnvelope,
            "description": (
                "The window, the target, a host id or an over-wide host selection is not a "
                f"valid request; at most {sla.MAX_SELECTED_HOSTS} host_ids entries are accepted."
            ),
        },
    },
)
async def read_sla_report(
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
    host_ids: Annotated[
        list[str] | None,
        Query(
            max_length=sla.MAX_SELECTED_HOSTS,
            description=(
                "Limit the report to these hosts (repeat the key for several, at most "
                f"{sla.MAX_SELECTED_HOSTS}); omit it for the whole fleet."
            ),
        ),
    ] = None,
    target: Annotated[
        float,
        Query(
            gt=0,
            le=100,
            description="The availability percentage hosts are judged against.",
        ),
    ] = DEFAULT_SLA_TARGET,
) -> SlaReportResponse:
    """Return the SLA report of a window for the selected hosts, with the timeline.

    The window is resolved by ``app.influx.queries.parse_window`` — both ends absent is
    the last seven days, ``from`` accepts a relative look-back or an ISO-8601 timestamp and
    ``to`` an ISO-8601 timestamp — and is answered as the half-open range ``[from, to)``.
    Blank ``host_ids`` entries are dropped and a selection with none left reads as the
    whole fleet; more than ``sla.MAX_SELECTED_HOSTS`` repeated entries are refused by the
    request validator as ``validation_error`` 422 before this handler runs, and every
    remaining entry is validated by the service, which refuses a malformed id as
    ``invalid_host_id`` 422, a selection naming more than that many distinct hosts once
    duplicates collapse as ``validation_error`` 422 with
    ``details={"max_selected_hosts": ...}``, and an id naming no host as ``not_found`` 404.

    The window echoed in the response is the one the request resolved to, so a relative
    ``from=-7d`` comes back as concrete timestamps, and ``target`` is the percentage each
    row's ``meets_target`` and the fleet's ``hosts_below_target`` were judged against. A
    report is computed per request and never snapshotted (plan 0.4.6), and an InfluxDB
    outage leaves ``reconciled_sample_count`` null without failing the report.
    """
    # A request naming neither end is a bare report request and takes the report's own
    # seven-day default; naming either end hands the window to ``parse_window`` unchanged.
    lookback = REPORT_DEFAULT_LOOKBACK if from_ is None and to is None else from_
    start, stop = parse_window(lookback, to)
    return await sla.report(
        session,
        start=start,
        stop=stop,
        host_ids=_selected_host_ids(host_ids),
        target=target,
    )
