"""Host records, agent tokens and the host-scoped configuration an agent follows.

The router of plan 0.7.3's host endpoints: the fleet list, host enrolment and
edit, agent-token rotation, and the log sources and service checks an
administrator configures for one host, plus the two host-action triggers that
reach the host's agent through ``app.services.actions``: the on-demand service
probe and the log-source backfill read (plan 0.4.3, plan 0.7.5). Every route is
thin — it resolves the caller through :mod:`app.api.deps`, reads or writes
PostgreSQL and answers through the response model of :mod:`app.schemas.hosts`,
or of :mod:`app.schemas.services` and :mod:`app.schemas.logs` for the two
actions. Nothing here evaluates a threshold, writes an audit row for a host
action or publishes to the realtime hub: those belong to ``app.services.*``
(plan 0.7.1). It does keep the hub's
known-host cache in step with the rows it reads and writes — a host the dashboard
can list is one it can subscribe to, and a deleted host stops being one —
without the hub reaching into PostgreSQL itself.

Two contracts this module owns, and why they are shaped the way they are:

* **The agent token is shown once.** ``POST /hosts`` and ``POST /hosts/{id}/token``
  are the only responses in the product that carry the plaintext token; the
  backend keeps ``argon2id(pepper + token)`` and the token's last four
  characters (plan 0.4.2). No read model of this router has a field that could
  carry it, and no log line here names one. Minting that digest is handed to a
  worker thread through ``asyncio.to_thread``, so the argon2id work never holds
  the event loop other requests and sockets share (plan 0.14.1).
* **A host's managed configuration reaches its agent as one ``config.sync``
  frame** (:func:`push_config_sync`). Every administrator write to a log source
  or a service check commits the change first and republishes the host's whole
  effective configuration through ``app.agent_hub.registry.registry.request``
  afterwards. Any push failure is logged as a warning and answered ``False``; the
  stored change stands, and the agent applies it on reconnect (plan 0.4.2). An
  offline host is the ordinary case of that and is not warned about. The agent's
  answer is recorded in ``app.services.config_sync`` and surfaced on the reads —
  ``GET /hosts/{id}`` carries the outcome and each refused log source or
  deployment target carries its refusal text — because the agent anchors every
  pushed path to the host's local grants and drops only the entries outside them,
  so a stored row the host refused must not read like one it has not read yet
  (plan 0.4.3, plan 0.14.1).

Reads are single statements. ``GET /hosts`` and ``GET /hosts/{id}`` select named
host columns plus correlated subqueries — the host token's last four characters
and two timestamps, ``open_alerts``, the host's labels as one JSON object and,
for the detail, the three other counts — rather than ``select(Host)``, because
``Host.labels`` is loaded with ``selectin`` and selecting the entity would add a
second query for a collection the projection already has (the same reason
``app.services.topology`` names its five columns). No query is issued per host:
the alert count is a correlated ``count()`` over ``alert_instances`` for the
row's own ``host_id``, and ``host_tokens.host_id`` is unique, so each token
subquery names at most one row and cannot duplicate a host.

``GET /hosts/{id}`` never fails because the time-series store is down. The newest
sample per family is read through ``app.influx.queries.metric_query`` over a
ten-minute window, and a ``storage_unavailable`` failure is answered with an
empty :class:`~app.schemas.hosts.HostLatestMetrics` so the host summary still
renders; ``GET /api/v1/hosts/{id}/metrics`` is where that outage is surfaced
(plan 0.14.1, the visible-state rule).

Two decisions a reader would otherwise expect to go the other way:

* **Rotation rewrites the host's single ``host_tokens`` row.** ``host_tokens.host_id``
  is unique (plan 0.7.2), so a rotated token replaces the digest, the last four
  characters and the creation time on that row and clears ``revoked_at``; there
  is never a second row and no history of earlier tokens (``app.db.models``).
* **The pushed configuration is the agent's ``SyncPayload``, not the database's
  column names.** ``app.agent_hub.protocol.config_sync_frame`` carries the shape
  the agent's ``Config.ApplySync`` decodes strictly — an unknown key is refused
  (``decodeSyncPayload``), so a log source travels as
  ``id``/``path``/``allowed_roots`` and a service check carries its ``id``
  (``validateServiceChecks`` rejects a check without one). The database's
  ``log_sources.enabled`` flag is expressed by
  omission: a disabled source is left out of the pushed list, which the agent
  reads as "stop following it".

Every ``{id}`` path parameter is gated by
:func:`app.schemas.common.validated_host_id` before any lookup: a value that is
not a 26-character uppercase ULID (plan 0.7.2) is refused ``422 invalid_host_id``
with a fixed message that never echoes the rejected text, the same refusal a
malformed entry of a ``host_ids`` query selection answers, while a well-formed
id naming no host stays ``404 not_found``.
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any, Final

import sqlalchemy as sa
from fastapi import APIRouter, Depends, Query, Response
from pydantic import ValidationError
from sqlalchemy import delete, func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.agent_hub.protocol import CLOSE_HOST_RESTART, config_sync_frame
from app.agent_hub.registry import registry
from app.api import deps
from app.db.models import (
    AlertInstance,
    AlertState,
    Deployment,
    DeploymentTarget,
    Host,
    HostLabel,
    HostStatus,
    HostStatusEvent,
    HostStatusEventStatus,
    HostToken,
    LogSource,
    Service,
    ServiceCheck,
)
from app.influx.client import get_influx
from app.influx.fleet_queries import fleet_latest_query, fleet_trend_query
from app.influx.queries import Resolution, choose_resolution, metric_query, parse_window
from app.schemas.common import AppError, ErrorCode, new_ulid, validated_host_id
from app.schemas.hosts import (
    AgentTokenResponse,
    ConfigSyncRejection,
    ConfigSyncStatus,
    HostCreate,
    HostCreated,
    HostDetail,
    HostLatestMetrics,
    HostRead,
    HostResponse,
    HostSummaryList,
    HostSummaryMetrics,
    HostSummaryRow,
    HostUpdate,
    LogSourceCreate,
    LogSourceRead,
    LogSourceResponse,
    LogSourceUpdate,
    ServiceCheckCreate,
    ServiceCheckRead,
    ServiceCheckResponse,
    ServiceCheckUpdate,
)
from app.schemas.logs import LogBackfillRequest, LogBackfillResponse
from app.schemas.metrics import SeriesPoint
from app.schemas.services import ServiceProbeRequest, ServiceProbeResponse
from app.security.allowlist import validate_log_path
from app.security.tokens import auth_failures, mint_agent_token
from app.services import actions, config_sync, discovery, realtime, topology
from app.services import logs as log_service

__all__ = ["push_config_sync", "router"]

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/hosts", tags=["hosts"])

# The interval a host is created with: plan 0.7.2's ``report_interval_seconds``
# default of 30, written explicitly on insert so the created host the response
# describes carries the same value the row does.
_DEFAULT_REPORT_INTERVAL_SECONDS: Final[int] = 30

# The window the host summary reads its newest sample over (plan 0.7.3 caps it at
# ten minutes). A raw read of ten minutes is at most twenty points per series at
# the 30-second cadence, and a host that reported nothing in it is a host that
# stopped reporting — which the summary shows as nulls beside its last-report
# age rather than as old numbers.
_LATEST_METRICS_WINDOW: Final[timedelta] = timedelta(minutes=10)

# How long a config.sync push waits for the agent's acknowledgement. The agent
# applies the payload to disk before answering, so this is a file write on a
# live channel rather than a network round trip.
_CONFIG_SYNC_TIMEOUT: Final[float] = 10.0

# The most rows one fleet read returns. Plan 0.7.3 publishes ``GET /hosts`` as a
# flat array with no pagination envelope, so this ceiling is what bounds the
# hosts a single request can read; 1000 sits well past the 200-host fleet the
# plan sizes for (plan 0.9.2).
_MAX_HOST_ROWS: Final[int] = 1000

# The most rows one host's log-source or service-check list returns. Plan 0.7.3
# publishes both as flat arrays with no pagination envelope either, so this
# ceiling is what bounds what one request reads for a host.
_MAX_HOST_SUBRESOURCE_ROWS: Final[int] = 200

# The closed host-status vocabulary, read from the enum the ``hosts.status`` check
# constraint mirrors, so a status the database refuses cannot be offered here.
_ALLOWED_STATUSES: Final[frozenset[str]] = frozenset(member.value for member in HostStatus)

# Rule messages. None of them interpolates a caller's value: a label filter is
# request text, and a rejected value is never echoed back (the rule
# ``app.security.allowlist`` states).
_HOST_NOT_FOUND: Final[str] = "host not found"
_HOST_NAME_CONFLICT: Final[str] = "a host with this name already exists"
_LABEL_FILTER_RULE: Final[str] = "label filter must be written as key=value"
_STATUS_FILTER_RULE: Final[str] = (
    f"status filter must be one of: {', '.join(sorted(_ALLOWED_STATUSES))}"
)
_LOG_SOURCE_NOT_FOUND: Final[str] = "log source not found"
_LOG_SOURCE_NAME_CONFLICT: Final[str] = "this host already has a log source with that name"
_SERVICE_CHECK_NOT_FOUND: Final[str] = "service check not found"
_SERVICE_CHECK_INVALID: Final[str] = "invalid service check"


# --------------------------------------------------------------------------- projections
#
# The fleet and detail projections are built from named columns plus correlated
# subqueries, so each read is one statement and no read scales its query count
# with the number of hosts (no N+1).

#: The host columns every host response carries, in one fixed order.
_HOST_COLUMNS = (
    Host.id,
    Host.name,
    Host.status,
    Host.last_report_at,
    Host.report_interval_seconds,
    Host.clock_offset_ms,
    Host.agent_version,
)

# How many alert instances of this host are not resolved (plan 7.2: the partial
# unique index keeps at most one open instance per ``(host, rule, target)``).
_OPEN_ALERTS = (
    select(func.count())
    .select_from(AlertInstance)
    .where(
        AlertInstance.host_id == Host.id,
        AlertInstance.state != AlertState.resolved.value,
    )
    .correlate(Host)
    .scalar_subquery()
)

# The host's labels as one JSON object. Aggregating them here keeps the fleet
# projection a single statement: ``Host.labels`` is selectin-loaded, so selecting
# the entity would issue a second query for rows this subquery already read.
# ``cast(Text)`` fixes the wire form as a JSON string whichever codec the driver
# applies to a jsonb result.
_LABELS = (
    select(func.jsonb_object_agg(HostLabel.key, HostLabel.value).cast(sa.Text))
    .where(HostLabel.host_id == Host.id)
    .correlate(Host)
    .scalar_subquery()
)

# The three counts the host header shows beside the alert count. The container
# count is deliberately absent: containers are read live from the agent and never
# stored (plan 0.4.4), so a stored count would be stale by the time it rendered.
_SERVICES = (
    select(func.count())
    .select_from(Service)
    .where(Service.host_id == Host.id)
    .correlate(Host)
    .scalar_subquery()
)
_LOG_SOURCE_COUNT = (
    select(func.count())
    .select_from(LogSource)
    .where(LogSource.host_id == Host.id)
    .correlate(Host)
    .scalar_subquery()
)
_DEPLOYMENT_COUNT = (
    select(func.count())
    .select_from(Deployment)
    .where(Deployment.host_id == Host.id)
    .correlate(Host)
    .scalar_subquery()
)

# The host's one ``host_tokens`` row reduced to the non-secret metadata the
# Settings token panel shows (plan 0.7.5, plan 0.7.2): the stored last four
# characters and the row's two timestamps. ``host_tokens.host_id`` is unique, so
# each subquery names at most one row; a host with no token row reads NULL for
# all three, which the contract carries as ``None``. No expression here reads
# ``HostToken.token_hash``: the argon2id digest never leaves the database.
_TOKEN_LAST_FOUR = (
    select(HostToken.last_four)
    .where(HostToken.host_id == Host.id)
    .correlate(Host)
    .scalar_subquery()
)
_TOKEN_CREATED_AT = (
    select(HostToken.created_at)
    .where(HostToken.host_id == Host.id)
    .correlate(Host)
    .scalar_subquery()
)
_TOKEN_REVOKED_AT = (
    select(HostToken.revoked_at)
    .where(HostToken.host_id == Host.id)
    .correlate(Host)
    .scalar_subquery()
)


# ------------------------------------------------------------------------------ helpers


def _now() -> datetime:
    """Return the current instant in UTC, the only clock this module reads."""
    return datetime.now(tz=UTC)


def _host_not_found(host_id: str) -> AppError:
    """The refusal for a host id that names no host."""
    return AppError(
        code=ErrorCode.not_found,
        message=_HOST_NOT_FOUND,
        status_code=404,
        details={"host_id": host_id},
    )


def _conflict(message: str, **details: Any) -> AppError:
    """The refusal for a write that collides with existing state."""
    return AppError(code=ErrorCode.conflict, message=message, status_code=409, details=details)


def _decode_labels(raw: object) -> dict[str, str]:
    """Return the label mapping a ``_LABELS`` subquery produced.

    The aggregate arrives as JSON text (or as an already-decoded mapping, if a
    driver hands one back); a host with no labels produces ``NULL``. Anything
    else is an empty mapping, because a malformed label set must not turn the
    fleet list into a 500.
    """
    if isinstance(raw, Mapping):
        return {str(key): str(value) for key, value in raw.items()}
    if isinstance(raw, str) and raw:
        try:
            decoded = json.loads(raw)
        except json.JSONDecodeError:
            return {}
        if isinstance(decoded, Mapping):
            return {str(key): str(value) for key, value in decoded.items()}
    return {}


def _host_read(row: Any) -> HostRead:
    """Build a :class:`HostRead` from one row of the fleet or detail projection.

    The row names ``id``, ``name``, ``status``, ``last_report_at``,
    ``report_interval_seconds``, ``clock_offset_ms``, ``agent_version``,
    ``token_last_four``, ``token_created_at``, ``token_revoked_at``,
    ``open_alerts`` and ``labels``. ``last_report_at`` and ``clock_offset_ms``
    travel verbatim — the age and the ``clock_skew`` warning are derived by the
    client from those two numbers (plan 0.4.6). The three token members are the
    stored last four characters and timestamps the Settings token panel shows
    (plan 0.7.5); each is ``None`` for a host that has no ``host_tokens`` row.
    """
    return HostRead.model_validate(
        {
            "id": row.id,
            "name": row.name,
            "status": row.status,
            "last_report_at": row.last_report_at,
            "report_interval_seconds": row.report_interval_seconds,
            "clock_offset_ms": row.clock_offset_ms,
            "agent_version": row.agent_version,
            "token_last_four": row.token_last_four,
            "token_created_at": row.token_created_at,
            "token_revoked_at": row.token_revoked_at,
            "open_alerts": int(row.open_alerts or 0),
            "labels": _decode_labels(row.labels),
        }
    )


def _parse_label_filter(label: str) -> tuple[str, str]:
    """Split a ``key=value`` label filter into its two halves, or refuse it.

    The split is on the first ``=`` only, because a label value may contain one.
    An empty key names nothing and is refused with the same fixed message as a
    filter without an ``=`` at all.
    """
    key, separator, value = label.partition("=")
    if not separator or not key:
        raise AppError(
            code=ErrorCode.validation_error,
            message=_LABEL_FILTER_RULE,
            status_code=422,
        )
    return key, value


def _validated_status_filter(status: str) -> str:
    """Return ``status`` when it is one of the six host statuses, else refuse it."""
    if status not in _ALLOWED_STATUSES:
        raise AppError(
            code=ErrorCode.validation_error,
            message=_STATUS_FILTER_RULE,
            status_code=422,
        )
    return status


def _validated_log_path(path: str, allowed_root: str) -> str:
    """Validate ``path`` against ``allowed_root`` and answer ``422`` on a refusal.

    ``app.security.allowlist.validate_log_path`` is the one implementation of the
    rule (absolute, normalised, inside the root on a path boundary and again on
    the resolved paths); its refusal carries ``validation_error`` with a
    ``400``, which this router raises as the ``422`` every other validation
    failure of the API answers with.
    """
    try:
        return validate_log_path(path, allowed_root)
    except AppError as error:
        raise AppError(
            code=error.code,
            message=error.message,
            status_code=422,
            details=dict(error.details),
        ) from error


async def _get_host(session: AsyncSession, host_id: str, *, for_update: bool = False) -> Host:
    """Return the host row ``host_id`` names, or refuse with ``404 not_found``.

    A single-host write path: the row itself is what the handler mutates, so the
    entity is selected rather than the fleet projection of named columns.

    ``host_id`` passes :func:`app.schemas.common.validated_host_id` first, so an
    id that is not a 26-character uppercase ULID answers ``422 invalid_host_id``
    with a fixed message instead of being compared against the column; only a
    well-formed id that names no row answers ``404 not_found``.

    ``for_update`` claims the row for the rest of the transaction. ``delete_host``,
    ``update_host`` and ``rotate_agent_token`` take it, and so do the five host-subresource
    writers ``create_log_source``, ``update_log_source``, ``create_service_check``,
    ``update_service_check`` and ``delete_service_check``, because each one destroys or
    writes the host row or a row a host delete cascades — the ``log_sources`` and
    ``service_checks`` rows those writers insert, update and delete carry an ``ON DELETE
    CASCADE`` foreign key to ``hosts.id``: a request that claims the same row while the first
    is still working waits here, and once the first commits, a row it removed leaves nothing
    to lock — the same ``404 not_found`` a request that came too late answers, where a write
    meeting a row the cascade has removed would raise ``StaleDataError`` or an integrity error
    and answer ``500 internal_error``. Every read-only caller reads the row without a lock,
    so a delete never blocks a read past the statement itself.
    """
    host_id = validated_host_id(host_id)
    statement = select(Host).where(Host.id == host_id)
    if for_update:
        statement = statement.with_for_update(of=Host)
    host = (await session.execute(statement)).scalar_one_or_none()
    if host is None:
        raise _host_not_found(host_id)
    return host


async def _read_host(session: AsyncSession, host_id: str) -> HostRead | None:
    """Read one host through the fleet projection, or ``None`` when it is gone.

    A row that was found also marks the host known to the realtime hub, so a
    browser that has just read the host can subscribe to ``host:<id>`` without
    waiting for the agent's next report.
    """
    rows = (await session.execute(_fleet_statement().where(Host.id == host_id))).all()
    if not rows:
        return None
    realtime.hub.mark_host_known(host_id)
    return _host_read(rows[0])


def _fleet_statement() -> Any:
    """Return the single statement that lists hosts with token metadata, labels and alert count."""
    return select(
        *_HOST_COLUMNS,
        _TOKEN_LAST_FOUR.label("token_last_four"),
        _TOKEN_CREATED_AT.label("token_created_at"),
        _TOKEN_REVOKED_AT.label("token_revoked_at"),
        _OPEN_ALERTS.label("open_alerts"),
        _LABELS.label("labels"),
    )


async def _read_host_detail(
    session: AsyncSession, host_id: str
) -> tuple[HostRead, dict[str, int]] | None:
    """Read one host's summary and its four counts in a single statement.

    Returns ``None`` when the id names no host. The counts are the ones the host
    header shows (plan 0.7.3): ``open_alerts``, ``services``, ``deployments`` and
    ``log_sources`` — each a correlated subquery over the row's own ``host_id``,
    so a host with forty services still answers one statement. The host's token
    metadata is read in the same statement, as the fleet list reads it. A row that
    was found also marks the host known to the realtime hub, as ``_read_host`` does.
    """
    row = (
        await session.execute(
            select(
                *_HOST_COLUMNS,
                _TOKEN_LAST_FOUR.label("token_last_four"),
                _TOKEN_CREATED_AT.label("token_created_at"),
                _TOKEN_REVOKED_AT.label("token_revoked_at"),
                _OPEN_ALERTS.label("open_alerts"),
                _LABELS.label("labels"),
                _SERVICES.label("services"),
                _LOG_SOURCE_COUNT.label("log_sources"),
                _DEPLOYMENT_COUNT.label("deployments"),
            ).where(Host.id == host_id)
        )
    ).first()
    if row is None:
        return None
    realtime.hub.mark_host_known(host_id)
    counts = {
        "open_alerts": int(row.open_alerts or 0),
        "services": int(row.services or 0),
        "deployments": int(row.deployments or 0),
        "log_sources": int(row.log_sources or 0),
    }
    return _host_read(row), counts


# ------------------------------------------------------------------- latest metric samples


def _flux_values(record: object) -> Mapping[str, Any]:
    """Return a Flux record's columns as a mapping, or an empty one for anything else.

    A ``FluxRecord`` exposes its row as ``values``: the record's own columns
    (``_time``, ``_value``, ``_field``) beside every tag the query kept. Reading
    that mapping is the one shape both the real client and a test double produce.
    """
    values = getattr(record, "values", None)
    if isinstance(values, Mapping):
        return values
    return {}


def _flux_time(values: Mapping[str, Any]) -> datetime | None:
    """Return the sample time of a Flux record as an aware UTC datetime."""
    moment = values.get("_time")
    if not isinstance(moment, datetime):
        return None
    if moment.tzinfo is None or moment.utcoffset() is None:
        return moment.replace(tzinfo=UTC)
    return moment.astimezone(UTC)


def _flux_number(values: Mapping[str, Any]) -> float | None:
    """Return the numeric value of a Flux record, or ``None`` when it is not one.

    A boolean is refused explicitly — ``isinstance(True, int)`` is ``True`` — and
    a non-finite value is dropped, so no point can carry a number JSON cannot
    represent (the rule ``app.schemas.metrics.SeriesPoint`` applies to charts).
    """
    raw = values.get("_value")
    if isinstance(raw, bool) or not isinstance(raw, (int, float)):
        return None
    number = float(raw)
    return number if math.isfinite(number) else None


def _newest_by_series(
    records: Sequence[Any], field: str, tags: tuple[str, ...]
) -> dict[tuple[str, ...], tuple[datetime, float]]:
    """Return the newest sample of ``field`` for each combination of ``tags``.

    The tag tuple is the series identity: empty for the whole-host cpu and memory
    families, the mount path for a filesystem, the interface name for a network
    interface. A record of another field or a malformed one is skipped rather
    than failing the summary.
    """
    newest: dict[tuple[str, ...], tuple[datetime, float]] = {}
    for record in records:
        values = _flux_values(record)
        if values.get("_field") != field:
            continue
        moment = _flux_time(values)
        number = _flux_number(values)
        if moment is None or number is None:
            continue
        key = tuple(str(values.get(tag) or "") for tag in tags)
        current = newest.get(key)
        if current is None or moment >= current[0]:
            newest[key] = (moment, number)
    return newest


def _latest_sample(
    series: Mapping[tuple[str, ...], tuple[datetime, float]],
) -> tuple[datetime, float] | None:
    """Return the newest sample across every series of one field."""
    latest: tuple[datetime, float] | None = None
    for moment, value in series.values():
        if latest is None or moment >= latest[0]:
            latest = (moment, value)
    return latest


def _summarise_samples(
    cpu_records: Sequence[Any],
    mem_records: Sequence[Any],
    disk_records: Sequence[Any],
    net_records: Sequence[Any],
) -> HostLatestMetrics:
    """Reduce the four families' recent records to the host summary's numbers.

    The headline values are the ones :class:`~app.schemas.hosts.HostLatestMetrics`
    names: CPU utilisation as ``100 - usage_idle`` (the aggregate the agent
    reports under ``cpu-total``), memory as ``used_percent``, disk as the fullest
    filesystem's ``used_percent`` and the two network rates as the sums over
    interfaces. ``collected_at`` is the newest sample time any of them came from,
    so a summary with no sample anywhere carries no timestamp either.
    """
    moments: list[datetime] = []

    idle = _latest_sample(_newest_by_series(cpu_records, "usage_idle", ()))
    cpu_percent: float | None = None
    if idle is not None:
        cpu_percent = 100.0 - idle[1]
        moments.append(idle[0])

    memory = _latest_sample(_newest_by_series(mem_records, "used_percent", ()))
    mem_percent: float | None = None
    if memory is not None:
        mem_percent = memory[1]
        moments.append(memory[0])

    disks = _newest_by_series(disk_records, "used_percent", ("path",))
    disk_latest = _latest_sample(disks)
    disk_percent: float | None = None
    if disk_latest is not None:
        disk_percent = max(value for _, value in disks.values())
        moments.append(disk_latest[0])

    received = _newest_by_series(net_records, "recv_bps", ("interface",))
    received_latest = _latest_sample(received)
    net_recv_bps: float | None = None
    if received_latest is not None:
        net_recv_bps = sum(value for _, value in received.values())
        moments.append(received_latest[0])

    sent = _newest_by_series(net_records, "sent_bps", ("interface",))
    sent_latest = _latest_sample(sent)
    net_sent_bps: float | None = None
    if sent_latest is not None:
        net_sent_bps = sum(value for _, value in sent.values())
        moments.append(sent_latest[0])

    return HostLatestMetrics(
        collected_at=max(moments) if moments else None,
        cpu_percent=cpu_percent,
        mem_percent=mem_percent,
        disk_percent=disk_percent,
        net_recv_bps=net_recv_bps,
        net_sent_bps=net_sent_bps,
    )


async def _latest_metrics(host_id: str) -> HostLatestMetrics:
    """Read the newest sample per metric family over the last ten minutes.

    Four raw reads through :func:`app.influx.queries.metric_query` — one per
    family, because a family is all a chart or a summary needs and the query
    builder owns the measurement, the tags and the bucket. The four reads are
    independent, so they are issued concurrently and the summary costs one store
    round trip rather than four in sequence (the store client is documented safe
    to share across coroutines on one event loop, ``app.influx.client``).

    A ``storage_unavailable`` failure is answered with an empty summary rather
    than an error: the host summary must still render its status, counts and
    last-report age while the time-series store is away (plan 0.14.1). Any other
    error propagates, because nothing else here can happen and hiding it would
    hide a defect.
    """
    stop = _now()
    start = stop - _LATEST_METRICS_WINDOW
    store = get_influx()
    # Every query is rendered before any read starts: ``metric_query`` validates
    # the host id and the window, so a refusal there raises with no coroutine
    # left un-awaited behind it.
    cpu_query = metric_query("cpu", host_id, start, stop, Resolution.raw)
    mem_query = metric_query("mem", host_id, start, stop, Resolution.raw)
    disk_query = metric_query("disk", host_id, start, stop, Resolution.raw)
    net_query = metric_query("net", host_id, start, stop, Resolution.raw)
    results = await asyncio.gather(
        store.query(cpu_query),
        store.query(mem_query),
        store.query(disk_query),
        store.query(net_query),
        return_exceptions=True,
    )
    records: list[list[Any]] = []
    for result in results:
        if isinstance(result, BaseException):
            if isinstance(result, AppError) and result.code is ErrorCode.storage_unavailable:
                logger.info(
                    "host summary answered without latest metrics: time-series store unavailable",
                    extra={"host_id": host_id},
                )
                return HostLatestMetrics()
            raise result
        records.append(result)
    cpu_records, mem_records, disk_records, net_records = records
    return _summarise_samples(cpu_records, mem_records, disk_records, net_records)


# ----------------------------------------------------------------- fleet summary read

# Whole-host CPU utilisation is a percentage, so the idle complement sums to 100
# — the derivation `_summarise_samples` applies to the newest sample.
_FLEET_CPU_TOTAL_BASE: Final[float] = 100.0

# The one CPU field the fleet summary's newest-sample and trend reads carry,
# named as the column records are matched on rather than as query text: the
# measurements, fields and tag predicates of the Flux strings live in
# `app.influx.fleet_queries`.
_FLEET_CPU_FIELD: Final[str] = "usage_idle"


def _summary_statement() -> Any:
    """Return the single statement listing the fleet summary's hosts and its size.

    The fleet projection of :func:`_fleet_statement` plus one scalar subquery
    carrying the size of the whole fleet: the summary states both the rows in
    view and the fleet they were filtered from, and the count before the label
    and status filters is the same number on every row, so one statement answers
    both.
    """
    fleet_total = select(func.count()).select_from(Host).scalar_subquery()
    return _fleet_statement().add_columns(fleet_total.label("fleet_total"))


def _records_by_host(records: Sequence[Any]) -> dict[str, list[Any]]:
    """Group one fleet-wide query's records by the ``host_id`` column they carry.

    The fleet queries keep ``host_id`` on every record precisely so a record can
    be attributed to its host here. A record whose host column is missing, empty
    or not text names no host and is dropped rather than failing the summary.
    """
    grouped: dict[str, list[Any]] = {}
    for record in records:
        values = _flux_values(record)
        host_id = values.get("host_id")
        if not isinstance(host_id, str) or not host_id:
            continue
        grouped.setdefault(host_id, []).append(record)
    return grouped


def _trend_points(records: Sequence[Any]) -> list[SeriesPoint]:
    """Return one host's whole-host CPU utilisation points, ordered by time.

    Each point is ``100 - usage_idle``, the derivation the newest-sample summary
    uses, for every record carrying a timestamp and a finite value. A record of
    another field, without a usable time or without a finite value is dropped, so
    no point can carry a number JSON cannot represent. The points are sorted by
    time because the rows of one fleet-wide query arrive interleaved across hosts.
    """
    points: list[tuple[datetime, float]] = []
    for record in records:
        values = _flux_values(record)
        if values.get("_field") != _FLEET_CPU_FIELD:
            continue
        moment = _flux_time(values)
        number = _flux_number(values)
        if moment is None or number is None:
            continue
        points.append((moment, _FLEET_CPU_TOTAL_BASE - number))
    points.sort(key=lambda point: point[0])
    return points


def _summarise_fleet_metrics(
    host_ids: Sequence[str],
    cpu_records: Sequence[Any],
    mem_records: Sequence[Any],
    disk_records: Sequence[Any],
    trend_records: Sequence[Any],
) -> dict[str, HostSummaryMetrics]:
    """Reduce the four fleet-wide reads to one metric summary per host.

    The numbers are the ones :class:`~app.schemas.hosts.HostSummaryMetrics` names,
    derived exactly as :func:`_summarise_samples` derives the host detail
    summary's: ``cpu_percent`` is the newest cpu sample's ``100 - usage_idle``,
    ``mem_percent`` the newest ``used_percent``, ``disk_percent`` the fullest
    filesystem's newest ``used_percent`` across paths, and ``collected_at`` the
    newest of those three sample times. ``cpu_trend`` is the whole window's
    ``usage_idle`` points in time order, complemented to utilisation.

    A host the fleet queries returned no record for is answered with an empty
    summary — nulls and an empty trend — which is what a host that has never
    reported looks like.
    """
    cpu_by_host = _records_by_host(cpu_records)
    mem_by_host = _records_by_host(mem_records)
    disk_by_host = _records_by_host(disk_records)
    trend_by_host = _records_by_host(trend_records)

    summaries: dict[str, HostSummaryMetrics] = {}
    for host_id in host_ids:
        moments: list[datetime] = []

        idle = _latest_sample(_newest_by_series(cpu_by_host.get(host_id, ()), "usage_idle", ()))
        cpu_percent: float | None = None
        if idle is not None:
            cpu_percent = _FLEET_CPU_TOTAL_BASE - idle[1]
            moments.append(idle[0])

        memory = _latest_sample(_newest_by_series(mem_by_host.get(host_id, ()), "used_percent", ()))
        mem_percent: float | None = None
        if memory is not None:
            mem_percent = memory[1]
            moments.append(memory[0])

        disks = _newest_by_series(disk_by_host.get(host_id, ()), "used_percent", ("path",))
        disk_latest = _latest_sample(disks)
        disk_percent: float | None = None
        if disk_latest is not None:
            disk_percent = max(value for _, value in disks.values())
            moments.append(disk_latest[0])

        summaries[host_id] = HostSummaryMetrics(
            collected_at=max(moments) if moments else None,
            cpu_percent=cpu_percent,
            mem_percent=mem_percent,
            disk_percent=disk_percent,
            cpu_trend=_trend_points(trend_by_host.get(host_id, ())),
        )
    return summaries


async def _fleet_metrics(
    host_ids: Sequence[str],
    start: datetime,
    stop: datetime,
    now: datetime,
) -> dict[str, HostSummaryMetrics]:
    """Read the four fleet-wide queries that summarise every host at once.

    The number of store reads is fixed at four however many hosts are in view —
    cpu, memory and disk newest samples over the last ten minutes on the raw
    bucket, and one CPU trend over the caller's window at the resolution
    :func:`app.influx.queries.choose_resolution` picks for it — so the fleet
    overview's time-series cost no longer grows with the size of the fleet. The
    four reads are independent, so they are issued concurrently (the store client
    is documented safe to share across coroutines on one event loop,
    ``app.influx.client``).

    A ``storage_unavailable`` failure from any read is answered with an empty
    mapping rather than an error: every row then carries an empty
    :class:`~app.schemas.hosts.HostSummaryMetrics`, so the fleet table, its status
    counts and its last-report ages still render while the time-series store is
    away (the rule ``GET /hosts/{id}`` applies, plan 0.14.1). Any other error
    propagates, because nothing else here can happen and hiding it would hide a
    defect.
    """
    latest_start = now - _LATEST_METRICS_WINDOW
    resolution = choose_resolution(start, stop, now=now)
    # Every query is rendered before any read starts: the builders validate the
    # host ids, the family and the window, so a refusal there raises with no
    # coroutine left un-awaited behind it.
    cpu_query = fleet_latest_query("cpu", host_ids, latest_start, now)
    mem_query = fleet_latest_query("mem", host_ids, latest_start, now)
    disk_query = fleet_latest_query("disk", host_ids, latest_start, now)
    trend_query = fleet_trend_query(host_ids, start, stop, resolution)
    store = get_influx()
    results = await asyncio.gather(
        store.query(cpu_query),
        store.query(mem_query),
        store.query(disk_query),
        store.query(trend_query),
        return_exceptions=True,
    )
    for result in results:
        if isinstance(result, BaseException) and (
            not isinstance(result, AppError) or result.code is not ErrorCode.storage_unavailable
        ):
            # Any failure that is not the store being away is unexpected here, so
            # it propagates rather than joining the degraded answer.
            raise result
    records: list[list[Any]] = []
    for result in results:
        if isinstance(result, BaseException):
            logger.info(
                "fleet summary answered without metrics: time-series store unavailable",
                extra={"host_count": len(host_ids)},
            )
            return {}
        records.append(result)
    cpu_records, mem_records, disk_records, trend_records = records
    return _summarise_fleet_metrics(host_ids, cpu_records, mem_records, disk_records, trend_records)


# --------------------------------------------------------------- agent configuration push


def _log_source_sizes(host_id: str) -> dict[int, int]:
    """Map a configured log source id to the size the agent last reported for it.

    The size has no column (plan 0.7.2): it is a file fact the agent reports in
    its inventory, and the inventory cache ``app.services.topology`` holds for
    each host's latest report is the only place it lives — read through the
    module's public ``latest_inventory`` accessor rather than its private map. A
    source the host has not reported since it was configured has no entry and
    renders ``last_seen_size`` as null.
    """
    inventory = topology.latest_inventory(host_id)
    if inventory is None:
        return {}
    sizes: dict[int, int] = {}
    for source in inventory.log_sources:
        try:
            source_id = int(source.id)
        except ValueError:
            # The agent names a source by the id it was pushed; a non-numeric one
            # is a source this table never issued, so it maps onto nothing.
            continue
        sizes[source_id] = source.size_bytes
    return sizes


def _log_source_read(
    source: LogSource,
    sizes: Mapping[int, int],
    refusals: Mapping[str, str],
) -> LogSourceRead:
    """Build the response for one configured log source.

    ``sizes`` maps a source id to the file size the agent last reported for it and
    ``refusals`` maps a source id — as the pushed configuration named it, which is
    the row's own id in decimal — to the agent's refusal text from the host's last
    ``config.sync`` push. Both are keyless facts with no column, so a source the
    agent has neither read nor refused renders both as ``None``.
    """
    return LogSourceRead(
        id=source.id,
        name=source.name,
        path=source.path,
        allowed_root=source.allowed_root,
        enabled=source.enabled,
        last_seen_size=sizes.get(source.id),
        rejection_reason=refusals.get(str(source.id)),
    )


def _config_sync_status(host_id: str) -> ConfigSyncStatus | None:
    """Map the outcome of ``host_id``'s last ``config.sync`` push to its response model.

    ``None`` when this backend process has recorded no push outcome for the host —
    the ordinary state before its first configuration write, and the only reading
    that means "not known" rather than "accepted". The refusals keep the agent's
    own bounded text and nothing else (plan 0.14.1).
    """
    outcome = config_sync.outcome_for(host_id)
    if outcome is None:
        return None
    return ConfigSyncStatus(
        status=outcome.status,
        at=outcome.at,
        rejected=[
            ConfigSyncRejection(
                list=entry.list,
                index=entry.index,
                id=entry.id,
                reason=entry.reason,
            )
            for entry in outcome.rejected
        ],
        error=outcome.error,
    )


async def _agent_config_payload(session: AsyncSession, host_id: str) -> dict[str, Any]:
    """Assemble the host's effective agent configuration as the agent decodes it.

    The three lists are the managed configuration ``Config.ApplySync`` replaces
    wholesale, so every push carries all three — a missing key would clear that
    list on the host. The member names are the agent's ``SyncPayload`` field tags
    (``agent/internal/config/config.go``), which its decoder reads with unknown
    fields refused:

    * ``log_sources`` — ``id``, ``path`` and ``allowed_roots``. Only the enabled
      sources travel: the agent has no enabled flag, and a source left out of the
      list is a source it stops following, which is exactly what disabling one
      means.
    * ``deployment_targets`` — the seven fields of the stored target.
    * ``service_checks`` — ``id`` plus the check itself; the agent requires a
      non-empty id or name to identify a check, and the database id is the only
      stable one this side has.
    """
    sources = (
        await session.execute(
            select(LogSource.id, LogSource.path, LogSource.allowed_root)
            .where(LogSource.host_id == host_id, LogSource.enabled.is_(True))
            .order_by(LogSource.name, LogSource.id)
        )
    ).all()
    checks = (
        await session.execute(
            select(
                ServiceCheck.id,
                ServiceCheck.kind,
                ServiceCheck.target,
                ServiceCheck.port,
                ServiceCheck.path,
                ServiceCheck.interval_seconds,
            )
            .where(ServiceCheck.host_id == host_id)
            .order_by(ServiceCheck.id)
        )
    ).all()
    targets = (
        await session.execute(
            select(
                DeploymentTarget.id,
                DeploymentTarget.repo_path,
                DeploymentTarget.remote,
                DeploymentTarget.branch,
                DeploymentTarget.service_kind,
                DeploymentTarget.service_name,
                DeploymentTarget.compose_file,
            )
            .where(DeploymentTarget.host_id == host_id)
            .order_by(DeploymentTarget.id)
        )
    ).all()
    return {
        "log_sources": [
            {"id": str(row.id), "path": row.path, "allowed_roots": [row.allowed_root]}
            for row in sources
        ],
        "deployment_targets": [
            {
                "id": str(row.id),
                "repo_path": row.repo_path,
                "remote": row.remote,
                "branch": row.branch,
                "service_kind": row.service_kind,
                "service_name": row.service_name,
                "compose_file": row.compose_file or "",
            }
            for row in targets
        ],
        "service_checks": [
            {
                "id": str(row.id),
                "kind": row.kind,
                "target": row.target,
                "port": row.port or 0,
                "path": row.path or "",
                "interval_seconds": row.interval_seconds,
            }
            for row in checks
        ],
    }


async def push_config_sync(session: AsyncSession, host: Host) -> bool:
    """Send ``host``'s effective agent configuration as one ``config.sync`` frame.

    Returns ``True`` when the agent acknowledged the push and ``False`` when the
    push did not get through. Every caller has already committed the change, so
    any push failure is logged as a warning and answered ``False``: the stored
    change stands, and the agent applies it on its next sync (plan 0.4.2). An
    offline host is the ordinary case — there is no channel to push to yet — and
    is answered ``False`` without a warning. Any other ``AppError`` (the agent
    refused the frame, did not answer within ``_CONFIG_SYNC_TIMEOUT``, or the send
    failed) is a warning naming the host and the error code, never the frame's
    payload or a token (plan 0.14.1). A failure that is not an ``AppError`` is a
    defect rather than a push failure, so it propagates.

    The agent's answer is recorded in ``app.services.config_sync`` either way, so
    a refusal is visible where the stored configuration is read:
    :func:`_config_sync_status` answers the outcome on ``GET /hosts/{id}``, and the
    log-source and deployment-target reads mark the refused rows. The agent anchors
    every pushed path to what its local ``agent.yaml`` grants and refuses only the
    entries outside those grants, applying the rest (plan 0.4.3), so an accepted
    push whose answer carries refusals is recorded as ``partial`` and logged as one
    warning naming the host and the number of refused entries — never a path and
    never the payload. A push that failed whole is recorded as ``failed`` with its
    bounded error line.

    The frame's id is minted here: ``config_sync_frame`` carries none because a
    ``config.sync`` frame is identified by its type alone, while the registry
    correlates the agent's ``response`` with the id it echoed (plan 0.4.5's
    request/response pairing).
    """
    payload = await _agent_config_payload(session, host.id)
    frame = config_sync_frame(payload)
    frame.id = new_ulid()
    try:
        answer = await registry.request(host.id, frame, timeout=_CONFIG_SYNC_TIMEOUT)
    except AppError as error:
        if error.code is ErrorCode.agent_offline:
            # No control channel right now: the ordinary case for a host that is
            # momentarily disconnected, whose agent syncs on reconnect (plan 0.4.2).
            return False
        # The change is already committed, so a push the agent refused or never
        # answered must not turn a stored write into a failed request — a retry
        # of the same write would collide with the row it stored. The line carries
        # the host and the code, never the frame's payload or any credential.
        config_sync.record_failed(host.id, error.message)
        logger.warning(
            "config.sync push failed for host_id=%s: code=%s",
            host.id,
            error.code,
            extra={"host_id": host.id, "error_code": str(error.code)},
        )
        return False
    outcome = config_sync.record_applied(host.id, answer.payload)
    if outcome.status == config_sync.STATUS_PARTIAL:
        # The push landed and the agent refused some of its entries. The line
        # names the host and how many entries were refused; the reasons are kept
        # in the recorded outcome for the reads that surface them, so no path and
        # no payload text reaches this log record (plan 0.14.1).
        logger.warning(
            "config.sync push accepted with refused entries for host_id=%s: %d entry(ies)",
            host.id,
            len(outcome.rejected),
            extra={"host_id": host.id, "rejected": len(outcome.rejected)},
        )
    return True


def _end_tail_streams(host_id: str, source_id: int) -> int:
    """End every live tail stream of a removed source and log how many were told.

    ``app.services.logs.notify_source_removed`` answers the number of open
    ``WS /api/v1/logs/tail`` streams it ended; the count is logged beside the host
    and source it belongs to, and no line here names any log content or credential
    (plan 0.14.1). A source nobody is tailing answers zero and is still logged, so
    the record shows the removal reached the router.
    """
    ended = log_service.notify_source_removed(host_id, source_id)
    logger.info(
        "log tail streams ended for removed source: %d stream(s)",
        ended,
        extra={"host_id": host_id, "source_id": source_id},
    )
    return ended


# --------------------------------------------------------------------------- host routes


@router.get("", response_model=list[HostRead])
async def list_hosts(
    session: deps.SessionDep,
    _viewer: deps.ViewerDep,
    label: str | None = Query(
        default=None,
        description="Exact label filter written as key=value.",
    ),
    status: str | None = Query(
        default=None,
        description="One of the six host status values.",
    ),
) -> list[HostRead]:
    """List the fleet, with each host's token metadata, labels and count of open alerts.

    One statement for the page, whatever its size: the token metadata, the alert
    count and the labels are correlated subqueries of the host row rather than a
    query per host (no N+1). The three token members are the stored last four
    characters and the two timestamps (plan 0.7.5), never the digest. ``label``
    filters on the exact ``key=value`` pair through a join on the ``(host_id,
    key)`` primary key of ``host_labels``, so a host matches at most once;
    ``status`` is refused with ``422`` unless it is one of the six stored values
    (plan 0.7.2). ``last_report_at`` and ``clock_offset_ms`` travel verbatim —
    the last-report age and the clock-skew warning are derived by the client from
    those numbers (plan 0.4.6).

    The answer carries at most ``_MAX_HOST_ROWS`` (1000) hosts: plan 0.7.3
    publishes the fleet list as one flat array with no pagination, so the ceiling
    is what bounds a single read.
    """
    statement = _fleet_statement()
    if label is not None:
        key, value = _parse_label_filter(label)
        statement = statement.join(
            HostLabel,
            sa.and_(
                HostLabel.host_id == Host.id,
                HostLabel.key == key,
                HostLabel.value == value,
            ),
        )
    if status is not None:
        statement = statement.where(Host.status == _validated_status_filter(status))
    statement = statement.order_by(Host.name, Host.id).limit(_MAX_HOST_ROWS)
    rows = (await session.execute(statement)).all()
    hosts = [_host_read(row) for row in rows]
    # Every host the list returns is one the dashboard can open, so the hub is told
    # each exists: subscribing to ``host:<id>`` must not depend on the host having
    # reported since the process started, whose known-host cache is memory only.
    for host in hosts:
        realtime.hub.mark_host_known(host.id)
    return hosts


@router.get("/summary", response_model=HostSummaryList)
async def fleet_summary(
    session: deps.SessionDep,
    _viewer: deps.ViewerDep,
    label: str | None = Query(
        default=None,
        description="Exact label filter written as key=value.",
    ),
    status: str | None = Query(
        default=None,
        description="One of the six host status values.",
    ),
    from_: str | None = Query(
        default=None,
        alias="from",
        description="Window start: an ISO-8601 timestamp or a relative look-back such as -1h.",
    ),
    to: str | None = Query(
        default=None,
        description="Window end as an ISO-8601 timestamp; absent, it ends at now.",
    ),
) -> HostSummaryList:
    """List the fleet with each host's newest samples and its CPU trend.

    The fleet overview's one aggregate read: the hosts ``GET /hosts`` lists —
    same filters, same order, same ceiling, same projection — each carrying the
    newest cpu, memory and disk sample and the CPU trend its row's sparkline
    draws. The host rows are one SQL statement, whatever the fleet's size, and
    the time series are four concurrent fleet-wide store reads whatever the
    number of hosts (``app.influx.fleet_queries``), so neither count grows with
    the fleet.

    ``total`` is the size of the whole fleet before ``label`` and ``status``
    narrow the rows, so the header states both numbers from this one response. A
    filter that matches nothing answers ``total`` all the same, read with one
    extra count when no row carries it; an empty filtered fleet issues no store
    read at all, because there is no host to summarise.

    ``from`` and ``to`` are the trend window, parsed by
    :func:`app.influx.queries.parse_window`: relative look-backs or ISO-8601
    timestamps, both absent is the six-hour default, and an invalid window is
    ``422 invalid_range``. The resolution is chosen from the window by
    :func:`app.influx.queries.choose_resolution` and is never a request
    parameter.

    A ``storage_unavailable`` failure leaves every row's metrics empty and the
    answer ``200``, the rule ``GET /hosts/{id}`` applies, so the fleet table
    still renders while the time-series store is away (plan 0.14.1).
    """
    now = _now()
    start, stop = parse_window(from_, to, now=now)

    statement = _summary_statement()
    if label is not None:
        key, value = _parse_label_filter(label)
        statement = statement.join(
            HostLabel,
            sa.and_(
                HostLabel.host_id == Host.id,
                HostLabel.key == key,
                HostLabel.value == value,
            ),
        )
    if status is not None:
        statement = statement.where(Host.status == _validated_status_filter(status))
    statement = statement.order_by(Host.name, Host.id).limit(_MAX_HOST_ROWS)
    rows = (await session.execute(statement)).all()

    hosts = [_host_read(row) for row in rows]
    if rows:
        total = int(rows[0].fleet_total or 0)
    else:
        # No row carries the fleet size when the filter matched nothing, so the
        # one count is read on its own: the header still states the fleet's size.
        total = int((await session.execute(select(func.count()).select_from(Host))).scalar_one())

    # Every host the summary returns is one the dashboard can open, so the hub is
    # told each exists, exactly as `list_hosts` does for the fleet list.
    for host in hosts:
        realtime.hub.mark_host_known(host.id)

    metrics: dict[str, HostSummaryMetrics] = {}
    if hosts:
        metrics = await _fleet_metrics([host.id for host in hosts], start, stop, now)
    return HostSummaryList(
        total=total,
        hosts=[
            HostSummaryRow(host=host, metrics=metrics.get(host.id, HostSummaryMetrics()))
            for host in hosts
        ],
    )


@router.post("", response_model=HostCreated, status_code=201)
async def create_host(
    body: HostCreate,
    session: deps.SessionDep,
    _actor: deps.AdminDep,
) -> HostCreated:
    """Enrol a host and return its one-time agent token.

    The host is created before its agent runs (plan 0.4.2): the row starts
    ``pending``, the token is minted once and only its argon2id digest and last
    four characters are stored, and the plaintext leaves the API in this response
    and nowhere else — rotation is the only way to obtain another. The returned
    host carries the token's non-secret metadata (the same last four characters,
    the creation instant written on the row and a null revocation) so it reads as
    the fleet list's ``HostRead`` will (plan 0.7.5). The name rule is enforced by
    ``HostCreate``, which hands the value to
    ``app.security.allowlist.validate_host_name``; a name already taken is
    ``409 conflict``, checked before the insert and again if a concurrent request
    wins the race on the unique index. The created host is marked known to the
    realtime hub once the row has committed, so a dashboard can subscribe to
    ``host:<id>`` before the agent has reported.
    """
    clash = (await session.execute(select(Host.id).where(Host.name == body.name))).first()
    if clash is not None:
        raise _conflict(_HOST_NAME_CONFLICT, name=body.name)

    host_id = new_ulid()
    host = Host(
        id=host_id,
        name=body.name,
        status=HostStatus.pending.value,
        report_interval_seconds=_DEFAULT_REPORT_INTERVAL_SECONDS,
    )
    minted = await asyncio.to_thread(mint_agent_token)
    # One instant for the token row's creation time and the response's
    # ``token_created_at``: the column's server default would leave this response
    # naming an instant the row does not hold, and the two must agree.
    created_at = _now()
    try:
        # The host is flushed first so the token row's foreign key names a row the
        # database already holds, whichever order the unit of work would pick.
        session.add(host)
        await session.flush()
        session.add(
            HostToken(
                host_id=host_id,
                token_hash=minted.token_hash,
                last_four=minted.last_four,
                created_at=created_at,
            )
        )
        if body.labels:
            session.add_all(
                HostLabel(host_id=host_id, key=key, value=value)
                for key, value in body.labels.items()
            )
        await session.commit()
    except IntegrityError as error:
        await session.rollback()
        raise _conflict(_HOST_NAME_CONFLICT, name=body.name) from error

    # After the commit, so only a host that exists is known to the hub: the dashboard
    # subscribes to ``host:<id>`` as soon as it shows the created host, before the
    # agent's first report could have marked it.
    realtime.hub.mark_host_known(host_id)
    return HostCreated(
        host=HostRead(
            id=host_id,
            name=body.name,
            status="pending",
            last_report_at=None,
            report_interval_seconds=_DEFAULT_REPORT_INTERVAL_SECONDS,
            clock_offset_ms=None,
            agent_version=None,
            token_last_four=minted.last_four,
            token_created_at=created_at,
            token_revoked_at=None,
            open_alerts=0,
            labels=dict(body.labels),
        ),
        agent_token=minted.token,
    )


@router.get("/{id}", response_model=HostDetail)
async def get_host(
    id: str,
    session: deps.SessionDep,
    _viewer: deps.ViewerDep,
) -> HostDetail:
    """Return one host's summary, its counts and its newest metric samples.

    The summary and the four counts are one statement; the newest sample per
    family is a short read from the time-series store, and a store outage leaves
    ``latest_metrics`` empty rather than failing the summary (plan 0.14.1).

    The path id is gated by :func:`app.schemas.common.validated_host_id` before
    the read: a malformed id is ``422 invalid_host_id``, while a well-formed id
    that names no host is ``404 not_found``.

    ``config_sync`` is the outcome of the host's last ``config.sync`` push as its
    agent answered it, read from the process-local record
    ``app.services.config_sync`` holds: it names the entries the agent refused
    while applying the rest, and it is ``null`` before this backend process has
    recorded any push outcome for the host.
    """
    host_id = validated_host_id(id)
    found = await _read_host_detail(session, host_id)
    if found is None:
        raise _host_not_found(host_id)
    host_read, counts = found
    latest = await _latest_metrics(host_read.id)
    return HostDetail(
        host=host_read,
        counts=counts,
        latest_metrics=latest,
        config_sync=_config_sync_status(host_read.id),
    )


@router.patch("/{id}", response_model=HostResponse)
async def update_host(
    id: str,
    body: HostUpdate,
    session: deps.SessionDep,
    _actor: deps.AdminDep,
) -> HostResponse:
    """Rename, relabel or disable a host, touching only the members sent.

    ``model_dump(exclude_unset=True)`` is what keeps a rename from rewriting the
    labels: a member the request did not mention is left exactly as it was.
    ``disabled: true`` moves the host to ``disabled`` without deleting its
    history; ``false`` restores the status its last availability interval
    records, or ``pending`` when it never had one, and clears the consecutive
    agent authentication failures counted for the host so a re-enabled host does
    not resume one failure from the revocation threshold (plan 0.4.2). While a
    host stands disabled, its agent's requests and channel handshake are refused
    at authentication by :mod:`app.api.deps`, with the token row left intact so
    ``disabled: false`` resumes the same token. Nothing here reaches the agent —
    a host's own identity and enablement are control-plane state, not agent
    configuration (plan 0.4.2). The updated host is answered under ``host``, as
    plan 0.7.3 publishes the write.

    The host row is claimed ``FOR UPDATE`` before anything is read or written, the claim
    ``delete_host`` makes, so an edit that overlaps a delete of the same host runs either
    before it or after it: a delete that commits first leaves this handler's locked read
    with no row, which answers ``404 not_found`` rather than the ``500 internal_error`` a
    write meeting a row the cascade has removed would raise (plan 0.7.3, 0.14.1).
    """
    host = await _get_host(session, id, for_update=True)
    changes = body.model_dump(exclude_unset=True)
    # Only a request that sets ``disabled`` to false re-enables the host, and only
    # that request clears the failure count below; a rename leaves it untouched.
    re_enabled = changes.get("disabled") is False

    new_name = changes.get("name")
    if isinstance(new_name, str) and new_name != host.name:
        clash = (
            await session.execute(select(Host.id).where(Host.name == new_name, Host.id != host.id))
        ).first()
        if clash is not None:
            raise _conflict(_HOST_NAME_CONFLICT, name=new_name)

    try:
        if isinstance(new_name, str) and new_name != host.name:
            host.name = new_name
        labels = changes.get("labels")
        if isinstance(labels, Mapping):
            await _replace_labels(session, host, labels)
        disabled = changes.get("disabled")
        if isinstance(disabled, bool):
            host.status = (
                HostStatus.disabled.value if disabled else await _restored_status(session, host)
            )
        await session.commit()
    except IntegrityError as error:
        await session.rollback()
        raise _conflict(_HOST_NAME_CONFLICT, name=str(changes.get("name", ""))) from error

    # Re-enabling a host starts its agent authentication from a clean count: the
    # failures recorded before belong to whatever was presented while the host was
    # failing, and carrying them over would leave the host one failure away from
    # the threshold that revokes its token in app.api.deps (plan 0.4.2).
    if re_enabled:
        auth_failures.reset(host.id)

    updated = await _read_host(session, host.id)
    if updated is None:
        raise _host_not_found(host.id)
    return HostResponse(host=updated)


@router.delete("/{id}", status_code=204, response_class=Response)
async def delete_host(
    id: str,
    session: deps.SessionDep,
    _actor: deps.AdminDep,
) -> Response:
    """Remove a host, revoke its agent token and drop it from the live channel.

    The host row is claimed ``FOR UPDATE`` before anything is read or written, so
    two deletes of one host — an administrator who presses Delete twice, or two
    administrators at once — run one after the other: the second waits for the
    first to commit, finds the row gone and answers ``404 not_found``, the answer a
    duplicate delete that arrives later gets. Without the claim both requests read
    the row, both revoke the host's one token row, and the loser's write meets a
    row the winner's cascade has already removed (plan 0.7.3, 0.14.1).

    The token is revoked before the delete so the agent's credential is dead even
    within the transaction. The host's deployments are deleted first, because
    ``deployments.target_id`` is ``ON DELETE RESTRICT`` against the
    ``deployment_targets`` rows the cascade from ``hosts.id`` would delete, and the
    host row's delete then cascades every remaining host-scoped table by foreign
    key (plan 0.7.2). The metric series stay in InfluxDB until their retention
    expires and become unreachable from the API, because no host row names them
    any more (plan 0.7.2). The host's log source ids are read before
    the delete so every live tail stream following one of them ends once the
    delete has committed, yielding its ``source removed`` end frame instead of
    holding a socket for a source that no longer exists (plan 0.10.2). The live
    control channel is closed and the topology cache, the realtime hub's
    known-host cache and the discovery module's remembered ports and process names
    forget the host once the delete has committed.
    """
    host = await _get_host(session, id, for_update=True)
    host_id = host.id
    # The revocation is a statement rather than an attribute set on the ORM row: an
    # attribute set is only sent when something else flushes, and a flush that meets
    # a token row already gone raises StaleDataError instead of answering the request.
    await session.execute(
        update(HostToken)
        .where(HostToken.host_id == host_id, HostToken.revoked_at.is_(None))
        .values(revoked_at=_now())
    )
    # Read before the delete: the cascade removes these rows, while the tail
    # streams that follow them live in process memory and can only be told by id.
    source_ids: Sequence[int] = (
        (await session.execute(select(LogSource.id).where(LogSource.host_id == host_id)))
        .scalars()
        .all()
    )
    # Deleted ahead of the host row: deployments.target_id is ON DELETE RESTRICT against
    # the deployment_targets rows the cascade from hosts.id removes, so leaving both to
    # that cascade would depend on which RI trigger PostgreSQL happens to fire first.
    await session.execute(delete(Deployment).where(Deployment.host_id == host_id))
    await session.delete(host)
    await session.commit()

    # Every log source of the host went with it, so each open tail stream ends with
    # the documented ``source removed`` frame rather than holding a dead socket.
    # Told first of the post-commit steps: the rows are already gone, and ending the
    # streams must not depend on the agent channel closing cleanly below.
    for source_id in source_ids:
        _end_tail_streams(host_id, source_id)
    # The delete has committed, so the agent's token is revoked and its next
    # request would be refused with 401. Dropping the live channel ends its open
    # streams now instead of leaving it connected until it learns that for itself.
    if registry.is_connected(host_id):
        await registry.aclose_host(host_id, reason="host deleted", code=CLOSE_HOST_RESTART)
    # The topology cache is the registry the graph is built from: without this the
    # deleted host would stay on the map until the process restarted.
    topology.forget_host(host_id)
    # The ports and process names discovery remembered for the host are process
    # state, not columns of ``services`` (plan 0.7.2), so the cascade that just
    # deleted the host's rows does not touch them: without this the deleted host's
    # detections would stay in the module's bounded map until eviction.
    discovery.forget_host(host_id)
    # The hub's known-host cache names hosts that exist: a deleted one must stop
    # being a subscribed topic the moment its row is gone.
    realtime.hub.forget_host(host_id)
    return Response(status_code=204)


@router.post("/{id}/token", response_model=AgentTokenResponse)
async def rotate_agent_token(
    id: str,
    session: deps.SessionDep,
    _actor: deps.AdminDep,
) -> AgentTokenResponse:
    """Rotate a host's agent token and return the new plaintext exactly once.

    ``host_tokens.host_id`` is unique, so the host's one row is rewritten with
    the new digest, the new last four characters and a fresh creation time, and
    any revocation is cleared; the previous token stops being accepted at the
    host's next request (plan 0.4.3, key custody). A host that somehow has no
    token row gets one, because rotation must always leave a usable credential.
    ``app.api.deps`` writes a revocation and ``hosts.status = 'auth_failed'``
    together, so rotation lifts both halves: a host left ``auth_failed`` returns
    to ``pending`` in the same transaction, where its next accepted report makes
    it ``up`` (plan 0.4.2). Every other status stands — ``disabled`` in
    particular stays ``disabled``, because only ``PATCH /hosts/{id}`` with
    ``disabled: false`` re-enables a host.

    The consecutive agent authentication failures counted for the host are cleared
    once the rotation has committed: they were counted against the superseded
    token, and one failure on the new one would otherwise reach the revocation
    threshold in ``app.api.deps`` straight away (plan 0.4.2).

    The host row is claimed ``FOR UPDATE`` before the token is minted, the claim
    ``delete_host`` makes, so a rotation that overlaps a delete of the same host runs
    either before it or after it: a delete that commits first leaves this handler's locked
    read with no row, which answers ``404 not_found`` rather than the ``500
    internal_error`` a token write meeting a row the cascade has removed would raise
    (plan 0.7.3, 0.14.1).
    """
    host = await _get_host(session, id, for_update=True)
    minted = await asyncio.to_thread(mint_agent_token)
    token_row = (
        await session.execute(select(HostToken).where(HostToken.host_id == host.id))
    ).scalar_one_or_none()
    if token_row is None:
        session.add(
            HostToken(
                host_id=host.id,
                token_hash=minted.token_hash,
                last_four=minted.last_four,
            )
        )
    else:
        token_row.token_hash = minted.token_hash
        token_row.last_four = minted.last_four
        token_row.created_at = _now()
        token_row.revoked_at = None
    # The revocation in app.api.deps sets revoked_at and hosts.status = 'auth_failed'
    # together, so clearing only the revocation would leave a host whose credential
    # works again still reading auth_failed in the dashboard, which tells an operator
    # to rotate the token it has just rotated (plan 0.4.2). 'pending' is where a new
    # host starts and where its next accepted report makes it 'up'. A host in any
    # other status keeps it: 'disabled' in particular is reversed only by PATCH
    # /hosts/{id} with disabled: false, never by a rotation.
    if host.status == HostStatus.auth_failed.value:
        host.status = HostStatus.pending.value
    await session.commit()
    # The failures counted so far belong to the token that was just replaced, so
    # the new credential starts from zero: carrying them over would leave it one
    # failure away from the threshold that revokes the row and marks the host
    # auth_failed in app.api.deps (plan 0.4.2).
    auth_failures.reset(host.id)
    return AgentTokenResponse(agent_token=minted.token)


# ---------------------------------------------------------- host log-source routes


@router.get("/{id}/log-sources", response_model=list[LogSourceRead])
async def list_log_sources(
    id: str,
    session: deps.SessionDep,
    _viewer: deps.ViewerDep,
) -> list[LogSourceRead]:
    """List the log sources configured for one host, ordered by name.

    At most ``_MAX_HOST_SUBRESOURCE_ROWS`` (200) sources are returned: plan 0.7.3
    publishes the list as a flat array with no pagination, so the ceiling bounds
    what one request reads for a host.

    Each row's ``rejection_reason`` is the agent's refusal text from the host's
    last ``config.sync`` push when that push refused the source, and ``null`` when
    it did not — the one thing that tells a source the host would not take from a
    source it simply has not read yet. The rows are built by
    ``app.services.logs.log_sources_for_host`` and only that member is filled in
    here, from the process-local record ``app.services.config_sync`` holds.
    """
    host = await _get_host(session, id)
    rows = await log_service.log_sources_for_host(
        session,
        host.id,
        sizes=_log_source_sizes(host.id),
        limit=_MAX_HOST_SUBRESOURCE_ROWS,
    )
    refusals = config_sync.rejections_for(host.id, config_sync.LIST_LOG_SOURCES)
    return [row.model_copy(update={"rejection_reason": refusals.get(str(row.id))}) for row in rows]


@router.post("/{id}/log-sources", response_model=LogSourceResponse, status_code=201)
async def create_log_source(
    id: str,
    body: LogSourceCreate,
    session: deps.SessionDep,
    _actor: deps.AdminDep,
) -> LogSourceResponse:
    """Add a log source to a host and push the host's configuration to its agent.

    ``LogSourceCreate`` has already judged the path against ``allowed_root``
    through ``app.security.allowlist.validate_log_path`` and normalised it, so the
    stored value is the normalised path and never the raw request text (plan
    0.7.2). The push is best-effort for an offline host: the row is committed
    first, and the agent applies the change when it next connects (plan 0.4.2).
    An agent that refuses the new source because its path lies outside the roots
    its local ``agent.yaml`` grants answers the push with the refusal, which
    ``push_config_sync`` records and this response repeats on the source's
    ``rejection_reason`` — so the row that was stored is distinguishable from one
    the host simply has not read yet. The stored source is answered under
    ``source``, as plan 0.7.3 publishes it.
    """
    host = await _get_host(session, id, for_update=True)
    clash = (
        await session.execute(
            select(LogSource.id).where(
                LogSource.host_id == host.id,
                LogSource.name == body.name,
            )
        )
    ).first()
    if clash is not None:
        raise _conflict(_LOG_SOURCE_NAME_CONFLICT, host_id=host.id, name=body.name)

    source = LogSource(
        host_id=host.id,
        name=body.name,
        path=body.path,
        allowed_root=body.allowed_root,
        enabled=body.enabled,
    )
    session.add(source)
    try:
        await session.commit()
    except IntegrityError as error:
        await session.rollback()
        raise _conflict(_LOG_SOURCE_NAME_CONFLICT, host_id=host.id, name=body.name) from error

    await push_config_sync(session, host)
    return LogSourceResponse(
        source=_log_source_read(
            source,
            _log_source_sizes(host.id),
            config_sync.rejections_for(host.id, config_sync.LIST_LOG_SOURCES),
        )
    )


@router.patch("/{id}/log-sources/{sid}", response_model=LogSourceResponse)
async def update_log_source(
    id: str,
    sid: int,
    body: LogSourceUpdate,
    session: deps.SessionDep,
    _actor: deps.AdminDep,
) -> LogSourceResponse:
    """Enable, disable or repoint one log source, then push the configuration.

    The request carries no ``allowed_root``, so a new path is judged against the
    root the source is already confined to: repointing a source cannot walk it
    out of the root the administrator granted (plan 0.4.3). A source that does
    not belong to this host is ``404``, never another host's source. A source the
    request leaves disabled, or repoints to a different path, has the live tail
    streams following it ended with the documented ``source removed`` end frame
    once the change is committed; a request that neither disables nor repoints it
    leaves them open. The updated source is answered under ``source``, as plan
    0.7.3 publishes it, with the agent's refusal text on ``rejection_reason`` when
    the push that followed the write refused it — disabling or repointing an
    un-appliable source is what lets the rest of the host's configuration apply
    again.
    """
    host = await _get_host(session, id, for_update=True)
    source = (
        await session.execute(
            select(LogSource).where(LogSource.id == sid, LogSource.host_id == host.id)
        )
    ).scalar_one_or_none()
    if source is None:
        raise AppError(
            code=ErrorCode.not_found,
            message=_LOG_SOURCE_NOT_FOUND,
            status_code=404,
            details={"host_id": host.id, "source_id": sid},
        )

    changes = body.model_dump(exclude_unset=True)
    previous_path = source.path
    new_path = changes.get("path")
    if isinstance(new_path, str):
        source.path = _validated_log_path(new_path, source.allowed_root)
    new_enabled = changes.get("enabled")
    if isinstance(new_enabled, bool):
        source.enabled = new_enabled
    await session.commit()

    # A source that ends up disabled or moved to another path is gone for anyone
    # tailing it: the streams already open on it end with the documented
    # ``source removed`` frame instead of holding a socket that can never carry
    # another line (plan 0.10.2). Notifying after the commit tells them only
    # about a change the database now holds.
    if source.enabled is False or source.path != previous_path:
        _end_tail_streams(host.id, source.id)
    await push_config_sync(session, host)
    return LogSourceResponse(
        source=_log_source_read(
            source,
            _log_source_sizes(host.id),
            config_sync.rejections_for(host.id, config_sync.LIST_LOG_SOURCES),
        )
    )


# --------------------------------------------------------- host service-check routes


@router.get("/{id}/service-checks", response_model=list[ServiceCheckRead])
async def list_service_checks(
    id: str,
    session: deps.SessionDep,
    _viewer: deps.ViewerDep,
) -> list[ServiceCheckRead]:
    """List the administrator-defined health checks of one host.

    At most ``_MAX_HOST_SUBRESOURCE_ROWS`` (200) checks are returned: plan 0.7.3
    publishes the list as a flat array with no pagination, so the ceiling bounds
    what one request reads for a host.
    """
    host = await _get_host(session, id)
    rows = (
        await session.execute(
            select(ServiceCheck)
            .where(ServiceCheck.host_id == host.id)
            .order_by(ServiceCheck.id)
            .limit(_MAX_HOST_SUBRESOURCE_ROWS)
        )
    ).scalars()
    return [ServiceCheckRead.model_validate(row) for row in rows]


@router.post("/{id}/service-checks", response_model=ServiceCheckResponse, status_code=201)
async def create_service_check(
    id: str,
    body: ServiceCheckCreate,
    session: deps.SessionDep,
    _actor: deps.AdminDep,
) -> ServiceCheckResponse:
    """Add an administrator-defined health check and push the host's configuration.

    The stored check is answered under ``check``, as plan 0.7.3 publishes it.
    """
    host = await _get_host(session, id, for_update=True)
    check = ServiceCheck(
        host_id=host.id,
        kind=body.kind,
        target=body.target,
        port=body.port,
        path=body.path,
        interval_seconds=body.interval_seconds,
    )
    session.add(check)
    await session.commit()

    await push_config_sync(session, host)
    return ServiceCheckResponse(check=ServiceCheckRead.model_validate(check))


@router.patch("/{id}/service-checks/{cid}", response_model=ServiceCheckResponse)
async def update_service_check(
    id: str,
    cid: int,
    body: ServiceCheckUpdate,
    session: deps.SessionDep,
    _actor: deps.AdminDep,
) -> ServiceCheckResponse:
    """Edit one health check, re-judging the merged result before writing it.

    A partial body names only what it changes, so the kind-dependent rules cannot
    be judged from the request alone: the request is merged onto the stored row
    and the result is re-validated through ``ServiceCheckCreate``, which is why a
    check can never end up ``tcp`` without a port (the rule its schema states).
    The edited check is answered under ``check``, as plan 0.7.3 publishes it.
    """
    host = await _get_host(session, id, for_update=True)
    check = (
        await session.execute(
            select(ServiceCheck).where(ServiceCheck.id == cid, ServiceCheck.host_id == host.id)
        )
    ).scalar_one_or_none()
    if check is None:
        raise AppError(
            code=ErrorCode.not_found,
            message=_SERVICE_CHECK_NOT_FOUND,
            status_code=404,
            details={"host_id": host.id, "check_id": cid},
        )

    changes = body.model_dump(exclude_unset=True)
    merged: dict[str, Any] = {
        "kind": changes.get("kind", check.kind),
        "target": changes.get("target", check.target),
        "port": changes.get("port", check.port),
        "path": changes.get("path", check.path),
        "interval_seconds": changes.get("interval_seconds", check.interval_seconds),
    }
    try:
        validated = ServiceCheckCreate.model_validate(merged)
    except ValidationError as error:
        raise AppError(
            code=ErrorCode.validation_error,
            message=_validation_message(error),
            status_code=422,
        ) from error

    check.kind = validated.kind
    check.target = validated.target
    check.port = validated.port
    check.path = validated.path
    check.interval_seconds = validated.interval_seconds
    await session.commit()

    await push_config_sync(session, host)
    return ServiceCheckResponse(check=ServiceCheckRead.model_validate(check))


@router.delete("/{id}/service-checks/{cid}", status_code=204, response_class=Response)
async def delete_service_check(
    id: str,
    cid: int,
    session: deps.SessionDep,
    _actor: deps.AdminDep,
) -> Response:
    """Remove one health check and push the host's configuration to its agent."""
    host = await _get_host(session, id, for_update=True)
    check = (
        await session.execute(
            select(ServiceCheck).where(ServiceCheck.id == cid, ServiceCheck.host_id == host.id)
        )
    ).scalar_one_or_none()
    if check is None:
        raise AppError(
            code=ErrorCode.not_found,
            message=_SERVICE_CHECK_NOT_FOUND,
            status_code=404,
            details={"host_id": host.id, "check_id": cid},
        )

    await session.delete(check)
    await session.commit()

    await push_config_sync(session, host)
    return Response(status_code=204)


# ---------------------------------------------------------------- host action routes


@router.post(
    "/{id}/probe",
    response_model=ServiceProbeResponse,
    summary="Run a host's configured service checks now",
)
async def run_host_probe(
    id: str,
    session: deps.SessionDep,
    _actor: deps.OperatorDep,
    _rate_limit: None = Depends(deps.rate_limit(*deps.HOST_ACTION_LIMIT, key="user")),
    body: ServiceProbeRequest | None = None,
) -> ServiceProbeResponse:
    """Run a host's configured health checks now and answer what each found.

    The on-demand ``probe.run`` plan 0.4.3 gives the agent and plan 0.7.5 gives the
    host Services screen as "run an on-demand probe" — additive to plan 0.7.3's
    endpoint table, which names no probe route. ``body`` is optional so a caller
    that wants every configured check can post with no body at all; an empty
    ``check_ids`` asks the agent for the same thing. The ids are validated and the
    frame is built inside ``app.services.actions.probe_host``, so the only SQL in
    this handler is the host lookup, and an id that is not one of this host's
    checks is ``404`` before any frame exists.

    The lookup's read-only transaction is released before the call: a probe is an
    agent round trip that can take up to ``PROBE_TIMEOUT``, and the pool's checkout
    timeout is ten seconds, so the request must not hold its connection
    idle-in-transaction across it. No ``host_actions`` row is written — plan 0.4.3
    gives the probe "no per-probe audit row" — which is why nothing is committed
    after the service returns: ``agent_offline`` (503) and ``agent_error`` (502)
    propagate unchanged, so the Services tab can say the host did not answer
    (plan 0.3.3).
    """
    host = await _get_host(session, id)
    # Release the host lookup's read-only transaction before the agent round trip:
    # the pool checks out a connection within ten seconds and a probe can wait up
    # to PROBE_TIMEOUT for the host's answer.
    await session.commit()
    results = await actions.probe_host(
        session, host, check_ids=() if body is None else body.check_ids
    )
    return ServiceProbeResponse(host_id=host.id, results=results)


@router.post(
    "/{id}/log-sources/{sid}/read",
    response_model=LogBackfillResponse,
    summary="Read a window of one log source through the host's agent",
)
async def backfill_log_source(
    id: str,
    sid: int,
    session: deps.SessionDep,
    user: deps.OperatorDep,
    _rate_limit: None = Depends(deps.rate_limit(*deps.HOST_ACTION_LIMIT, key="user")),
    body: LogBackfillRequest | None = None,
) -> LogBackfillResponse:
    """Read one window of a configured log source's file through the host's agent.

    The operator-initiated ``logs.read`` backfill plan 0.4.3 names and plan 0.7.5
    gives the host Logs screen as "backfill a window" — additive to plan 0.7.3's
    endpoint table, which names no backfill route. ``body`` is optional: a caller
    that wants the agent's ceiling from the start of the file posts with no body.
    ``app.services.actions.read_log_backfill`` settles the source — it must be a
    log source of this host and enabled, else ``404`` with a ``denied`` audit row —
    opens the stream and returns the lines, so the only SQL in this handler is the
    host lookup.

    The lookup's read-only transaction is released before the agent round trip, as
    on the probe route: a backfill can stream for up to ``LOG_BACKFILL_TIMEOUT``.
    The ``logs.read`` audit row the service records on success is committed here,
    so the trail is durable before the response is sent; a refusal or a failure the
    service has already committed before its error propagates.
    """
    host = await _get_host(session, id)
    # Release the host lookup's read-only transaction before the agent round trip:
    # a backfill can stream for up to LOG_BACKFILL_TIMEOUT and the pool's checkout
    # timeout is ten seconds.
    await session.commit()
    window = body or LogBackfillRequest()
    response = await actions.read_log_backfill(
        session,
        host,
        source_id=sid,
        actor=user,
        from_offset=window.from_offset,
        limit_lines=window.limit_lines,
    )
    await session.commit()
    return response


# ------------------------------------------------------- host status and label helpers


async def _replace_labels(session: AsyncSession, host: Host, labels: Mapping[str, str]) -> None:
    """Replace every label row of ``host`` with ``labels``.

    The delete is flushed before the new rows are added because SQLAlchemy orders
    inserts ahead of deletes within one flush: a label whose key is unchanged
    would otherwise collide with its own replacement on the ``(host_id, key)``
    primary key.
    """
    existing = (
        (await session.execute(select(HostLabel).where(HostLabel.host_id == host.id)))
        .scalars()
        .all()
    )
    for row in existing:
        await session.delete(row)
    await session.flush()
    session.add_all(
        HostLabel(host_id=host.id, key=key, value=value) for key, value in labels.items()
    )


async def _restored_status(session: AsyncSession, host: Host) -> str:
    """Return the status a host returns to when it stops being disabled.

    A host that is not disabled keeps the status it has. A disabled host's
    previous status is not a column of its own; the last availability interval is
    the record of whether it was up or down (plan 0.4.4), so that is restored,
    and a host that never had an interval returns to ``pending``, where its next
    accepted report makes it ``up``.
    """
    if host.status != HostStatus.disabled.value:
        return host.status
    last = (
        await session.execute(
            select(HostStatusEvent.status)
            .where(HostStatusEvent.host_id == host.id)
            .order_by(HostStatusEvent.started_at.desc(), HostStatusEvent.id.desc())
            .limit(1)
        )
    ).first()
    if last is not None and last[0] in {
        HostStatusEventStatus.up.value,
        HostStatusEventStatus.down.value,
    }:
        return str(last[0])
    return HostStatus.pending.value


def _validation_message(error: ValidationError) -> str:
    """Return the first rule a failed re-validation reported, without pydantic's prefix."""
    errors = error.errors()
    if not errors:
        return _SERVICE_CHECK_INVALID
    message = str(errors[0].get("msg") or _SERVICE_CHECK_INVALID)
    return message.removeprefix("Value error, ")
