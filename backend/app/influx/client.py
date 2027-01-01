"""InfluxDB access for the control plane: writes, queries and bootstrap.

This module is the single owner of the InfluxDB API token. Every time-series
write, every Flux query and the idempotent creation of buckets and rollup tasks
goes through :class:`InfluxStore`; nothing else in ``app`` imports an
``influxdb_client`` symbol or holds the token (plan 0.4.7). The token is never
logged, never placed in a Flux string, never formatted into an
:class:`~app.schemas.common.AppError` message and never returned by a method:
every error string passes through :func:`app.settings.redact` before it reaches
a log line, and the driver's exception text reaches nothing else. An
``AppError`` raised here carries a fixed operator-facing sentence and the
``operation`` in its details, never anything the exception said, because a
transport error names the store's host, port and TLS mode (plan 0.7.3, 0.14.1).

Transport is the async client for all request-path work, so no blocking call
sits on the event loop (plan 0.14.1). The synchronous admin client exists only
for bucket and task bootstrap, and is always driven inside
``asyncio.to_thread``. Both clients are constructed with an explicit
``timeout=_INFLUX_TIMEOUT_MS``, so every write, Flux query, ping, bucket and
task bootstrap call is bounded by this module's own constant rather than by an
``influxdb-client`` default that could change silently on upgrade.

Required install
----------------
``influxdb-client[async]``. The ``async`` extra declares ``aiohttp`` and
``aiocsv``; the client's ``_async.rest`` module imports ``aiohttp`` at module
level and its async CSV parser imports ``aiocsv``. A bare
``influxdb-client==1.50.0`` pin installs neither, so
``from influxdb_client.client.influxdb_client_async import InfluxDBClientAsync``
raises ``ModuleNotFoundError``. ``backend/requirements.txt`` must carry
``influxdb-client[async]==1.50.0`` (or name both packages) for this module to
import.

Schema
------
The measurements, tags and fields of plan 0.7.2 are exported here as module
constants so the unit suite can assert the exact wiring without re-typing it.
``build_points`` is the only translation from an :class:`AgentReport` to
InfluxDB points: the point timestamp is the host's ``collected_at`` shifted by
``clock_offset_ms`` onto the fleet clock (plan 0.4.2), every field is written
as a float (InfluxDB rejects a field-key type change, so one integer write
would poison the series), and a missing or empty tag value defaults to
``"unknown"`` because an empty tag would fail the whole batch. ``sequence``,
``interval_seconds``, ``agent_version`` and ``spool_dropped`` stay in the batch
envelope: the schema has no place for them.

Write path
----------
:meth:`InfluxStore.write_samples` is the only caller of ``write_api()`` in the
whole application (plan 0.4.4): one bounded write per chunk, chunked at
``_WRITE_CHUNK`` points, retried once on a retryable failure and otherwise
surfaced as ``AppError(storage_unavailable, 503)`` so ingest answers ``503``
and the agent spools (plan 0.3.3). A ``4xx`` from InfluxDB is a permanent
defect (bad token, malformed line protocol, field-type conflict, a sample
outside the raw bucket's retention window) and is never retried: it is raised
as ``AppError(validation_error, 422)`` carrying ``status`` and
``retryable: False`` in its details, so ingest answers a rejection the agent
does not spool forever (plan 0.14.1). ``408`` and ``429`` stay availability
answers. A read failure stays ``storage_unavailable``: a chart endpoint reports
the store unavailable rather than an empty chart.

Every one of those errors carries a fixed operator-facing message —
``"time-series store unavailable while writing samples"``,
``"time-series store rejected the samples"`` or
``"time-series store unavailable while querying"`` — because the API contract
asks for a short message with a stable code, while the driver's own text names
the store's host, port and TLS mode (plan 0.7.3, 0.14.1). The redacted driver
detail goes to the WARNING log line and to nowhere else: not into the message,
not into ``details`` and not into the response body.

Bootstrap
---------
:meth:`InfluxStore.ensure_buckets` and :meth:`InfluxStore.ensure_tasks` are
idempotent and never raise: a failure is logged redacted, stored in
``bootstrap_error`` for ``GET /system/health`` and retried by the scheduler ten
minutes later (plan 0.7.4). Each scope keeps its own error slot
(``_bucket_bootstrap_error``, ``_task_bootstrap_error``) and a successful call
clears only its own, so a scheduler tick that converges the buckets never
erases a rollup-task failure; ``bootstrap_error`` is a read-only property that
reports the task slot first. ``ensure_buckets`` converges an existing bucket to
``BUCKET_SPECS`` by patching a differing retention or shard group, because plan
0.4.4 makes the three buckets enforce the retention windows themselves and
shortening a raw bucket to the promised 30 days only drops samples older than
the promise. ``ensure_tasks`` also reads each task's latest run, so a task that
exists and is active but fails on every run degrades storage health instead of
reporting success.

Test contract
-------------
The unit suite in ``backend/tests/unit`` mirrors these assertions against this
module:

1. importing it succeeds with no ``FLEETVIEW_*`` variable set and constructs
   neither ``InfluxDBClient`` nor ``InfluxDBClientAsync``;
2. ``build_points`` turns the report of plan 0.4.2 into 1 cpu + 1 mem + 1 disk
   + 1 net point, with the tags of plan 0.7.2 (``host_id``; ``cpu=cpu-total``;
   ``device``/``path``/``fstype``; ``interface``), the exported field tuples
   as fields, and no ``usage_total``, ``sequence``, ``interval_seconds``,
   ``agent_version`` or ``spool_dropped`` field;
3. an integer-valued field such as ``inodes_free`` is written as a float: the
   rendered line protocol carries no ``i`` suffix (``inodes_free=1183422``,
   never ``inodes_free=1183422i``) — the client trims the trailing ``.0`` of a
   whole-number float;
4. ``clock_offset_ms = 5000`` shifts every point timestamp exactly 5 s past
   ``collected_at``, and two reports 30 s apart still differ by 30 s;
5. an empty ``device``/``path``/``fstype``/``interface`` becomes the tag value
   ``unknown`` and no rendered line contains an empty tag value;
6. a ``None`` field value is omitted rather than written as 0, and a report
   with no disk or net entries yields only the cpu and mem points;
7. ``write_samples([])`` calls nothing; 2,500 points produce three writes of at
   most 1,000 points, each with ``write_precision=WritePrecision.NS`` and the
   raw bucket from settings;
8. a write failing with a 5xx (an ``InfluxDBError`` whose
   ``response.status`` is 503, or an ``ApiException`` with ``status`` 503), a
   connection error or a timeout is retried once and then raises
   ``AppError(ErrorCode.storage_unavailable, 503)`` whose message is exactly
   ``"time-series store unavailable while writing samples"``; a write rejected
   with a ``4xx`` other than ``408`` and ``429`` raises
   ``AppError(ErrorCode.validation_error, 422)`` with
   ``details={"operation": "write", "status": <code>, "retryable": False}``
   and the message ``"time-series store rejected the samples"`` after one
   attempt; ``408``, ``429`` and a fault with no HTTP status stay
   ``storage_unavailable`` and are never retried; the redacted driver detail
   reaches the WARNING log line only — never the message, the details or the
   response body — and neither the raised message nor a log line contains the
   token;
9. ``query`` flattens a ``TableList`` of two ``FluxTable`` objects (3 + 2
   records) and a plain record list into one flat list, and a failing query
   raises ``AppError(storage_unavailable, 503)`` whose message is exactly
   ``"time-series store unavailable while querying"`` with the redacted driver
   detail on the WARNING log line alone;
10. ``ensure_buckets`` creates the three missing buckets with the retention
    and shard-group seconds of ``BUCKET_SPECS``, creates nothing on a second
    call, converges an existing bucket whose readable retention or shard-group
    seconds differ to those values in one ``update_bucket`` call and one
    warning while leaving a matching or unreadable one untouched, and returns
    ``False`` with ``bootstrap_error`` set when the admin client raises;
11. ``ensure_tasks`` creates ``raw_to_5m`` then ``5m_to_1h`` from
    ``TaskCreateRequest(flux=<TaskDefinition.render(...)>, status="active")``
    with no ``every``/``offset`` argument, creates nothing on a second call,
    updates a task whose flux differs once, reactivates an inactive task,
    recreates a deleted one, reads each task's latest run with
    ``get_runs(task_id, limit=5)`` — the newest by start time among them, so
    runs sharing one schedule instant do not decide it — and returns ``False``
    with a task-naming
    ``bootstrap_error`` carrying the redacted, capped last run-log message when
    that run's status is ``failed`` (a task with no runs is not a failure);
    a failure in either scope is kept in its own slot until that scope
    succeeds again;
12. ``ping`` returns ``True`` on success and ``False`` without raising when
    the probe fails or exceeds its two-second timeout;
13. ``close`` is idempotent and safe on a store that never opened a client;
14. ``get_influx`` returns one cached instance and ``reset_influx_cache``
    clears it (the test suite fakes this module at that boundary).
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from functools import lru_cache
from typing import cast

# influxdb_client 1.50.0 ships a py.typed marker but most generated methods are
# untyped, and `mypy app` runs strict with disallow_untyped_calls. The clean
# fix is an override for this library in backend/pyproject.toml, which belongs
# to another file; until then the one error code it raises is disabled here.
# mypy: disable-error-code="no-untyped-call"
from influxdb_client.client.bucket_api import BucketsApi
from influxdb_client.client.exceptions import InfluxDBError
from influxdb_client.client.flux_table import FluxRecord
from influxdb_client.client.influxdb_client import InfluxDBClient
from influxdb_client.client.influxdb_client_async import InfluxDBClientAsync
from influxdb_client.client.query_api_async import QueryApiAsync
from influxdb_client.client.tasks_api import TasksApi
from influxdb_client.client.write.point import Point
from influxdb_client.client.write_api_async import WriteApiAsync
from influxdb_client.domain.bucket import Bucket
from influxdb_client.domain.bucket_retention_rules import BucketRetentionRules
from influxdb_client.domain.task_create_request import TaskCreateRequest
from influxdb_client.domain.task_update_request import TaskUpdateRequest
from influxdb_client.domain.write_precision import WritePrecision
from influxdb_client.rest import ApiException

from app.influx.tasks import TASK_DEFINITIONS
from app.schemas.agent import AgentReport
from app.schemas.common import AppError, ErrorCode
from app.settings import Settings, get_settings, redact

__all__ = [
    "BUCKET_SPECS",
    "CPU_FIELDS",
    "CPU_TAG_CPU_TOTAL",
    "DISK_FIELDS",
    "MEASUREMENT_CPU",
    "MEASUREMENT_DISK",
    "MEASUREMENT_MEM",
    "MEASUREMENT_NET",
    "MEM_FIELDS",
    "NET_FIELDS",
    "TAG_CPU",
    "TAG_DEVICE",
    "TAG_FSTYPE",
    "TAG_HOST_ID",
    "TAG_INTERFACE",
    "TAG_PATH",
    "BucketSpec",
    "InfluxStore",
    "build_points",
    "get_influx",
    "reset_influx_cache",
]

logger = logging.getLogger(__name__)

# Measurement names fixed by plan 0.7.2. Exporting them keeps every Flux query
# builder and this write path spelling the same four strings.
MEASUREMENT_CPU = "cpu"
MEASUREMENT_MEM = "mem"
MEASUREMENT_DISK = "disk"
MEASUREMENT_NET = "net"

# Tag keys of plan 0.7.2: host_id on every measurement, cpu on the aggregate
# CPU series, the filesystem identity on disk and the interface name on net.
TAG_HOST_ID = "host_id"
TAG_CPU = "cpu"
TAG_DEVICE = "device"
TAG_PATH = "path"
TAG_FSTYPE = "fstype"
TAG_INTERFACE = "interface"

# The single CPU series is the whole-host aggregate (plan 0.4.2/0.4.4): one
# series per host keeps cardinality at 200 rather than 200 x core count.
CPU_TAG_CPU_TOTAL = "cpu-total"

CPU_FIELDS: tuple[str, ...] = (
    "usage_user",
    "usage_system",
    "usage_idle",
    "usage_iowait",
    "usage_steal",
)
MEM_FIELDS: tuple[str, ...] = (
    "used_percent",
    "used_bytes",
    "available_bytes",
    "total_bytes",
    "cached_bytes",
    "swap_used_percent",
)
DISK_FIELDS: tuple[str, ...] = (
    "used_percent",
    "used_bytes",
    "free_bytes",
    "total_bytes",
    "inodes_free",
)
NET_FIELDS: tuple[str, ...] = (
    "recv_bps",
    "sent_bps",
    "recv_errors",
    "sent_errors",
)

# InfluxDB rejects a line whose tag value is empty with a 400 that fails the
# whole batch, which would take the other metric families of the same report
# down with it. A tag an agent could not determine therefore lands as this
# literal rather than disappearing from the series identity.
_UNKNOWN_TAG_VALUE = "unknown"

# A normal report is about nine points (cpu + mem + one disk per filesystem +
# one net per interface). The chunk bound exists so a pathological host with
# thousands of interfaces cannot turn one report into one enormous request.
_WRITE_CHUNK = 1_000

# GET /healthz must stay fast: a storage probe that hangs must not hold
# readiness open longer than this (plan 0.4.7/0.7.3).
_PING_TIMEOUT_SECONDS = 2.0

# The per-call timeout, in milliseconds, handed to both InfluxDB client
# constructors (the library's own parameter is milliseconds and its implicit
# default is a value an upgrade could change). Every write, Flux query, ping,
# bucket and task bootstrap call is bounded by this constant, so no hung store
# can hold a request or a worker thread open indefinitely.
_INFLUX_TIMEOUT_MS = 10_000

# A failed rollup run's log message is carried into bootstrap_error and so into
# GET /system/health. The run log's last message is the Flux error text; the
# cap keeps a long engine message from turning the health payload into a dump.
_TASK_RUN_LOG_LIMIT = 200

# How many runs of a rollup task are read to find its latest one. InfluxDB
# orders runs by scheduled_for descending but does not order runs that share a
# scheduled_for instant between themselves, and a manual run at the instant of a
# scheduled one is the case this happens in; reading a few and picking the newest
# by start time settles that tie. Five covers a failed run and the retries an
# operator or a test can trigger at the same instant.
_TASK_RUN_HISTORY_LIMIT = 5


@dataclass(frozen=True, slots=True)
class BucketSpec:
    """One bucket's retention contract from plan 0.4.4.

    ``key`` is the resolution key in ``Settings.influx_buckets`` (``"raw"``,
    ``"5m"``, ``"1h"``), never a bucket name: the name is configuration.
    """

    key: str
    retention_seconds: int
    shard_group_seconds: int


# Retention and shard groups from plan 0.4.4. At a 30-second cadence a series
# produces 2,880 points per day, so a one-day shard comfortably exceeds the
# 1,000-points-per-series guidance for the raw bucket; the rollup buckets hold
# far fewer points per day and use week-long shards.
BUCKET_SPECS: tuple[BucketSpec, ...] = (
    # fleetview_raw: 30 days, 1-day shard groups.
    BucketSpec(key="raw", retention_seconds=2_592_000, shard_group_seconds=86_400),
    # fleetview_5m: 180 days, 7-day shard groups.
    BucketSpec(key="5m", retention_seconds=15_552_000, shard_group_seconds=604_800),
    # fleetview_1h: 730 days, 7-day shard groups.
    BucketSpec(key="1h", retention_seconds=63_072_000, shard_group_seconds=604_800),
)


def _point_timestamp(report: AgentReport) -> datetime:
    """Return the fleet-clock timestamp for a report's points.

    ``clock_offset_ms`` is ``backend_time - host_time`` (plan 0.4.2), so the
    fleet-clock instant is the host's ``collected_at`` plus the offset. A host
    whose clock drifts therefore lands on the fleet clock and its series never
    acquires a phantom gap. The offset comes from the report itself, never from
    stored state, and the report's own ``collected_at`` is left untouched.
    """
    shifted = report.collected_at + timedelta(milliseconds=report.clock_offset_ms)
    return shifted.astimezone(UTC)


def _tag_value(value: object) -> str:
    """Return a non-empty tag value, substituting ``unknown`` for a blank one."""
    if value is None:
        return _UNKNOWN_TAG_VALUE
    text = str(value)
    return text if text.strip() else _UNKNOWN_TAG_VALUE


def _with_fields(
    point: Point, source: object, fields: tuple[str, ...], timestamp: datetime
) -> Point:
    """Attach ``timestamp`` and every non-``None`` field of ``fields`` on ``source``.

    Every value is cast to ``float``: InfluxDB refuses a field-key type change,
    so a single integer write (``inodes_free``, the error counters) would poison
    the series for every later report. A missing value is skipped rather than
    written as zero, so no chart shows a fabricated reading.
    """
    point.time(timestamp, WritePrecision.NS)
    for field in fields:
        value = getattr(source, field, None)
        if value is None:
            continue
        point.field(field, float(value))
    return point


def build_points(report: AgentReport) -> list[Point]:
    """Translate one agent report into the InfluxDB points of plan 0.7.2.

    Pure function: no I/O, no client and no settings. Points are returned in
    measurement order cpu, mem, disk, net. ``tmpfs`` filesystems are written
    like any other: plan 0.4.4 excludes them from alert evaluation, which is
    the evaluator's decision rather than a storage one.

    A report whose cycle carried no CPU measurement arrives with no ``cpu``
    family, and then no cpu point is written at all: the series gets the gap a
    stalled sample leaves rather than a zeroed point that every chart and average
    would read as 100% busy (plan 0.7.2).
    """
    timestamp = _point_timestamp(report)
    metrics = report.metrics
    points: list[Point] = []

    if metrics.cpu is not None:
        cpu_point = (
            Point(MEASUREMENT_CPU).tag(TAG_HOST_ID, report.host_id).tag(TAG_CPU, CPU_TAG_CPU_TOTAL)
        )
        points.append(_with_fields(cpu_point, metrics.cpu, CPU_FIELDS, timestamp))

    mem_point = Point(MEASUREMENT_MEM).tag(TAG_HOST_ID, report.host_id)
    points.append(_with_fields(mem_point, metrics.mem, MEM_FIELDS, timestamp))

    for filesystem in metrics.disk:
        disk_point = (
            Point(MEASUREMENT_DISK)
            .tag(TAG_HOST_ID, report.host_id)
            .tag(TAG_DEVICE, _tag_value(filesystem.device))
            .tag(TAG_PATH, _tag_value(filesystem.path))
            .tag(TAG_FSTYPE, _tag_value(filesystem.fstype))
        )
        points.append(_with_fields(disk_point, filesystem, DISK_FIELDS, timestamp))

    for interface in metrics.net:
        net_point = (
            Point(MEASUREMENT_NET)
            .tag(TAG_HOST_ID, report.host_id)
            .tag(TAG_INTERFACE, _tag_value(interface.interface))
        )
        points.append(_with_fields(net_point, interface, NET_FIELDS, timestamp))

    return points


def _http_status(exc: BaseException) -> int | None:
    """Return the HTTP status an InfluxDB client exception carries, when it has one.

    ``InfluxDBError`` of 1.50.0 carries no ``status`` of its own: the HTTP code
    lives on ``response.status``. ``ApiException`` has it directly. Anything
    else — a transport failure, a ``ValueError`` — carries no status at all and
    answers ``None``.
    """
    if not isinstance(exc, (InfluxDBError, ApiException)):
        return None
    status = getattr(exc, "status", None) or getattr(getattr(exc, "response", None), "status", None)
    return status if isinstance(status, int) else None


def _is_retryable(exc: BaseException) -> bool:
    """Return whether a failed InfluxDB call is worth one immediate retry.

    Transport failures are retryable: ``aiohttp.ClientConnectorError`` is an
    ``OSError`` subclass, so connection refused, DNS failure and reset are all
    covered without importing aiohttp for its exception classes, and a timeout
    is the same class of fault. A server-side 5xx is retryable. Everything else
    — a 4xx from a bad token, a malformed line protocol, a field-type conflict
    or a sample outside the retention window — is a defect to surface
    immediately rather than wait out.
    """
    if isinstance(exc, (ConnectionError, OSError, TimeoutError)):
        return True
    status = _http_status(exc)
    return status is not None and 500 <= status < 600


def _flatten(result: object) -> list[FluxRecord]:
    """Flatten a Flux query result into a flat record list.

    ``QueryApiAsync.query`` of influxdb-client 1.50.0 returns a ``TableList``,
    a list of ``FluxTable`` objects whose records live in ``.records``. A plain
    list of records is accepted as well, so a stub or a different client shape
    does not change the public return type of :meth:`InfluxStore.query`.
    """
    records: list[FluxRecord] = []
    if not isinstance(result, Iterable):
        return records
    for element in result:
        nested = getattr(element, "records", None)
        if isinstance(nested, Iterable):
            for record in nested:
                records.append(cast(FluxRecord, record))
        else:
            records.append(cast(FluxRecord, element))
    return records


def _listing(result: object, attribute: str) -> list[object]:
    """Return the items of an API listing response or of a bare sequence.

    ``BucketsApi.find_buckets`` returns a ``Buckets`` object holding
    ``.buckets``, while ``TasksApi.find_tasks`` of 1.50.0 already unwraps to a
    plain list. Both shapes, and an object carrying ``attribute``, resolve to
    one list here.
    """
    items = getattr(result, attribute, None)
    if items is None:
        if isinstance(result, Iterable):
            return list(result)
        return []
    if isinstance(items, Iterable):
        return list(items)
    return []


def _normalize_flux(text: str) -> str:
    """Normalize flux text for comparison: line endings and surrounding space only.

    No semantic comparison is attempted: two bodies that differ beyond this are
    treated as different and the stored task is repaired.
    """
    return text.replace("\r\n", "\n").replace("\r", "\n").strip()


# The floor for a run timestamp that is absent or not a datetime, so a run with
# an unreadable instant sorts behind every run that carries one.
_MIN_RUN_INSTANT = datetime.min.replace(tzinfo=UTC)


def _run_instant(value: object) -> datetime:
    """Return ``value`` as a comparable UTC instant, or the floor when it is not one."""
    if isinstance(value, datetime):
        return value if value.tzinfo is not None else value.replace(tzinfo=UTC)
    return _MIN_RUN_INSTANT


def _latest_run(runs: Sequence[object]) -> object | None:
    """Return the run that started most recently, or ``None`` for no runs.

    ``TasksApi.get_runs`` returns runs ordered by ``scheduled_for`` descending,
    but runs sharing one ``scheduled_for`` — a scheduled run and a manual run of
    the same instant — come back in no guaranteed order (observed on InfluxDB
    2.10.3: a failed run before an earlier success at the same instant). Ordering
    by schedule instant, then start instant, then run id — which InfluxDB mints
    in time order — picks the run that actually ran last, so a later success
    clears an earlier failure rather than being reported as one.
    """
    if not runs:
        return None
    return max(
        runs,
        key=lambda run: (
            _run_instant(getattr(run, "scheduled_for", None)),
            _run_instant(getattr(run, "started_at", None)),
            str(getattr(run, "id", "")),
        ),
    )


def _run_log_message(run: object) -> str:
    """Return the last usable message of a task run's log, or an empty string.

    ``TasksApi.get_runs`` of influxdb-client 1.50.0 answers ``Run.log`` as a
    list of dicts carrying a ``"message"`` key; a ``LogEvent`` object with the
    same attribute is accepted too. The last message is the run's error text —
    the first embeds the whole Flux body — so the scan keeps the last non-blank
    message it finds.
    """
    entries = getattr(run, "log", None)
    if not isinstance(entries, Iterable) or isinstance(entries, (str, bytes)):
        return ""
    message = ""
    for entry in entries:
        text: object = (
            entry.get("message") if isinstance(entry, Mapping) else getattr(entry, "message", None)
        )
        if isinstance(text, str) and text.strip():
            message = text.strip()
    return message


def _run_failure_detail(run: object, limit: int) -> str:
    """Return a failed run's log text, redacted first and then capped at ``limit``.

    Redaction runs before the cap: truncating a token first would leave a
    fragment of it behind where the redaction pattern could no longer match.
    """
    detail = redact(_run_log_message(run)).strip()
    if len(detail) <= limit:
        return detail
    return detail[: limit - 3].rstrip() + "..."


def _retention_difference(bucket: object, spec: BucketSpec) -> tuple[int | None, int | None] | None:
    """Return a bucket's differing ``(every_seconds, shard_group_seconds)``, or ``None``.

    Only the bucket's first readable retention rule is compared. A present
    integer ``every_seconds`` that differs from ``spec.retention_seconds``, or a
    present integer ``shard_group_duration_seconds`` that differs from
    ``spec.shard_group_seconds``, is a mismatch; a missing or ``None`` value is
    unknown rather than wrong and never triggers a change, which keeps the call
    idempotent against any shape the API answers with. The returned pair carries
    the observed value where there was one and ``None`` where it was unknown, so
    the warning can name both sides honestly.
    """
    rules = getattr(bucket, "retention_rules", None)
    if not isinstance(rules, Iterable):
        return None
    for rule in rules:
        every = getattr(rule, "every_seconds", None)
        shard = getattr(rule, "shard_group_duration_seconds", None)
        every_differs = isinstance(every, int) and every != spec.retention_seconds
        shard_differs = isinstance(shard, int) and shard != spec.shard_group_seconds
        if every_differs or shard_differs:
            return (
                every if isinstance(every, int) else None,
                shard if isinstance(shard, int) else None,
            )
        return None
    return None


def _update_task(api: TasksApi, task_id: str, request: TaskUpdateRequest) -> None:
    """Apply a partial update to an existing task.

    influxdb-client 1.50.0 exposes ``update_task_request(task_id,
    TaskUpdateRequest)`` for a partial patch; its ``update_task`` takes a whole
    ``Task`` and rewrites every field of it, which is not what repairing one
    attribute wants. A test double implementing only the two-argument
    ``update_task(task_id, request)`` form is accepted as a fallback.
    """
    updater = getattr(api, "update_task_request", None)
    if callable(updater):
        updater(task_id, request)
        return
    fallback = getattr(api, "update_task", None)
    if callable(fallback):
        fallback(task_id, request)
        return
    raise AttributeError("InfluxDB task API exposes no task update method")


class InfluxStore:
    """The control plane's single InfluxDB client and token holder.

    Construction opens no connection, starts no task and resolves no name:
    both clients and both API handles are created lazily on first use, which is
    what keeps ``import app.influx.client`` side-effect free. The store is safe
    to share across coroutines on one event loop; a second event loop needs a
    fresh store (``reset_influx_cache()``).
    """

    def __init__(self, settings: Settings | None = None) -> None:
        self._settings: Settings = settings if settings is not None else get_settings()
        self._client_async: InfluxDBClientAsync | None = None
        self._admin_client: InfluxDBClient | None = None
        self._write_api_client: WriteApiAsync | None = None
        self._query_api_client: QueryApiAsync | None = None
        # Serialises bootstrap so a scheduler tick and a request cannot race to
        # create the same bucket or task.
        self._bootstrap_lock = asyncio.Lock()
        # Last bootstrap failure per scope, redacted, for GET /system/health
        # (plan 0.7.4). One slot each so a successful tick in one scope cannot
        # erase the other scope's failure; read through ``bootstrap_error``.
        self._bucket_bootstrap_error: str | None = None
        self._task_bootstrap_error: str | None = None

    @property
    def bootstrap_error(self) -> str | None:
        """The last bootstrap failure, redacted, for ``GET /system/health``.

        The task slot is reported ahead of the bucket slot: a rollup task that
        exists but fails on every run leaves the 5m and 1h buckets empty while
        the raw bucket keeps filling, which is the more urgent half of degraded
        storage. Each scope owns its slot, so a scheduler tick that converges
        the buckets never clears a task failure and vice versa (plan 0.7.4).
        """
        return self._task_bootstrap_error or self._bucket_bootstrap_error

    # --- Lazily created clients ---------------------------------------------

    def _async(self) -> InfluxDBClientAsync:
        """Return the lazily created async client, constructing it on first use."""
        if self._client_async is None:
            self._client_async = InfluxDBClientAsync(
                url=self._settings.influx_url,
                token=self._settings.influx_token,
                org=self._settings.influx_org,
                timeout=_INFLUX_TIMEOUT_MS,
            )
        return self._client_async

    def _write(self) -> WriteApiAsync:
        """Return the cached async write API built from the async client."""
        if self._write_api_client is None:
            self._write_api_client = self._async().write_api()
        return self._write_api_client

    def _query_api(self) -> QueryApiAsync:
        """Return the cached async query API built from the async client."""
        if self._query_api_client is None:
            self._query_api_client = self._async().query_api()
        return self._query_api_client

    def _admin(self) -> InfluxDBClient:
        """Return the lazily created synchronous client used only for bootstrap."""
        if self._admin_client is None:
            self._admin_client = InfluxDBClient(
                url=self._settings.influx_url,
                token=self._settings.influx_token,
                org=self._settings.influx_org,
                timeout=_INFLUX_TIMEOUT_MS,
            )
        return self._admin_client

    # --- Write path ---------------------------------------------------------

    async def write_samples(self, points: Sequence[Point]) -> None:
        """Write one report's points to the raw bucket.

        This is the only write path in the application (plan 0.4.4): there is
        no per-sample write anywhere, and an empty sequence performs no request
        at all. Points are sliced into ``_WRITE_CHUNK``-sized batches, one
        ``write()`` call per chunk.

        Each chunk is retried once on a retryable failure (transport error,
        timeout or 5xx); a failure that remains is raised as
        ``AppError(storage_unavailable, 503)`` so ingest answers ``503`` and the
        agent spools (plan 0.3.3). A ``4xx`` other than ``408`` and ``429`` is
        raised immediately as ``AppError(validation_error, 422)``: a bad token,
        a malformed line protocol, a field-type conflict or a sample outside the
        retention window cannot succeed on a retry, and answering ``503`` would
        make the agent spool that report for ever (plan 0.14.1). Both errors
        carry a fixed operator-facing sentence — no message carries the token or
        anything else the driver said, and the redacted driver detail is logged
        server-side only (plan 0.7.3, 0.4.7).
        """
        if not points:
            return
        for start in range(0, len(points), _WRITE_CHUNK):
            chunk = list(points[start : start + _WRITE_CHUNK])
            await self._write_chunk(chunk)

    async def _write_chunk(self, chunk: list[Point]) -> None:
        """Write one bounded chunk, retrying a retryable failure exactly once.

        A retryable failure — a transport error, a timeout or a 5xx — is retried
        once and then raised as ``storage_unavailable`` (``503``) with the fixed
        message ``"time-series store unavailable while writing samples"`` so the
        agent spools. A ``4xx`` other than ``408`` and ``429`` is a permanent
        rejection and is raised as ``validation_error`` (``422``) with
        ``retryable: False`` in its details, the fixed message
        ``"time-series store rejected the samples"`` and no second attempt, so a
        defect is not retried for ever. The redacted driver detail reaches the
        WARNING log line only: it names the store's host, port and TLS mode, so
        nothing the exception said is put into the message, the details or the
        response body (plan 0.7.3, 0.14.1).
        """
        retried = False
        while True:
            try:
                await self._write().write(
                    bucket=self._settings.influx_buckets["raw"],
                    org=self._settings.influx_org,
                    record=chunk,
                    # The client annotates this parameter with the WritePrecision
                    # class while accepting its string constants (plan 0.7.2
                    # requires nanosecond precision for every point).
                    write_precision=WritePrecision.NS,  # type: ignore[arg-type]
                )
                return
            except Exception as exc:
                if not retried and _is_retryable(exc):
                    retried = True
                    continue
                detail = redact(str(exc)).strip() or type(exc).__name__
                logger.warning("InfluxDB write failed: %s", detail)
                status = _http_status(exc)
                # The message stays a fixed operator-facing sentence: the driver's
                # text names the store's host, port and TLS mode, so the redacted
                # detail logged above stays server-side, while the operation in the
                # details already tells the client which path failed (plan 0.7.3).
                if status is not None and 400 <= status < 500 and status not in (408, 429):
                    raise AppError(
                        code=ErrorCode.validation_error,
                        message="time-series store rejected the samples",
                        status_code=422,
                        details={"operation": "write", "status": status, "retryable": False},
                    ) from exc
                raise AppError(
                    code=ErrorCode.storage_unavailable,
                    message="time-series store unavailable while writing samples",
                    status_code=503,
                    details={"operation": "write"},
                ) from exc

    # --- Query path ---------------------------------------------------------

    async def query(self, flux: str) -> list[FluxRecord]:
        """Run a Flux query and return its records as one flat list.

        The async client answers with a ``TableList`` of ``FluxTable`` objects;
        :func:`_flatten` produces the flat ``list[FluxRecord]`` callers want.
        Any failure is raised as ``AppError(storage_unavailable, 503)`` — a
        chart endpoint answers ``storage_unavailable`` rather than ``200`` with
        an empty series (plan 0.3.3). That holds for a ``4xx`` too: unlike a
        write, a read feeds no spooling agent, and a query the store rejects is
        an answer about the dashboard's own request, which the chart endpoint
        reports as the store being unavailable. A read is not retried: the
        browser has an error state, and silently doubling a chart's latency is
        worse.

        The message is the fixed sentence
        ``"time-series store unavailable while querying"`` and the redacted
        driver detail is logged server-side only: the driver's text names the
        store's host, port and TLS mode, while the API contract asks for a short
        operator-facing message with a stable code (plan 0.7.3, 0.14.1).
        """
        try:
            result = await self._query_api().query(flux)
        except Exception as exc:
            # The detail is redacted and logged here only: nothing the exception
            # said reaches the message, the details or the response body.
            detail = redact(str(exc)).strip() or type(exc).__name__
            logger.warning("InfluxDB query failed: %s", detail)
            raise AppError(
                code=ErrorCode.storage_unavailable,
                message="time-series store unavailable while querying",
                status_code=503,
                details={"operation": "query"},
            ) from exc
        return _flatten(result)

    # --- Bootstrap ----------------------------------------------------------

    async def ensure_buckets(self) -> bool:
        """Ensure the three metric buckets exist with the retention the plan fixes, without raising.

        Idempotent and safe to call from the lifespan and every ten minutes
        from the scheduler (plan 0.7.4). A missing bucket is created with the
        retention and shard-group seconds of ``BUCKET_SPECS``; an existing
        bucket whose readable retention or shard-group seconds differ is patched
        to them in one ``update_bucket`` call with one warning, because plan
        0.4.4 makes the three buckets enforce the retention windows themselves
        and shortening a raw bucket to the promised 30 days only drops samples
        older than that promise. A bucket that already matches, or whose rule
        cannot be read, is left untouched.

        Returns ``True`` when all three buckets exist with the planned
        retention afterwards and ``False`` when the check failed, in which case
        the redacted reason is stored in the bucket slot behind
        ``bootstrap_error`` for ``GET /system/health`` and logged. Callers must
        not wrap this in a fatal handler: a bootstrap failure degrades storage
        health, it does not stop the API.
        """
        async with self._bootstrap_lock:
            try:
                await asyncio.to_thread(self._ensure_buckets_sync)
            except Exception as exc:
                self._record_bootstrap_failure("bucket", exc)
                return False
            self._bucket_bootstrap_error = None
            return True

    def _ensure_buckets_sync(self) -> None:
        """Create the missing buckets and converge existing ones; runs off the event loop."""
        api: BucketsApi = self._admin().buckets_api()
        existing: dict[str, object] = {}
        for bucket in _listing(api.find_buckets(), "buckets"):
            name = getattr(bucket, "name", None)
            if isinstance(name, str):
                existing[name] = bucket
        buckets = self._settings.influx_buckets
        for spec in BUCKET_SPECS:
            name = buckets[spec.key]
            bucket = existing.get(name)
            if bucket is None:
                api.create_bucket(
                    bucket_name=name,
                    org=self._settings.influx_org,
                    retention_rules=[
                        BucketRetentionRules(
                            type="expire",
                            every_seconds=spec.retention_seconds,
                            shard_group_duration_seconds=spec.shard_group_seconds,
                        )
                    ],
                    description=f"Fleetview {spec.key} metrics",
                )
                continue
            difference = _retention_difference(bucket, spec)
            if difference is None:
                continue
            self._converge_bucket(api, name, bucket, spec, difference)

    def _converge_bucket(
        self,
        api: BucketsApi,
        name: str,
        bucket: object,
        spec: BucketSpec,
        difference: tuple[int | None, int | None],
    ) -> None:
        """Patch one existing bucket's retention and shard group to ``spec``.

        plan 0.4.4 makes the three buckets enforce the retention windows
        themselves, so a bucket that keeps points for ever diverges from the 30
        days the plan promises for raw data. Converging is safe where the
        bucket was created with a longer window than configured: shortening a
        raw bucket to the promised 30 days only drops samples older than that
        promise. The existing name and description are passed through because
        ``BucketsApi.update_bucket`` builds its ``PatchBucketRequest`` from the
        whole ``Bucket`` it is handed.
        """
        old_retention, old_shard = difference
        bucket_id = getattr(bucket, "id", None)
        if not isinstance(bucket_id, str) or not bucket_id:
            raise ValueError(f"existing InfluxDB bucket {name!r} has no id")
        api.update_bucket(
            Bucket(
                id=bucket_id,
                name=name,
                description=getattr(bucket, "description", None),
                retention_rules=[
                    BucketRetentionRules(
                        type="expire",
                        every_seconds=spec.retention_seconds,
                        shard_group_duration_seconds=spec.shard_group_seconds,
                    )
                ],
            )
        )
        logger.warning(
            "InfluxDB bucket %s had retention %s and shard group %s; updated both to the "
            "configured %d-second retention and %d-second shard group",
            name,
            "unknown" if old_retention is None else f"{old_retention} seconds",
            "unknown" if old_shard is None else f"{old_shard} seconds",
            spec.retention_seconds,
            spec.shard_group_seconds,
        )

    async def ensure_tasks(self) -> bool:
        """Ensure both rollup tasks exist with the current definitions.

        Idempotent and never raising, with the same ``bootstrap_error``/``False``
        contract as :meth:`ensure_buckets`. For each definition in
        ``TASK_DEFINITIONS`` (``raw_to_5m`` before ``5m_to_1h``) a missing task
        is created from ``TaskCreateRequest`` with the rendered Flux body, a
        task whose body differs is repaired with a partial update, and a task
        someone paused by hand is reactivated so downsampling cannot silently
        stop and leave the SLA reconciliation reading stale buckets.

        A task that exists and is active but whose latest run failed is a
        bootstrap failure: ``False`` is returned, ``bootstrap_error`` names the
        task and carries the run log's last message redacted and capped. A task
        with no runs has never failed.

        ``create_task_every`` is deliberately not used: it prepends its own
        ``option task`` line, leaving the body with two conflicting options.
        """
        async with self._bootstrap_lock:
            try:
                await asyncio.to_thread(self._ensure_tasks_sync)
            except Exception as exc:
                self._record_bootstrap_failure("task", exc)
                return False
            self._task_bootstrap_error = None
            return True

    def _ensure_tasks_sync(self) -> None:
        """Create or repair the rollup tasks; runs off the event loop.

        Both tasks are created or repaired before any failed run is reported,
        so one task's failed run never leaves the other missing or stale.
        """
        api: TasksApi = self._admin().tasks_api()
        buckets = self._settings.influx_buckets
        org = self._settings.influx_org
        failures: list[str] = []
        for definition in TASK_DEFINITIONS:
            body = definition.render(buckets, org=org)
            found = _listing(api.find_tasks(name=definition.name), "tasks")
            existing = found[0] if found else None
            task_id: str | None
            if existing is None:
                created = api.create_task(
                    task_create_request=TaskCreateRequest(
                        org=org,
                        flux=body,
                        status="active",
                        description=f"Fleetview rollup {definition.name}",
                    )
                )
                task_id = getattr(created, "id", None)
            else:
                task_id = getattr(existing, "id", None)
                if task_id is None:
                    raise ValueError(f"existing InfluxDB task {definition.name!r} has no id")
                existing_flux = getattr(existing, "flux", None)
                existing_text = existing_flux if isinstance(existing_flux, str) else ""
                if _normalize_flux(existing_text) != _normalize_flux(body):
                    _update_task(api, task_id, TaskUpdateRequest(flux=body))
                if getattr(existing, "status", None) != "active":
                    _update_task(api, task_id, TaskUpdateRequest(status="active"))
            if not isinstance(task_id, str) or not task_id:
                # The task itself is ensured, but the API's answer carries no id
                # to read its runs with, so the run check cannot run.
                continue
            failure = self._task_run_failure(api, definition.name, task_id)
            if failure is not None:
                failures.append(failure)
        if failures:
            raise RuntimeError("; ".join(failures))

    def _task_run_failure(self, api: TasksApi, name: str, task_id: str) -> str | None:
        """Return a description of a rollup task's failed latest run, or ``None``.

        A task can exist, be active and still fail on every scheduled run, so
        creation alone is not evidence that downsampling works (plan 0.7.4: a
        bootstrap failure marks storage degraded in ``GET /system/health``).
        A history of ``_TASK_RUN_HISTORY_LIMIT`` runs is read and the newest one
        is picked by :func:`_latest_run`: the API orders runs by
        ``scheduled_for`` descending, but runs sharing one schedule instant — a
        scheduled run and a manual run of the same instant — come back in no
        guaranteed order, so taking the first element could report a failure
        that a later run at the same instant already cleared. A task created a
        moment ago has no runs at all and is not a failure.
        """
        runs = _listing(api.get_runs(task_id, limit=_TASK_RUN_HISTORY_LIMIT), "runs")
        latest = _latest_run(runs)
        if latest is None:
            return None
        if getattr(latest, "status", None) != "failed":
            return None
        detail = _run_failure_detail(latest, _TASK_RUN_LOG_LIMIT)
        if not detail:
            return f"task {name!r} latest run failed without a log message"
        return f"task {name!r} latest run failed: {detail}"

    def _record_bootstrap_failure(self, scope: str, exc: BaseException) -> None:
        """Store and log a redacted bootstrap failure reason in its scope's slot."""
        detail = redact(str(exc)).strip() or type(exc).__name__
        if scope == "bucket":
            self._bucket_bootstrap_error = detail
        elif scope == "task":
            self._task_bootstrap_error = detail
        else:
            raise ValueError(f"unknown bootstrap scope {scope!r}")
        logger.warning("InfluxDB %s bootstrap failed: %s", scope, detail)

    # --- Health and shutdown ------------------------------------------------

    async def ping(self) -> bool:
        """Report whether InfluxDB answers its ping, bounded by a short timeout.

        A health probe must never raise and must never hold readiness open
        longer than its timeout (plan 0.4.7/0.7.3: ``GET /healthz`` reports
        database and storage separately, and the SLA service may call this
        before attaching a reconciliation figure).
        """
        try:
            return bool(await asyncio.wait_for(self._async().ping(), timeout=_PING_TIMEOUT_SECONDS))
        except Exception as exc:
            logger.debug("InfluxDB ping failed: %s", redact(str(exc)))
            return False

    async def close(self) -> None:
        """Close both clients and drop every cached handle.

        Idempotent and never raising: it runs during the SIGTERM drain, where a
        hung or failing close must not delay shutdown. A store that never
        created a client closes as a no-op.
        """
        client, self._client_async = self._client_async, None
        admin, self._admin_client = self._admin_client, None
        self._write_api_client = None
        self._query_api_client = None
        if client is not None:
            try:
                await client.close()
            except Exception as exc:
                logger.warning("InfluxDB async client close failed: %s", redact(str(exc)))
        if admin is not None:
            try:
                await asyncio.to_thread(admin.close)
            except Exception as exc:
                logger.warning("InfluxDB admin client close failed: %s", redact(str(exc)))


@lru_cache(maxsize=1)
def get_influx() -> InfluxStore:
    """Return the process-wide store, built on first call with no arguments.

    ``Settings`` is not hashable, so the cache cannot be keyed on it; the store
    reads :func:`app.settings.get_settings` itself. Ingest, the metrics route,
    the SLA service and the workers therefore share one client and one token
    holder.
    """
    return InfluxStore(get_settings())


def reset_influx_cache() -> None:
    """Forget the cached store so the next ``get_influx()`` builds a fresh one.

    The test suite fakes this module at this boundary, and a test that runs two
    event loops must reset between them because the underlying aiohttp session
    is loop-bound.
    """
    get_influx.cache_clear()
