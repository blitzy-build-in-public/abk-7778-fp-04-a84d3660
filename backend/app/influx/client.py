"""InfluxDB access for the control plane: writes, queries and bootstrap.

This module is the single owner of the InfluxDB API token. Every time-series
write, every Flux query and the idempotent creation of buckets and rollup tasks
goes through :class:`InfluxStore`; nothing else in ``app`` imports an
``influxdb_client`` symbol or holds the token (plan 0.4.7). The token is never
logged, never placed in a Flux string, never formatted into an
:class:`~app.schemas.common.AppError` message and never returned by a method:
every error string passes through :func:`app.settings.redact` before it reaches
a log line or an error.

Transport is the async client for all request-path work, so no blocking call
sits on the event loop (plan 0.14.1). The synchronous admin client exists only
for bucket and task bootstrap, and is always driven inside
``asyncio.to_thread``.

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
and the agent spools (plan 0.3.3). A ``4xx`` from InfluxDB is a defect (bad
token, bad line protocol) and is never retried.

Bootstrap
---------
:meth:`InfluxStore.ensure_buckets` and :meth:`InfluxStore.ensure_tasks` are
idempotent and never raise: a failure is logged redacted, stored in
``bootstrap_error`` for ``GET /system/health`` and retried by the scheduler ten
minutes later (plan 0.7.4). An existing bucket is never mutated, because a
retention change on data-bearing data would delete history.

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
   ``AppError(ErrorCode.storage_unavailable, 503)``; a 401 raises immediately;
   neither the raised message nor a log line contains the token;
9. ``query`` flattens a ``TableList`` of two ``FluxTable`` objects (3 + 2
   records) and a plain record list into one flat list, and a failing query
   raises ``AppError(storage_unavailable, 503)``;
10. ``ensure_buckets`` creates the three missing buckets with the retention
    and shard-group seconds of ``BUCKET_SPECS``, creates nothing on a second
    call, never updates a bucket whose retention differs (it logs one warning)
    and returns ``False`` with ``bootstrap_error`` set when the admin client
    raises;
11. ``ensure_tasks`` creates ``raw_to_5m`` then ``5m_to_1h`` from
    ``TaskCreateRequest(flux=<TaskDefinition.render(...)>, status="active")``
    with no ``every``/``offset`` argument, creates nothing on a second call,
    updates a task whose flux differs once, reactivates an inactive task,
    recreates a deleted one and returns ``False`` on failure;
12. ``ping`` returns ``True`` on success and ``False`` without raising when
    the probe fails or exceeds its two-second timeout;
13. ``close`` is idempotent and safe on a store that never opened a client;
14. ``get_influx`` returns one cached instance and ``reset_influx_cache``
    clears it (the test suite fakes this module at that boundary).
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Iterable, Sequence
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
    """
    timestamp = _point_timestamp(report)
    metrics = report.metrics
    points: list[Point] = []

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


def _is_retryable(exc: BaseException) -> bool:
    """Return whether a failed InfluxDB call is worth one immediate retry.

    Transport failures are retryable: ``aiohttp.ClientConnectorError`` is an
    ``OSError`` subclass, so connection refused, DNS failure and reset are all
    covered without importing aiohttp for its exception classes, and a timeout
    is the same class of fault. A server-side 5xx is retryable. Everything else
    — a 4xx from a bad token or a malformed line protocol — is a defect to
    surface immediately rather than wait out.
    """
    if isinstance(exc, (ConnectionError, OSError, TimeoutError)):
        return True
    if isinstance(exc, (InfluxDBError, ApiException)):
        # InfluxDBError of 1.50.0 carries no ``status`` of its own: the HTTP
        # code lives on ``response.status``. ApiException has it directly.
        status = getattr(exc, "status", None) or getattr(
            getattr(exc, "response", None), "status", None
        )
        if isinstance(status, int):
            return 500 <= status < 600
    return False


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


def _retention_mismatch(bucket: object, spec: BucketSpec) -> int | None:
    """Return the bucket's existing ``every_seconds`` when it differs from ``spec``."""
    rules = getattr(bucket, "retention_rules", None)
    if not isinstance(rules, Iterable):
        return None
    for rule in rules:
        every = getattr(rule, "every_seconds", None)
        if isinstance(every, int) and every != spec.retention_seconds:
            return every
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
        # Last bootstrap failure, redacted, for GET /system/health (plan 0.7.4).
        self.bootstrap_error: str | None = None

    # --- Lazily created clients ---------------------------------------------

    def _async(self) -> InfluxDBClientAsync:
        """Return the lazily created async client, constructing it on first use."""
        if self._client_async is None:
            self._client_async = InfluxDBClientAsync(
                url=self._settings.influx_url,
                token=self._settings.influx_token,
                org=self._settings.influx_org,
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
        agent spools (plan 0.3.3). A 4xx is raised immediately: a bad token or
        a malformed line protocol is a defect to surface, not a fault to wait
        out. No message carries the token.
        """
        if not points:
            return
        for start in range(0, len(points), _WRITE_CHUNK):
            chunk = list(points[start : start + _WRITE_CHUNK])
            await self._write_chunk(chunk)

    async def _write_chunk(self, chunk: list[Point]) -> None:
        """Write one bounded chunk, retrying a retryable failure exactly once."""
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
                raise AppError(
                    code=ErrorCode.storage_unavailable,
                    message=f"time-series store unavailable while writing samples: {detail}",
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
        an empty series (plan 0.3.3). A read is not retried: the browser has an
        error state, and silently doubling a chart's latency is worse.
        """
        try:
            result = await self._query_api().query(flux)
        except Exception as exc:
            detail = redact(str(exc)).strip() or type(exc).__name__
            logger.warning("InfluxDB query failed: %s", detail)
            raise AppError(
                code=ErrorCode.storage_unavailable,
                message=f"time-series store unavailable while querying: {detail}",
                status_code=503,
                details={"operation": "query"},
            ) from exc
        return _flatten(result)

    # --- Bootstrap ----------------------------------------------------------

    async def ensure_buckets(self) -> bool:
        """Ensure the three metric buckets exist, without ever raising.

        Idempotent and safe to call from the lifespan and every ten minutes
        from the scheduler (plan 0.7.4). An existing bucket is never mutated:
        creating data-bearing retention changes would delete history, and the
        plan says "created if absent" (plan 0.4.7); a retention difference is
        logged as one warning and left alone.

        Returns ``True`` when all three buckets exist afterwards and ``False``
        when the check failed, in which case the redacted reason is stored in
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
            self.bootstrap_error = None
            return True

    def _ensure_buckets_sync(self) -> None:
        """Create the missing buckets; runs off the event loop in a worker thread."""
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
            differing = _retention_mismatch(bucket, spec)
            if differing is not None:
                logger.warning(
                    "InfluxDB bucket %s keeps its existing retention of %s seconds; "
                    "the configured retention for %s is %s seconds",
                    name,
                    differing,
                    spec.key,
                    spec.retention_seconds,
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

        ``create_task_every`` is deliberately not used: it prepends its own
        ``option task`` line, leaving the body with two conflicting options.
        """
        async with self._bootstrap_lock:
            try:
                await asyncio.to_thread(self._ensure_tasks_sync)
            except Exception as exc:
                self._record_bootstrap_failure("task", exc)
                return False
            self.bootstrap_error = None
            return True

    def _ensure_tasks_sync(self) -> None:
        """Create or repair the rollup tasks; runs off the event loop."""
        api: TasksApi = self._admin().tasks_api()
        buckets = self._settings.influx_buckets
        org = self._settings.influx_org
        for definition in TASK_DEFINITIONS:
            body = definition.render(buckets, org=org)
            found = _listing(api.find_tasks(name=definition.name), "tasks")
            existing = found[0] if found else None
            if existing is None:
                api.create_task(
                    task_create_request=TaskCreateRequest(
                        org=org,
                        flux=body,
                        status="active",
                        description=f"Fleetview rollup {definition.name}",
                    )
                )
                continue
            task_id = getattr(existing, "id", None)
            if task_id is None:
                raise ValueError(f"existing InfluxDB task {definition.name!r} has no id")
            existing_flux = getattr(existing, "flux", None)
            existing_text = existing_flux if isinstance(existing_flux, str) else ""
            if _normalize_flux(existing_text) != _normalize_flux(body):
                _update_task(api, task_id, TaskUpdateRequest(flux=body))
            if getattr(existing, "status", None) != "active":
                _update_task(api, task_id, TaskUpdateRequest(status="active"))

    def _record_bootstrap_failure(self, scope: str, exc: BaseException) -> None:
        """Store and log a redacted bootstrap failure reason."""
        detail = redact(str(exc)).strip() or type(exc).__name__
        self.bootstrap_error = detail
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
