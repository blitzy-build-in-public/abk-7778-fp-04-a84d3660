"""Unit tests for ``app.influx.client``: the control plane's only InfluxDB door.

``app/influx/client.py`` holds the InfluxDB token, is the only caller of ``write_api()``
in the application and is the only place buckets and rollup tasks are created (plans
0.4.4, 0.4.7). Its module docstring carries a numbered test contract of fourteen items;
this suite mirrors all fourteen in that order, one group of tests per item, so a change
that breaks any one of them fails here.

What the suite pins, and why each pin matters:

* **Import purity (item 1).** Importing the module needs no ``FLEETVIEW_*`` variable and
  constructs neither client: a configuration error surfaces at process start, and merely
  importing the token holder cannot open a connection. The check runs in a subprocess so
  the parent suite's ``sys.modules`` and the library's constructors are untouched.
* **The point schema (items 2-6).** ``build_points`` is the whole translation from an
  ``AgentReport`` to line protocol, and InfluxDB rejects a whole batch over one bad tag
  value or one field-key type change, so the measurement, tag and field wiring of plan
  0.7.2, the float rendering of integer-valued fields, the clock-offset shift and the
  ``unknown`` substitution are asserted against the rendered line rather than against the
  module's own constants.
* **The write path (items 7-8).** One bounded write per chunk, the raw bucket from
  settings, a single retry for a transport fault, a timeout or a 5xx, and
  ``AppError(storage_unavailable, 503)`` for everything that still fails — which is what
  makes ingest answer ``503`` so the agent spools (plan 0.3.3). A 4xx other than 408 and
  429 is a permanent rejection: never retried, raised as ``validation_error``/``422`` with
  ``retryable: False`` so ingest does not spool that report for ever (plan 0.14.1). Each
  of those errors carries a fixed operator-facing sentence — the driver's exception text
  names the store's host, port and TLS mode, so it is redacted, logged server-side and
  never echoed in the message or the details (plan 0.7.3) — and neither the error message
  nor a log line carries the token (plan 0.4.7).
* **The query path (item 9).** A chart endpoint must answer ``storage_unavailable`` rather
  than an empty series, reads are never retried, and the message is the same fixed
  sentence with the redacted driver detail on the log line alone.
* **Bootstrap (items 10-11).** ``ensure_buckets`` and ``ensure_tasks`` are idempotent,
  never raise, record a redacted reason in ``bootstrap_error`` for ``GET /system/health``
  and keep one error slot per scope so neither clears the other (plan 0.7.4), converge
  an existing bucket to the retention and shard group of ``BUCKET_SPECS`` (plan 0.4.4),
  and report a rollup task whose latest run failed.
* **Health and shutdown (items 12-13).** ``ping`` answers ``True`` or ``False`` within its
  two-second timeout; ``close`` is idempotent and safe on a store that never opened a
  client.
* **The process-wide store (item 14).** ``get_influx`` caches one instance and
  ``reset_influx_cache`` clears it; an autouse fixture resets the cache so no test depends
  on another's.

Nothing here touches the network, a database or a real InfluxDB: every ``influxdb_client``
object the module reaches (``InfluxDBClientAsync``, ``WriteApiAsync``, ``QueryApiAsync``,
``InfluxDBClient``, ``BucketsApi``, ``TasksApi``) is replaced by a double that records the
calls it saw, and the ``Settings`` values are built in-process from fixed literals.
"""

from __future__ import annotations

import asyncio
import io
import json
import logging
import os
import re
import subprocess
import sys
import time
from collections.abc import Iterator, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from influxdb_client.client.exceptions import InfluxDBError
from influxdb_client.client.flux_table import FluxRecord, FluxTable, TableList
from influxdb_client.client.write.point import Point
from influxdb_client.domain.bucket import Bucket
from influxdb_client.domain.bucket_retention_rules import BucketRetentionRules
from influxdb_client.domain.task_create_request import TaskCreateRequest
from influxdb_client.domain.task_update_request import TaskUpdateRequest
from influxdb_client.domain.write_precision import WritePrecision
from influxdb_client.rest import ApiException
from urllib3 import HTTPResponse

import app.influx.client as client_module
from app.influx.client import (
    BUCKET_SPECS,
    CPU_FIELDS,
    CPU_TAG_CPU_TOTAL,
    DISK_FIELDS,
    MEASUREMENT_CPU,
    MEASUREMENT_DISK,
    MEASUREMENT_MEM,
    MEASUREMENT_NET,
    MEM_FIELDS,
    NET_FIELDS,
    TAG_CPU,
    TAG_DEVICE,
    TAG_FSTYPE,
    TAG_HOST_ID,
    TAG_INTERFACE,
    TAG_PATH,
    InfluxStore,
    build_points,
    get_influx,
    reset_influx_cache,
)
from app.influx.tasks import TASK_DEFINITIONS
from app.schemas.agent import AgentReport, DiskMetrics
from app.schemas.common import AppError, ErrorCode
from app.settings import Settings

ULID = "01JQ8Z6T9K4M2X5V7B1C3D5E7F"
COLLECTED_AT = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)

# The InfluxDB token is assembled at run time so no literal secret sits in the file. It is
# the value ``Settings`` registers as a known secret, which is what makes ``redact`` strip
# it from an error message carrying it verbatim.
INFLUX_TOKEN = "influx-unit" + "-token" * 3
INFLUX_URL = "http://127.0.0.1:20002"
INFLUX_ORG = "acme"
# Bucket names come from settings (plan 0.4.7), so the suite configures names of its own:
# a bucket name baked into the module would show up here as a mismatch.
BUCKETS = {"raw": "site_raw", "5m": "site_5m", "1h": "site_1h"}
BUCKET_NAMES = ("site_raw", "site_5m", "site_1h")

# The one Flux query the query-path tests send; nothing in the module rewrites it.
FLUX_QUERY = 'from(bucket: "site_raw")\n    |> range(start: -1h)'

# Fields the batch envelope carries, which the InfluxDB schema has no place for.
ENVELOPE_ONLY_KEYS = (
    "usage_total",
    "sequence",
    "interval_seconds",
    "agent_version",
    "spool_dropped",
)

_TASK_NAME = re.compile(r'option task = \{name: "([^"]+)"')


# --- Report and settings fixtures -----------------------------------------------


def _cpu(**overrides: object) -> dict[str, object]:
    payload: dict[str, object] = {
        "usage_user": 41.2,
        "usage_system": 12.7,
        "usage_idle": 44.9,
        "usage_iowait": 1.1,
        "usage_steal": 0.0,
    }
    payload.update(overrides)
    return payload


def _mem(**overrides: object) -> dict[str, object]:
    payload: dict[str, object] = {
        "used_percent": 63.4,
        "used_bytes": 4_257_218_560,
        "available_bytes": 2_458_353_664,
        "total_bytes": 8_323_203_072,
        "cached_bytes": 1_752_207_360,
        "swap_used_percent": 2.0,
    }
    payload.update(overrides)
    return payload


def _disk(**overrides: object) -> dict[str, object]:
    payload: dict[str, object] = {
        "device": "/dev/vda1",
        "path": "/",
        "fstype": "ext4",
        "used_percent": 71.8,
        "used_bytes": 26_843_545_600,
        "free_bytes": 10_737_418_240,
        "total_bytes": 40_265_318_400,
        "inodes_free": 1_183_422,
    }
    payload.update(overrides)
    return payload


def _net(**overrides: object) -> dict[str, object]:
    payload: dict[str, object] = {
        "interface": "eth0",
        "recv_bps": 1_827_341.5,
        "sent_bps": 923_004.2,
        "recv_errors": 0,
        "sent_errors": 0,
    }
    payload.update(overrides)
    return payload


def _metrics(**overrides: object) -> dict[str, object]:
    payload: dict[str, object] = {
        "cpu": _cpu(),
        "mem": _mem(),
        "disk": [_disk()],
        "net": [_net()],
    }
    payload.update(overrides)
    return payload


def _report(**overrides: object) -> AgentReport:
    payload: dict[str, object] = {
        "schema_version": 1,
        "host_id": ULID,
        "sequence": 1842,
        "collected_at": COLLECTED_AT,
        "interval_seconds": 30,
        "clock_offset_ms": 42,
        "agent_version": "1.0.0",
        "metrics": _metrics(),
        "inventory": {"hostname": "web-1"},
        "spool_dropped": 3,
    }
    payload.update(overrides)
    return AgentReport.model_validate(payload)


def _settings(**overrides: object) -> Settings:
    """Return a validated configuration holding this suite's fixed store values."""
    payload: dict[str, object] = {
        "jwt_secret": "unit-jwt" + "-secret" * 5,
        "agent_token_pepper": "unit-pepper" + "-pepper" * 3,
        "database_url": "postgresql+asyncpg://fleetview@127.0.0.1:5432/fleetview",
        "influx_url": INFLUX_URL,
        "influx_token": INFLUX_TOKEN,
        "influx_org": INFLUX_ORG,
        "influx_bucket_raw": BUCKETS["raw"],
        "influx_bucket_5m": BUCKETS["5m"],
        "influx_bucket_1h": BUCKETS["1h"],
    }
    payload.update(overrides)
    return Settings(**payload)


def _nanoseconds(moment: datetime) -> int:
    """Return whole nanoseconds between the Unix epoch and an aware datetime."""
    return (moment.astimezone(UTC) - EPOCH) // timedelta(microseconds=1) * 1_000


def _parts(point: Point) -> tuple[str, dict[str, str], dict[str, str], int]:
    """Split a rendered line into its measurement, tags, fields and nanosecond timestamp."""
    head, fields_text, timestamp = point.to_line_protocol().split(" ")
    measurement, *tag_parts = head.split(",")
    tags = dict(tag_part.split("=", 1) for tag_part in tag_parts)
    fields = dict(field.split("=", 1) for field in fields_text.split(","))
    return measurement, tags, fields, int(timestamp)


def _points(count: int) -> list[Point]:
    """Return ``count`` distinguishable points for the write-path tests."""
    return [
        Point(MEASUREMENT_CPU).tag(TAG_HOST_ID, ULID).field("usage_idle", float(index))
        for index in range(count)
    ]


def _table(count: int, *, start: int, table: int = 0) -> FluxTable:
    """Return a ``FluxTable`` holding ``count`` records numbered from ``start``."""
    flux_table = FluxTable()
    for value in range(start, start + count):
        flux_table.records.append(FluxRecord(table, values={"_value": value}))
    return flux_table


# --- Doubles for the influxdb_client objects the module reaches ------------------


class _FakeWriteApi:
    """Stands in for ``WriteApiAsync``: records each call and replays queued failures."""

    def __init__(self, failures: Sequence[BaseException] = ()) -> None:
        self.calls: list[dict[str, Any]] = []
        self.failures: list[BaseException] = list(failures)

    async def write(self, **kwargs: Any) -> None:
        self.calls.append(kwargs)
        if self.failures:
            raise self.failures.pop(0)


class _FakeQueryApi:
    """Stands in for ``QueryApiAsync``: records the Flux text and answers or raises."""

    def __init__(self, result: object = None, failure: BaseException | None = None) -> None:
        self.calls: list[str] = []
        self.result = result
        self.failure = failure

    async def query(self, flux: str) -> object:
        self.calls.append(flux)
        if self.failure is not None:
            raise self.failure
        return self.result


class _FakeAsyncClient:
    """Stands in for ``InfluxDBClientAsync``: the async surface the store reaches for."""

    def __init__(
        self,
        write_api: _FakeWriteApi,
        query_api: _FakeQueryApi,
        *,
        ping_result: object = True,
        ping_delay: float = 0.0,
        ping_failure: BaseException | None = None,
        close_failure: BaseException | None = None,
    ) -> None:
        self._write_api = write_api
        self._query_api = query_api
        self._ping_result = ping_result
        self._ping_delay = ping_delay
        self._ping_failure = ping_failure
        self._close_failure = close_failure
        self.write_api_calls = 0
        self.query_api_calls = 0
        self.close_calls = 0

    def write_api(self) -> _FakeWriteApi:
        self.write_api_calls += 1
        return self._write_api

    def query_api(self) -> _FakeQueryApi:
        self.query_api_calls += 1
        return self._query_api

    async def ping(self) -> object:
        if self._ping_delay:
            await asyncio.sleep(self._ping_delay)
        if self._ping_failure is not None:
            raise self._ping_failure
        return self._ping_result

    async def close(self) -> None:
        self.close_calls += 1
        if self._close_failure is not None:
            raise self._close_failure


class _FakeBucketsApi:
    """Stands in for ``BucketsApi``: answers the listing, keeps what it creates and patches.

    ``find_buckets`` of 1.50.0 answers a ``Buckets`` object holding ``.buckets``, which the
    double reproduces, and a created bucket is listed afterwards as the server would do.
    ``update_bucket`` records the ``Bucket`` it was handed and applies its retention rules
    to the stored bucket, so a second ``ensure_buckets`` sees the converged values.
    """

    def __init__(self, existing: Sequence[object] = (), failure: BaseException | None = None):
        self.buckets: list[object] = list(existing)
        self.failure = failure
        self.update_failure: BaseException | None = None
        self.find_calls = 0
        self.created: list[dict[str, Any]] = []
        self.updated: list[object] = []

    def find_buckets(self) -> object:
        self.find_calls += 1
        if self.failure is not None:
            raise self.failure
        return SimpleNamespace(buckets=list(self.buckets))

    def create_bucket(self, **kwargs: Any) -> object:
        self.created.append(kwargs)
        bucket = SimpleNamespace(
            id=f"created-bucket-{len(self.buckets)}",
            name=kwargs["bucket_name"],
            description=kwargs.get("description"),
            retention_rules=list(kwargs["retention_rules"]),
        )
        self.buckets.append(bucket)
        return bucket

    def update_bucket(self, bucket: object) -> object:
        self.updated.append(bucket)
        if self.update_failure is not None:
            raise self.update_failure
        for stored in self.buckets:
            if getattr(stored, "name", None) != getattr(bucket, "name", None):
                continue
            stored.retention_rules = list(getattr(bucket, "retention_rules", None) or [])
            description = getattr(bucket, "description", None)
            if description is not None:
                stored.description = description
        return bucket


class _TasksApiBase:
    """Shared by the task API doubles: find by name, create, update and list runs."""

    def __init__(
        self,
        tasks: Sequence[object] = (),
        find_failure: BaseException | None = None,
        runs: Mapping[str, Sequence[object]] | None = None,
        get_runs_failure: BaseException | None = None,
    ) -> None:
        self.tasks: list[Any] = list(tasks)
        self.find_failure = find_failure
        self.runs: dict[str, list[object]] = {
            task_id: list(task_runs) for task_id, task_runs in (runs or {}).items()
        }
        self.get_runs_failure = get_runs_failure
        self.find_calls: list[dict[str, Any]] = []
        self.run_calls: list[dict[str, Any]] = []
        self.created: list[TaskCreateRequest] = []
        self.updates: list[tuple[str, TaskUpdateRequest]] = []

    def find_tasks(self, **kwargs: Any) -> list[object]:
        """Answer the tasks matching ``name``, as ``TasksApi.find_tasks`` does."""
        self.find_calls.append(kwargs)
        if self.find_failure is not None:
            raise self.find_failure
        name = kwargs.get("name")
        return [task for task in self.tasks if getattr(task, "name", None) == name]

    def get_runs(self, task_id: str, **kwargs: Any) -> list[object]:
        """Answer the runs of ``task_id`` newest first, as ``TasksApi.get_runs`` does.

        A task with no recorded runs answers the empty list — what a task created a
        moment ago returns — and ``limit`` is honoured the way the API does it.
        """
        self.run_calls.append({"task_id": task_id, **kwargs})
        if self.get_runs_failure is not None:
            raise self.get_runs_failure
        recorded = list(self.runs.get(task_id, []))
        limit = kwargs.get("limit")
        return recorded[:limit] if isinstance(limit, int) else recorded

    def create_task(self, task_create_request: TaskCreateRequest) -> object:
        """Record the request and register the task the server would create from it."""
        self.created.append(task_create_request)
        task = SimpleNamespace(
            id=f"influx-task-{len(self.tasks)}",
            name=_task_name(task_create_request.flux),
            flux=task_create_request.flux,
            status=task_create_request.status,
        )
        self.tasks.append(task)
        return task

    def _apply_update(self, task_id: str, request: TaskUpdateRequest) -> None:
        self.updates.append((task_id, request))
        for task in self.tasks:
            if getattr(task, "id", None) != task_id:
                continue
            if request.flux is not None:
                task.flux = request.flux
            if request.status is not None:
                task.status = request.status


class _PartialUpdateTasksApi(_TasksApiBase):
    """A ``TasksApi`` with the partial-update call of influxdb-client 1.50.0."""

    def update_task_request(self, task_id: str, request: TaskUpdateRequest) -> None:
        self._apply_update(task_id, request)


class _WholeUpdateTasksApi(_TasksApiBase):
    """A double exposing only the two-argument ``update_task`` form."""

    def update_task(self, task_id: str, request: TaskUpdateRequest) -> None:
        self._apply_update(task_id, request)


class _NoUpdateTasksApi(_TasksApiBase):
    """A double exposing no task update method at all."""


def _task_name(flux: str) -> str | None:
    """Return the task name InfluxDB reads off the body's ``option task`` record."""
    match = _TASK_NAME.search(flux)
    return match.group(1) if match else None


def _run(
    status: str,
    *,
    log: Sequence[object] | None = None,
    scheduled_for: datetime | None = None,
    started_at: datetime | None = None,
    run_id: str = "run-1",
) -> SimpleNamespace:
    """Return one task run as ``TasksApi.get_runs`` of 1.50.0 answers it."""
    return SimpleNamespace(
        id=run_id,
        status=status,
        scheduled_for=scheduled_for or COLLECTED_AT,
        started_at=started_at or scheduled_for or COLLECTED_AT,
        log=list(log) if log is not None else [],
    )


def _task_api(
    style: str,
    tasks: Sequence[object],
    find_failure: BaseException | None,
    runs: Mapping[str, Sequence[object]] | None,
    get_runs_failure: BaseException | None,
) -> _TasksApiBase:
    """Build the task API double whose update surface matches ``style``."""
    if style == "request":
        return _PartialUpdateTasksApi(tasks, find_failure, runs, get_runs_failure)
    if style == "plain":
        return _WholeUpdateTasksApi(tasks, find_failure, runs, get_runs_failure)
    if style == "none":
        return _NoUpdateTasksApi(tasks, find_failure, runs, get_runs_failure)
    raise ValueError(f"unknown update style {style!r}")


class _FakeAdminClient:
    """Stands in for the synchronous ``InfluxDBClient`` used only for bootstrap."""

    def __init__(
        self,
        buckets_api: _FakeBucketsApi,
        tasks_api: _TasksApiBase,
        *,
        api_failure: BaseException | None = None,
        close_failure: BaseException | None = None,
    ) -> None:
        self._buckets_api = buckets_api
        self._tasks_api = tasks_api
        self._api_failure = api_failure
        self._close_failure = close_failure
        self.close_calls = 0

    def buckets_api(self) -> _FakeBucketsApi:
        if self._api_failure is not None:
            raise self._api_failure
        return self._buckets_api

    def tasks_api(self) -> _TasksApiBase:
        if self._api_failure is not None:
            raise self._api_failure
        return self._tasks_api

    def close(self) -> None:
        self.close_calls += 1
        if self._close_failure is not None:
            raise self._close_failure


class _Fakes:
    """The doubles the module reaches, and the record of how it constructed them."""

    def __init__(
        self,
        *,
        write_failures: Sequence[BaseException] = (),
        query_result: object = None,
        query_failure: BaseException | None = None,
        ping_result: object = True,
        ping_delay: float = 0.0,
        ping_failure: BaseException | None = None,
        async_close_failure: BaseException | None = None,
        admin_close_failure: BaseException | None = None,
        admin_failure: BaseException | None = None,
        buckets: Sequence[object] = (),
        find_buckets_failure: BaseException | None = None,
        tasks: Sequence[object] = (),
        find_tasks_failure: BaseException | None = None,
        runs: Mapping[str, Sequence[object]] | None = None,
        get_runs_failure: BaseException | None = None,
        update_style: str = "request",
    ) -> None:
        self.write = _FakeWriteApi(write_failures)
        self.query = _FakeQueryApi(query_result, query_failure)
        self.buckets = _FakeBucketsApi(buckets, find_buckets_failure)
        self.tasks = _task_api(update_style, tasks, find_tasks_failure, runs, get_runs_failure)
        self._async_options: dict[str, Any] = {
            "ping_result": ping_result,
            "ping_delay": ping_delay,
            "ping_failure": ping_failure,
            "close_failure": async_close_failure,
        }
        self._admin_options: dict[str, Any] = {
            "api_failure": admin_failure,
            "close_failure": admin_close_failure,
        }
        self.async_kwargs: list[dict[str, object]] = []
        self.admin_kwargs: list[dict[str, object]] = []
        self.async_clients: list[_FakeAsyncClient] = []
        self.admin_clients: list[_FakeAdminClient] = []

    def build_async_client(self, **kwargs: object) -> _FakeAsyncClient:
        """Take ``InfluxDBClientAsync``'s place and record its construction arguments."""
        self.async_kwargs.append(kwargs)
        client = _FakeAsyncClient(self.write, self.query, **self._async_options)
        self.async_clients.append(client)
        return client

    def build_admin_client(self, **kwargs: object) -> _FakeAdminClient:
        """Take ``InfluxDBClient``'s place and record its construction arguments."""
        self.admin_kwargs.append(kwargs)
        client = _FakeAdminClient(self.buckets, self.tasks, **self._admin_options)
        self.admin_clients.append(client)
        return client


def _store(monkeypatch: pytest.MonkeyPatch, **options: Any) -> tuple[InfluxStore, _Fakes]:
    """Return a store over the doubles, wired onto the module the store calls."""
    fakes = _Fakes(**options)
    monkeypatch.setattr(client_module, "InfluxDBClientAsync", fakes.build_async_client)
    monkeypatch.setattr(client_module, "InfluxDBClient", fakes.build_admin_client)
    return InfluxStore(_settings()), fakes


def _influx_error(status: int, message: str) -> InfluxDBError:
    """Return an ``InfluxDBError`` carrying ``status`` on ``response``, as 1.50.0 raises it."""
    response = HTTPResponse(
        body=io.BytesIO(json.dumps({"message": message}).encode()),
        status=status,
        headers={"Content-Type": "application/json"},
        preload_content=False,
    )
    return InfluxDBError(response=response)


# Failure factories rather than instances: each test invocation takes its own exception.
RETRYABLE_FAILURES = [
    pytest.param(lambda: _influx_error(503, "upstream unavailable"), id="influxdb-error-503"),
    pytest.param(
        lambda: ApiException(status=503, reason="service unavailable"), id="api-exception-503"
    ),
    pytest.param(lambda: ConnectionRefusedError("connection refused"), id="connection-refused"),
    pytest.param(lambda: OSError("network is unreachable"), id="oserror"),
    pytest.param(lambda: TimeoutError("timed out"), id="timeout"),
]

# A 4xx other than 408/429 is a permanent rejection: one attempt, validation_error/422.
REJECTED_FAILURES = [
    pytest.param(
        lambda: ApiException(status=401, reason="unauthorized"),
        401,
        id="api-exception-401-bad-token",
    ),
    pytest.param(
        lambda: _influx_error(400, "invalid line protocol"), 400, id="influxdb-error-400-malformed"
    ),
    pytest.param(
        lambda: ApiException(status=422, reason="field type conflict"),
        422,
        id="api-exception-422-field-type-conflict",
    ),
]

# Faults that stay storage_unavailable/503 without an immediate retry: 408 and 429 are
# availability answers, and a fault carrying no HTTP status is unknown rather than a
# rejection the store made.
NON_RETRYABLE_AVAILABILITY_FAILURES = [
    pytest.param(
        lambda: ApiException(status=408, reason="request timeout"), id="api-exception-408"
    ),
    pytest.param(
        lambda: ApiException(status=429, reason="too many requests"), id="api-exception-429"
    ),
    pytest.param(
        lambda: InfluxDBError(message="no response"), id="influxdb-error-without-a-status"
    ),
    pytest.param(lambda: ValueError("unexpected failure"), id="value-error"),
]


@pytest.fixture(autouse=True)
def _forget_the_cached_store() -> Iterator[None]:
    """Contract item 14: no test inherits another's cached process-wide store."""
    reset_influx_cache()
    yield
    reset_influx_cache()


# --- Contract item 1: import purity ----------------------------------------------


def test_import_needs_no_environment_and_constructs_no_client() -> None:
    """Contract item 1: the module imports with no ``FLEETVIEW_*`` set and builds nothing.

    Run in a subprocess so the parent suite's ``sys.modules`` is untouched and no other
    test's configuration can mask a regression here. The library's constructors are
    replaced before the import, so a client built at import time would raise.
    """
    backend_root = Path(__file__).resolve().parents[2]
    environment = {
        key: value for key, value in os.environ.items() if not key.startswith("FLEETVIEW_")
    }
    script = (
        "import influxdb_client.client.influxdb_client as sync_module\n"
        "import influxdb_client.client.influxdb_client_async as async_module\n"
        "constructed = []\n"
        "def _refuse(*args, **kwargs):\n"
        "    constructed.append(kwargs)\n"
        "    raise AssertionError('app.influx.client built a client while importing')\n"
        "sync_module.InfluxDBClient = _refuse\n"
        "async_module.InfluxDBClientAsync = _refuse\n"
        "import app.influx.client as client\n"
        "assert client.InfluxDBClient is _refuse, 'the module kept its own reference'\n"
        "assert client.InfluxDBClientAsync is _refuse, 'the module kept its own reference'\n"
        "assert constructed == [], constructed\n"
        "assert client.get_influx.cache_info().currsize == 0, 'a store was built at import'\n"
        "print(client.__name__, len(client.BUCKET_SPECS))\n"
    )
    result = subprocess.run(  # noqa: S603 - fixed argv against this interpreter, no shell
        [sys.executable, "-c", script],
        cwd=backend_root,
        env=environment,
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "app.influx.client 3"


# --- Contract items 2-6: the point schema ----------------------------------------


def test_exported_schema_constants_are_the_plan_schema() -> None:
    """Contract item 2: the exported names spell plan 0.7.2 literally, usage_total absent."""
    assert (
        MEASUREMENT_CPU,
        MEASUREMENT_MEM,
        MEASUREMENT_DISK,
        MEASUREMENT_NET,
    ) == ("cpu", "mem", "disk", "net")
    assert (
        TAG_HOST_ID,
        TAG_CPU,
        TAG_DEVICE,
        TAG_PATH,
        TAG_FSTYPE,
        TAG_INTERFACE,
    ) == ("host_id", "cpu", "device", "path", "fstype", "interface")
    assert CPU_TAG_CPU_TOTAL == "cpu-total"
    assert CPU_FIELDS == ("usage_user", "usage_system", "usage_idle", "usage_iowait", "usage_steal")
    assert MEM_FIELDS == (
        "used_percent",
        "used_bytes",
        "available_bytes",
        "total_bytes",
        "cached_bytes",
        "swap_used_percent",
    )
    assert DISK_FIELDS == (
        "used_percent",
        "used_bytes",
        "free_bytes",
        "total_bytes",
        "inodes_free",
    )
    assert NET_FIELDS == ("recv_bps", "sent_bps", "recv_errors", "sent_errors")
    assert "usage_total" not in CPU_FIELDS


def test_build_points_writes_one_point_per_family_with_the_plan_tags_and_fields() -> None:
    """Contract item 2: cpu, mem, disk and net, in that order, tagged and fielded as planned."""
    points = build_points(_report())

    assert [_parts(point)[0] for point in points] == ["cpu", "mem", "disk", "net"]

    cpu, mem, disk, net = (_parts(point) for point in points)
    assert cpu[1] == {"host_id": ULID, "cpu": "cpu-total"}
    assert set(cpu[2]) == set(CPU_FIELDS)
    assert cpu[2]["usage_user"] == "41.2"
    assert mem[1] == {"host_id": ULID}
    assert set(mem[2]) == set(MEM_FIELDS)
    assert mem[2]["used_bytes"] == "4257218560"
    assert disk[1] == {"host_id": ULID, "device": "/dev/vda1", "path": "/", "fstype": "ext4"}
    assert set(disk[2]) == set(DISK_FIELDS)
    assert disk[2]["inodes_free"] == "1183422"
    assert net[1] == {"host_id": ULID, "interface": "eth0"}
    assert set(net[2]) == set(NET_FIELDS)
    assert net[2]["recv_bps"] == "1827341.5"


def test_build_points_writes_one_disk_point_per_filesystem_and_net_point_per_interface() -> None:
    """Contract item 2: the disk and net families carry one point per reported series."""
    report = _report(
        metrics=_metrics(
            disk=[_disk(device="/dev/vda1", path="/", fstype="ext4"), _disk(path="/srv")],
            net=[_net(interface="eth0"), _net(interface="eth1")],
        )
    )

    points = build_points(report)

    assert [_parts(point)[0] for point in points] == ["cpu", "mem", "disk", "disk", "net", "net"]
    disk_paths = [_parts(point)[1]["path"] for point in points if _parts(point)[0] == "disk"]
    interfaces = [_parts(point)[1]["interface"] for point in points if _parts(point)[0] == "net"]
    assert disk_paths == ["/", "/srv"]
    assert interfaces == ["eth0", "eth1"]


def test_build_points_keeps_the_envelope_fields_out_of_the_points() -> None:
    """Contract item 2: sequence, interval, version and spool_dropped stay in the envelope."""
    report = _report(sequence=1842, interval_seconds=30, agent_version="1.0.0", spool_dropped=3)

    text = "\n".join(point.to_line_protocol() for point in build_points(report))

    for excluded in ENVELOPE_ONLY_KEYS:
        assert excluded not in text


def test_integer_valued_fields_are_written_as_floats_with_no_i_suffix() -> None:
    """Contract item 3: an integer-valued field renders as a float, never with an ``i``.

    One integer write would poison the series for every later report, so every rendered
    field value is a plain number and the whole-number floats lose their trailing ``.0``.
    """
    points = build_points(_report())

    text = "\n".join(point.to_line_protocol() for point in points)

    assert "inodes_free=1183422" in text
    assert "inodes_free=1183422i" not in text
    assert "recv_errors=0" in text
    assert "swap_used_percent=2" in text
    assert "swap_used_percent=2.0" not in text
    for point in points:
        measurement, _tags, fields, _timestamp = _parts(point)
        for field, rendered in fields.items():
            assert "i" not in rendered, f"{measurement}.{field}={rendered} carries an i suffix"
            assert "u" not in rendered, f"{measurement}.{field}={rendered} carries a u suffix"
            float(rendered)


@pytest.mark.parametrize("offset_ms", [5000, 0, -2500], ids=["behind", "no-drift", "ahead"])
def test_clock_offset_shifts_every_point_timestamp_onto_the_fleet_clock(offset_ms: int) -> None:
    """Contract item 4: ``clock_offset_ms`` moves every point's timestamp by the offset."""
    points = build_points(_report(clock_offset_ms=offset_ms))

    expected = _nanoseconds(COLLECTED_AT + timedelta(milliseconds=offset_ms))

    assert {_parts(point)[3] for point in points} == {expected}


def test_reports_thirty_seconds_apart_keep_their_thirty_second_spacing() -> None:
    """Contract item 4: the shift is the same for both reports, so the cadence survives."""
    first = build_points(_report(collected_at=COLLECTED_AT, clock_offset_ms=5000))
    second = build_points(
        _report(collected_at=COLLECTED_AT + timedelta(seconds=30), clock_offset_ms=5000)
    )

    (first_stamp,) = {_parts(point)[3] for point in first}
    (second_stamp,) = {_parts(point)[3] for point in second}

    assert first_stamp == _nanoseconds(COLLECTED_AT + timedelta(seconds=5))
    assert second_stamp - first_stamp == 30_000_000_000


def test_blank_tags_become_unknown_and_no_rendered_line_has_an_empty_tag_value() -> None:
    """Contract item 5: an undeterminable disk or interface identity lands as ``unknown``."""
    report = _report(
        metrics=_metrics(
            disk=[_disk(device="", path="   ", fstype="")],
            net=[_net(interface="")],
        )
    )

    points = build_points(report)
    parsed = [_parts(point) for point in points]

    disk_tags = next(tags for measurement, tags, _fields, _time in parsed if measurement == "disk")
    net_tags = next(tags for measurement, tags, _fields, _time in parsed if measurement == "net")
    assert disk_tags == {
        "host_id": ULID,
        "device": "unknown",
        "path": "unknown",
        "fstype": "unknown",
    }
    assert net_tags == {"host_id": ULID, "interface": "unknown"}
    for line in (point.to_line_protocol() for point in points):
        assert "=," not in line.split(" ")[0], line
        assert not line.split(" ")[0].endswith("="), line
    for _measurement, tags, _fields, _timestamp in parsed:
        assert all(value.strip() for value in tags.values())


def test_tag_value_substitutes_unknown_for_a_missing_or_blank_value() -> None:
    """Contract item 5: the rule holds for a value that is absent as well as one that is blank."""
    assert client_module._tag_value(None) == "unknown"
    assert client_module._tag_value("") == "unknown"
    assert client_module._tag_value(" \t ") == "unknown"
    assert client_module._tag_value("eth0") == "eth0"


def test_a_none_field_value_is_omitted_rather_than_written_as_zero() -> None:
    """Contract item 6: a value the agent could not read is skipped, never written as zero."""
    # The schema types forbid None, so the value is placed past validation: a report can
    # still reach the writer with a reading the agent did not have.
    disk = DiskMetrics.model_construct(
        device="/dev/vda1",
        path="/",
        fstype="ext4",
        used_percent=71.8,
        used_bytes=26_843_545_600,
        free_bytes=10_737_418_240,
        total_bytes=40_265_318_400,
        inodes_free=None,
    )

    points = build_points(_report(metrics=_metrics(disk=[disk])))
    disk_point = next(point for point in points if _parts(point)[0] == "disk")

    fields = _parts(disk_point)[2]
    assert "inodes_free" not in fields
    assert set(fields) == set(DISK_FIELDS) - {"inodes_free"}
    assert "inodes_free" not in disk_point.to_line_protocol()


def test_a_report_with_no_disk_or_net_entries_yields_only_cpu_and_mem() -> None:
    """Contract item 6: an empty family list produces no point at all."""
    points = build_points(_report(metrics=_metrics(disk=[], net=[])))

    assert [_parts(point)[0] for point in points] == ["cpu", "mem"]


def test_a_report_with_no_cpu_measurement_writes_no_cpu_point() -> None:
    """A cycle with no CPU measurement writes no cpu point, and leaves the rest untouched."""
    measured = build_points(_report())

    points = build_points(_report(metrics=_metrics(cpu=None)))

    assert [_parts(point)[0] for point in points] == ["mem", "disk", "net"]
    assert [_parts(point) for point in points] == [_parts(point) for point in measured[1:]]


# --- HTTP status helper, shared by retryability and error mapping ----------------


@pytest.mark.parametrize(
    ("failure", "expected"),
    [
        pytest.param(
            lambda: ApiException(status=401, reason="unauthorized"), 401, id="api-exception-status"
        ),
        pytest.param(
            lambda: _influx_error(503, "upstream unavailable"),
            503,
            id="influxdb-error-response-status",
        ),
        pytest.param(
            lambda: InfluxDBError(message="no response"), None, id="influxdb-error-no-status"
        ),
        pytest.param(lambda: ConnectionRefusedError("refused"), None, id="transport-error"),
        pytest.param(lambda: ValueError("unexpected failure"), None, id="other-exception"),
    ],
)
def test_http_status_reads_the_status_from_either_exception_shape(
    failure: Any, expected: int | None
) -> None:
    """Contract item 8: one helper extracts the status both retryability and mapping use."""
    assert client_module._http_status(failure()) is expected


# --- Contract items 7-8: the write path ------------------------------------------


async def test_write_samples_does_nothing_for_an_empty_sequence(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract item 7: an empty sequence performs no request and builds no client."""
    store, fakes = _store(monkeypatch)

    await store.write_samples([])

    assert fakes.write.calls == []
    assert fakes.async_clients == []


async def test_write_samples_writes_bounded_chunks_to_the_raw_bucket(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract item 7: 2,500 points become three writes of at most 1,000 points each."""
    assert client_module._WRITE_CHUNK == 1_000
    store, fakes = _store(monkeypatch)
    points = _points(2_500)

    await store.write_samples(points)

    assert [len(call["record"]) for call in fakes.write.calls] == [1_000, 1_000, 500]
    for call in fakes.write.calls:
        assert call["bucket"] == "site_raw"
        assert call["org"] == INFLUX_ORG
        assert call["write_precision"] == WritePrecision.NS
    assert fakes.write.calls[0]["record"][0] is points[0]
    assert fakes.write.calls[0]["record"][-1] is points[999]
    assert fakes.write.calls[1]["record"][0] is points[1_000]
    assert fakes.write.calls[1]["record"][-1] is points[1_999]
    assert fakes.write.calls[2]["record"][0] is points[2_000]
    assert fakes.write.calls[2]["record"][-1] is points[-1]
    assert fakes.async_clients[0].write_api_calls == 1
    assert fakes.async_kwargs == [
        {
            "url": INFLUX_URL,
            "token": INFLUX_TOKEN,
            "org": INFLUX_ORG,
            "timeout": client_module._INFLUX_TIMEOUT_MS,
        },
    ]


@pytest.mark.parametrize("failure", RETRYABLE_FAILURES)
async def test_write_retries_a_retryable_failure_once_then_raises_storage_unavailable(
    monkeypatch: pytest.MonkeyPatch, failure: Any
) -> None:
    """Contract item 8: a 5xx, a connection error or a timeout is retried once, then a 503."""
    error = failure()
    store, fakes = _store(monkeypatch, write_failures=[error, error])

    with pytest.raises(AppError) as raised:
        await store.write_samples(_points(1))

    assert len(fakes.write.calls) == 2
    assert raised.value.code is ErrorCode.storage_unavailable
    assert raised.value.status_code == 503
    assert raised.value.details == {"operation": "write"}
    assert raised.value.__cause__ is error
    assert raised.value.message == "time-series store unavailable while writing samples"


async def test_write_retries_once_and_succeeds_when_the_retry_is_accepted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract item 8: exactly one retry, and a retry that works is not a fault."""
    store, fakes = _store(monkeypatch, write_failures=[_influx_error(503, "upstream unavailable")])

    await store.write_samples(_points(3))

    assert len(fakes.write.calls) == 2
    assert len(fakes.write.calls[1]["record"]) == 3


@pytest.mark.parametrize(("failure", "status"), REJECTED_FAILURES)
async def test_write_rejected_with_a_4xx_raises_a_non_retryable_validation_error(
    monkeypatch: pytest.MonkeyPatch, failure: Any, status: int
) -> None:
    """Contract item 8: a 4xx rejection is permanent — one attempt, validation_error/422.

    Answering ``503`` would make ingest tell the agent to spool and retry a report
    that can never be accepted (plan 0.3.3, 0.14.1).
    """
    error = failure()
    store, fakes = _store(monkeypatch, write_failures=[error, error])

    with pytest.raises(AppError) as raised:
        await store.write_samples(_points(1))

    assert len(fakes.write.calls) == 1
    assert raised.value.code is ErrorCode.validation_error
    assert raised.value.status_code == 422
    assert raised.value.details == {"operation": "write", "status": status, "retryable": False}
    assert raised.value.__cause__ is error
    assert raised.value.message == "time-series store rejected the samples"


async def test_a_rejected_write_redacts_the_token_from_its_message_and_log_line(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Contract item 8 and plan 0.4.7: a 4xx detail is redacted and logged, never echoed."""
    error = _influx_error(400, f"bad line protocol for token {INFLUX_TOKEN}")
    store, _fakes = _store(monkeypatch, write_failures=[error, error])

    with (
        caplog.at_level(logging.WARNING, logger="app.influx.client"),
        pytest.raises(AppError) as raised,
    ):
        await store.write_samples(_points(1))

    assert raised.value.code is ErrorCode.validation_error
    reported = " ".join(
        [
            str(raised.value),
            raised.value.message,
            json.dumps(raised.value.details),
            caplog.text,
        ]
    )
    assert INFLUX_TOKEN not in reported
    assert raised.value.message == "time-series store rejected the samples"
    assert "bad line protocol" not in raised.value.message
    assert "bad line protocol for token ***" in caplog.text
    assert "***" in caplog.text


@pytest.mark.parametrize("failure", NON_RETRYABLE_AVAILABILITY_FAILURES)
async def test_write_keeps_storage_unavailable_for_a_fault_that_is_not_a_rejection(
    monkeypatch: pytest.MonkeyPatch, failure: Any
) -> None:
    """Contract item 8: 408, 429 and an unknown fault answer 503 after one attempt."""
    error = failure()
    store, fakes = _store(monkeypatch, write_failures=[error, error])

    with pytest.raises(AppError) as raised:
        await store.write_samples(_points(1))

    assert len(fakes.write.calls) == 1
    assert raised.value.code is ErrorCode.storage_unavailable
    assert raised.value.status_code == 503
    assert raised.value.details == {"operation": "write"}
    assert raised.value.__cause__ is error


async def test_a_write_failure_without_a_message_is_reported_by_its_exception_type(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Contract item 8: an empty exception text still names the failure in the log line."""
    store, _fakes = _store(monkeypatch, write_failures=[TimeoutError(), TimeoutError()])

    with (
        caplog.at_level(logging.WARNING, logger="app.influx.client"),
        pytest.raises(AppError) as raised,
    ):
        await store.write_samples(_points(1))

    assert raised.value.message == "time-series store unavailable while writing samples"
    assert "TimeoutError" not in raised.value.message
    assert "InfluxDB write failed: TimeoutError" in caplog.text


async def test_neither_the_raised_message_nor_a_log_line_carries_the_token(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Contract item 8 and plan 0.4.7: the token stays out of every error string and log line."""
    failure = ConnectionRefusedError(f"dial failed for token {INFLUX_TOKEN}")
    store, _fakes = _store(monkeypatch, write_failures=[failure, failure])

    with (
        caplog.at_level(logging.WARNING, logger="app.influx.client"),
        pytest.raises(AppError) as raised,
    ):
        await store.write_samples(_points(1))

    reported = " ".join(
        [
            str(raised.value),
            raised.value.message,
            json.dumps(raised.value.details),
            caplog.text,
        ]
    )
    assert caplog.records, "the failed write was not logged"
    assert INFLUX_TOKEN not in reported
    assert raised.value.message == "time-series store unavailable while writing samples"
    assert "dial failed" not in raised.value.message
    assert "dial failed for token ***" in caplog.text
    assert INFLUX_TOKEN not in caplog.text


# --- Contract item 9: the query path ---------------------------------------------


async def test_query_flattens_a_table_list_of_two_tables_into_one_record_list(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract item 9: a ``TableList`` of 3 + 2 records flattens to five, in order."""
    tables = TableList([_table(3, start=1, table=0), _table(2, start=4, table=1)])
    store, fakes = _store(monkeypatch, query_result=tables)

    records = await store.query(FLUX_QUERY)

    assert [record["_value"] for record in records] == [1, 2, 3, 4, 5]
    assert records[0] is tables[0].records[0]
    assert records[-1] is tables[1].records[-1]
    assert fakes.query.calls == [FLUX_QUERY]


async def test_query_accepts_a_plain_record_list(monkeypatch: pytest.MonkeyPatch) -> None:
    """Contract item 9: a plain list of records comes back flat and unchanged."""
    records = [FluxRecord(0, values={"_value": 7}), FluxRecord(0, values={"_value": 8})]
    store, _fakes = _store(monkeypatch, query_result=list(records))

    result = await store.query(FLUX_QUERY)

    assert result == records
    assert [record["_value"] for record in result] == [7, 8]


async def test_query_returns_no_records_when_the_client_answers_without_a_result(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract item 9: a client shape that answers nothing yields an empty list, not a raise."""
    store, _fakes = _store(monkeypatch, query_result=None)

    assert await store.query(FLUX_QUERY) == []


async def test_query_raises_storage_unavailable_without_retrying(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Contract item 9: a failing query is one attempt and a 503 ``storage_unavailable``."""
    failure = RuntimeError(f"flux error for token {INFLUX_TOKEN}")
    store, fakes = _store(monkeypatch, query_failure=failure)

    with (
        caplog.at_level(logging.WARNING, logger="app.influx.client"),
        pytest.raises(AppError) as raised,
    ):
        await store.query(FLUX_QUERY)

    assert len(fakes.query.calls) == 1
    assert raised.value.code is ErrorCode.storage_unavailable
    assert raised.value.status_code == 503
    assert raised.value.details == {"operation": "query"}
    assert raised.value.__cause__ is failure
    assert raised.value.message == "time-series store unavailable while querying"
    assert "flux error" not in raised.value.message
    assert "flux error for token ***" in caplog.text
    assert INFLUX_TOKEN not in str(raised.value)
    assert INFLUX_TOKEN not in caplog.text


@pytest.mark.parametrize(("failure", "status"), REJECTED_FAILURES)
async def test_a_query_rejected_with_a_4xx_still_answers_storage_unavailable(
    monkeypatch: pytest.MonkeyPatch, failure: Any, status: int
) -> None:
    """Contract item 9: a read failure is an availability answer, a 4xx included.

    Only a write feeds a spooling agent; a chart query the store rejects is reported
    as ``storage_unavailable`` rather than as a validation error about the dashboard.
    """
    store, fakes = _store(monkeypatch, query_failure=failure())

    with pytest.raises(AppError) as raised:
        await store.query(FLUX_QUERY)

    assert len(fakes.query.calls) == 1
    assert raised.value.code is ErrorCode.storage_unavailable
    assert raised.value.status_code == 503
    assert raised.value.details == {"operation": "query"}


async def test_a_query_failure_without_a_message_is_reported_by_its_exception_type(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Contract item 9: an empty exception text still names the failure in the log line."""
    store, _fakes = _store(monkeypatch, query_failure=RuntimeError())

    with (
        caplog.at_level(logging.WARNING, logger="app.influx.client"),
        pytest.raises(AppError) as raised,
    ):
        await store.query(FLUX_QUERY)

    assert raised.value.message == "time-series store unavailable while querying"
    assert "RuntimeError" not in raised.value.message
    assert "InfluxDB query failed: RuntimeError" in caplog.text


async def test_the_async_client_and_its_api_handles_are_built_once_and_reused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The write, query and health paths share one lazy client and one handle per API."""
    store, fakes = _store(monkeypatch)

    await store.write_samples(_points(2))
    await store.query(FLUX_QUERY)
    await store.query(FLUX_QUERY)
    await store.ping()
    await store.write_samples(_points(1))

    assert len(fakes.async_clients) == 1
    assert fakes.async_clients[0].write_api_calls == 1
    assert fakes.async_clients[0].query_api_calls == 1
    assert len(fakes.write.calls) == 2
    assert len(fakes.query.calls) == 2


async def test_both_clients_are_constructed_with_the_named_module_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The transport policy: one named constant bounds every outbound InfluxDB call."""
    assert client_module._INFLUX_TIMEOUT_MS == 10_000
    store, fakes = _store(monkeypatch)

    await store.write_samples(_points(1))
    assert await store.ensure_buckets() is True

    (async_kwargs,) = fakes.async_kwargs
    (admin_kwargs,) = fakes.admin_kwargs
    assert async_kwargs["timeout"] == 10_000
    assert admin_kwargs["timeout"] == 10_000


# --- Listing helper, shared by both bootstrap paths ------------------------------


@pytest.mark.parametrize(
    ("result", "expected"),
    [
        pytest.param(SimpleNamespace(buckets=["a", "b"]), ["a", "b"], id="wrapped-listing"),
        pytest.param(["a", "b"], ["a", "b"], id="bare-sequence"),
        pytest.param(SimpleNamespace(buckets=7), [], id="listing-not-iterable"),
        pytest.param(7, [], id="result-not-iterable"),
    ],
)
def test_listing_resolves_the_listing_shapes_and_answers_a_list(
    result: object, expected: list[str]
) -> None:
    """The bootstrap listings resolve a ``Buckets``-style wrapper, a bare sequence, and nothing.

    ``BucketsApi.find_buckets`` answers a ``Buckets`` object while ``TasksApi.find_tasks``
    of 1.50.0 already unwraps to a list; a stub of either shape, and one that answers
    something that is not a listing at all, must not change what bootstrap sees.
    """
    assert client_module._listing(result, "buckets") == expected


# --- Contract item 10: bucket bootstrap ------------------------------------------


def test_bucket_specs_are_the_plan_retention_contract() -> None:
    """Contract item 10: the three retention and shard-group pairs of plan 0.4.4."""
    assert [
        (spec.key, spec.retention_seconds, spec.shard_group_seconds) for spec in BUCKET_SPECS
    ] == [
        ("raw", 2_592_000, 86_400),
        ("5m", 15_552_000, 604_800),
        ("1h", 63_072_000, 604_800),
    ]


async def test_ensure_buckets_creates_the_three_missing_buckets_and_nothing_on_a_second_call(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract item 10: idempotent creation with the retention and shard seconds of the plan."""
    # A listing entry without a string name is ignored rather than trusted.
    store, fakes = _store(monkeypatch, buckets=[SimpleNamespace(name=None)])

    assert await store.ensure_buckets() is True
    assert store.bootstrap_error is None

    created = {call["bucket_name"]: call for call in fakes.buckets.created}
    assert list(created) == list(BUCKET_NAMES)
    expected = {
        "site_raw": ("raw", 2_592_000, 86_400),
        "site_5m": ("5m", 15_552_000, 604_800),
        "site_1h": ("1h", 63_072_000, 604_800),
    }
    for name, (key, retention_seconds, shard_group_seconds) in expected.items():
        call = created[name]
        assert call["org"] == INFLUX_ORG
        assert call["description"] == f"Fleetview {key} metrics"
        (rule,) = call["retention_rules"]
        assert isinstance(rule, BucketRetentionRules)
        assert rule.type == "expire"
        assert rule.every_seconds == retention_seconds
        assert rule.shard_group_duration_seconds == shard_group_seconds
    assert fakes.admin_kwargs == [
        {
            "url": INFLUX_URL,
            "token": INFLUX_TOKEN,
            "org": INFLUX_ORG,
            "timeout": client_module._INFLUX_TIMEOUT_MS,
        },
    ]

    assert await store.ensure_buckets() is True
    assert len(fakes.buckets.created) == 3
    assert fakes.buckets.find_calls == 2
    assert len(fakes.admin_clients) == 1
    assert store.bootstrap_error is None


@pytest.mark.parametrize(
    ("rules_factory", "expected_update", "expected_old"),
    [
        pytest.param(lambda: None, None, None, id="no-retention-rules"),
        pytest.param(
            lambda: [SimpleNamespace(every_seconds=None)], None, None, id="interval-absent"
        ),
        pytest.param(
            lambda: [SimpleNamespace(every_seconds=2_592_000, shard_group_duration_seconds=86_400)],
            None,
            None,
            id="matching",
        ),
        pytest.param(
            lambda: [SimpleNamespace(every_seconds=0, shard_group_duration_seconds=604_800)],
            (2_592_000, 86_400),
            "had retention 0 seconds and shard group 604800 seconds",
            id="both-differ-like-the-local-stack",
        ),
        pytest.param(
            lambda: [SimpleNamespace(every_seconds=86_400, shard_group_duration_seconds=86_400)],
            (2_592_000, 86_400),
            "had retention 86400 seconds and shard group 86400 seconds",
            id="retention-differs",
        ),
        pytest.param(
            lambda: [
                SimpleNamespace(every_seconds=2_592_000, shard_group_duration_seconds=604_800)
            ],
            (2_592_000, 86_400),
            "had retention 2592000 seconds and shard group 604800 seconds",
            id="shard-group-differs",
        ),
        pytest.param(
            lambda: [SimpleNamespace(every_seconds=None, shard_group_duration_seconds=604_800)],
            (2_592_000, 86_400),
            "had retention unknown and shard group 604800 seconds",
            id="shard-group-differs-with-unknown-retention",
        ),
    ],
)
async def test_ensure_buckets_converges_an_existing_bucket_to_the_plan_contract(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    rules_factory: Any,
    expected_update: tuple[int, int] | None,
    expected_old: str | None,
) -> None:
    """Contract item 10: a differing retention or shard group is patched once with one warning."""
    bucket = SimpleNamespace(
        id="bucket-raw",
        name="site_raw",
        description="Fleetview raw metrics",
        retention_rules=rules_factory(),
    )
    store, fakes = _store(monkeypatch, buckets=[bucket])

    with caplog.at_level(logging.WARNING, logger="app.influx.client"):
        assert await store.ensure_buckets() is True

    assert store.bootstrap_error is None
    assert [call["bucket_name"] for call in fakes.buckets.created] == ["site_5m", "site_1h"]
    bucket_warnings = [record for record in caplog.records if "site_raw" in record.getMessage()]
    if expected_update is None:
        assert fakes.buckets.updated == []
        assert bucket_warnings == []
        return
    assert len(fakes.buckets.updated) == 1
    updated = fakes.buckets.updated[0]
    assert isinstance(updated, Bucket)
    assert updated.id == "bucket-raw"
    assert updated.name == "site_raw"
    assert updated.description == "Fleetview raw metrics"
    (rule,) = updated.retention_rules
    assert rule.type == "expire"
    assert (rule.every_seconds, rule.shard_group_duration_seconds) == expected_update
    assert (
        bucket.retention_rules[0].every_seconds,
        bucket.retention_rules[0].shard_group_duration_seconds,
    ) == expected_update
    assert len(bucket_warnings) == 1
    message = bucket_warnings[0].getMessage()
    assert expected_old is not None
    assert expected_old in message
    assert (
        f"updated both to the configured {expected_update[0]}-second retention "
        f"and {expected_update[1]}-second shard group" in message
    )


async def test_ensure_buckets_updates_a_differing_bucket_only_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract item 10: the patched rules are read back, so a second call updates nothing."""
    bucket = SimpleNamespace(
        id="bucket-raw",
        name="site_raw",
        description=None,
        retention_rules=[
            SimpleNamespace(every_seconds=0, shard_group_duration_seconds=604_800),
        ],
    )
    store, fakes = _store(monkeypatch, buckets=[bucket])

    assert await store.ensure_buckets() is True
    assert len(fakes.buckets.updated) == 1

    assert await store.ensure_buckets() is True
    assert len(fakes.buckets.updated) == 1
    assert store.bootstrap_error is None


async def test_ensure_buckets_records_a_redacted_failure_when_the_update_raises(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Contract item 10: a rejected patch is a recorded bootstrap failure, never raised."""
    bucket = SimpleNamespace(
        id="bucket-raw",
        name="site_raw",
        description=None,
        retention_rules=[
            SimpleNamespace(every_seconds=0, shard_group_duration_seconds=604_800),
        ],
    )
    store, fakes = _store(monkeypatch, buckets=[bucket])
    fakes.buckets.update_failure = RuntimeError(f"update_bucket rejected token {INFLUX_TOKEN}")

    with caplog.at_level(logging.WARNING, logger="app.influx.client"):
        assert await store.ensure_buckets() is False

    assert store.bootstrap_error is not None
    assert INFLUX_TOKEN not in store.bootstrap_error
    assert "***" in store.bootstrap_error
    assert "InfluxDB bucket bootstrap failed" in caplog.text
    assert INFLUX_TOKEN not in caplog.text


async def test_ensure_buckets_records_a_failure_when_an_existing_bucket_has_no_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract item 10: a bucket the API lists without an id cannot be patched."""
    bucket = SimpleNamespace(
        name="site_raw",
        retention_rules=[
            SimpleNamespace(every_seconds=0, shard_group_duration_seconds=604_800),
        ],
    )
    store, fakes = _store(monkeypatch, buckets=[bucket])

    assert await store.ensure_buckets() is False

    assert store.bootstrap_error is not None
    assert "site_raw" in store.bootstrap_error
    assert "has no id" in store.bootstrap_error
    assert fakes.buckets.updated == []


async def test_ensure_buckets_records_a_redacted_failure_and_clears_it_on_success(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Contract item 10: a failing admin client is recorded in ``bootstrap_error``, never raised."""
    failure = RuntimeError(f"find_buckets rejected token {INFLUX_TOKEN}")
    store, fakes = _store(monkeypatch, find_buckets_failure=failure)

    with caplog.at_level(logging.WARNING, logger="app.influx.client"):
        assert await store.ensure_buckets() is False

    assert store.bootstrap_error is not None
    assert INFLUX_TOKEN not in store.bootstrap_error
    assert "***" in store.bootstrap_error
    assert "InfluxDB bucket bootstrap failed" in caplog.text
    assert INFLUX_TOKEN not in caplog.text

    fakes.buckets.failure = None
    assert await store.ensure_buckets() is True
    assert store.bootstrap_error is None


@pytest.mark.parametrize("method_name", ["ensure_buckets", "ensure_tasks"])
async def test_a_bootstrap_failure_without_a_message_records_the_exception_type(
    monkeypatch: pytest.MonkeyPatch, method_name: str
) -> None:
    """Contract items 10-11: an empty exception text is recorded by its type, never left blank."""
    store, _fakes = _store(monkeypatch, admin_failure=RuntimeError())

    assert await getattr(store, method_name)() is False

    assert store.bootstrap_error == "RuntimeError"


# --- Contract item 11: task bootstrap --------------------------------------------


async def test_ensure_tasks_creates_both_tasks_in_order_with_the_rendered_flux(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract item 11: raw_to_5m then 5m_to_1h, each an active ``TaskCreateRequest``."""
    store, fakes = _store(monkeypatch)

    assert await store.ensure_tasks() is True
    assert store.bootstrap_error is None

    assert [call["name"] for call in fakes.tasks.find_calls] == ["raw_to_5m", "5m_to_1h"]
    requests = fakes.tasks.created
    assert len(requests) == 2
    for request, definition in zip(requests, TASK_DEFINITIONS, strict=True):
        assert isinstance(request, TaskCreateRequest)
        assert request.flux == definition.render(BUCKETS, org=INFLUX_ORG)
        assert request.status == "active"
        assert request.org == INFLUX_ORG
        assert request.description == f"Fleetview rollup {definition.name}"
        # No every/offset argument: the schedule lives in the body's option record only.
        assert set(request.to_dict()) == {"org_id", "org", "status", "flux", "description"}
        assert request.flux.splitlines()[0] == (
            f'option task = {{name: "{definition.name}", '
            f"every: {definition.every}, offset: {definition.offset}}}"
        )

    assert await store.ensure_tasks() is True
    assert len(fakes.tasks.created) == 2
    assert fakes.tasks.updates == []
    assert len(fakes.tasks.find_calls) == 4
    assert len(fakes.admin_clients) == 1


@pytest.mark.parametrize("existing_flux", ["stale body", None], ids=["differs", "unreadable"])
async def test_ensure_tasks_repairs_a_task_whose_flux_differs_with_one_partial_update(
    monkeypatch: pytest.MonkeyPatch, existing_flux: object
) -> None:
    """Contract item 11: a body that differs is repaired once; a task with no body too."""
    existing = SimpleNamespace(id="task-raw", name="raw_to_5m", flux=existing_flux, status="active")
    store, fakes = _store(monkeypatch, tasks=[existing])

    assert await store.ensure_tasks() is True

    assert len(fakes.tasks.updates) == 1
    task_id, request = fakes.tasks.updates[0]
    assert task_id == "task-raw"
    assert request.flux == TASK_DEFINITIONS[0].render(BUCKETS, org=INFLUX_ORG)
    assert request.status is None
    assert existing.flux == request.flux
    assert [created.description for created in fakes.tasks.created] == ["Fleetview rollup 5m_to_1h"]


async def test_ensure_tasks_leaves_a_task_alone_when_only_line_endings_and_space_differ(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract item 11: the comparison tolerates line endings and surrounding space only."""
    body = TASK_DEFINITIONS[0].render(BUCKETS, org=INFLUX_ORG)
    existing = SimpleNamespace(
        id="task-raw",
        name="raw_to_5m",
        flux="\r\n" + body.replace("\n", "\r\n") + "\r\n  ",
        status="active",
    )
    store, fakes = _store(monkeypatch, tasks=[existing])

    assert await store.ensure_tasks() is True

    assert fakes.tasks.updates == []
    assert [created.description for created in fakes.tasks.created] == ["Fleetview rollup 5m_to_1h"]


async def test_ensure_tasks_reactivates_a_paused_task(monkeypatch: pytest.MonkeyPatch) -> None:
    """Contract item 11: a task paused by hand is reactivated so downsampling cannot stop."""
    existing = SimpleNamespace(
        id="task-raw",
        name="raw_to_5m",
        flux=TASK_DEFINITIONS[0].render(BUCKETS, org=INFLUX_ORG),
        status="paused",
    )
    store, fakes = _store(monkeypatch, tasks=[existing])

    assert await store.ensure_tasks() is True

    assert len(fakes.tasks.updates) == 1
    task_id, request = fakes.tasks.updates[0]
    assert task_id == "task-raw"
    assert request.status == "active"
    assert request.flux is None
    assert existing.status == "active"


async def test_ensure_tasks_recreates_a_deleted_task(monkeypatch: pytest.MonkeyPatch) -> None:
    """Contract item 11: a task that no longer exists is created again."""
    existing = SimpleNamespace(
        id="task-5m",
        name="5m_to_1h",
        flux=TASK_DEFINITIONS[1].render(BUCKETS, org=INFLUX_ORG),
        status="active",
    )
    store, fakes = _store(monkeypatch, tasks=[existing])

    assert await store.ensure_tasks() is True

    assert [created.description for created in fakes.tasks.created] == [
        "Fleetview rollup raw_to_5m"
    ]
    assert fakes.tasks.created[0].flux == TASK_DEFINITIONS[0].render(BUCKETS, org=INFLUX_ORG)
    assert fakes.tasks.updates == []


async def test_ensure_tasks_falls_back_to_the_two_argument_update_form(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract item 11: an API exposing only ``update_task(task_id, request)`` still repairs."""
    existing = SimpleNamespace(id="task-raw", name="raw_to_5m", flux="stale body", status="active")
    store, fakes = _store(monkeypatch, tasks=[existing], update_style="plain")

    assert await store.ensure_tasks() is True

    assert [(task_id, request.flux) for task_id, request in fakes.tasks.updates] == [
        ("task-raw", TASK_DEFINITIONS[0].render(BUCKETS, org=INFLUX_ORG)),
    ]


async def test_ensure_tasks_records_a_failure_when_no_task_update_method_exists(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract item 11: an API with no update method at all is a recorded bootstrap failure."""
    existing = SimpleNamespace(id="task-raw", name="raw_to_5m", flux="stale body", status="active")
    store, _fakes = _store(monkeypatch, tasks=[existing], update_style="none")

    assert await store.ensure_tasks() is False

    assert store.bootstrap_error == "InfluxDB task API exposes no task update method"


async def test_ensure_tasks_records_a_failure_when_an_existing_task_has_no_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract item 11: a task the API returns without an id is a recorded failure."""
    existing = SimpleNamespace(
        name="raw_to_5m",
        flux=TASK_DEFINITIONS[0].render(BUCKETS, org=INFLUX_ORG),
        status="active",
    )
    store, _fakes = _store(monkeypatch, tasks=[existing])

    assert await store.ensure_tasks() is False

    assert store.bootstrap_error is not None
    assert "raw_to_5m" in store.bootstrap_error
    assert "has no id" in store.bootstrap_error


async def test_ensure_tasks_records_a_redacted_find_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract item 11: a listing failure is recorded redacted and never raised."""
    failure = RuntimeError(f"find_tasks rejected token {INFLUX_TOKEN}")
    store, _fakes = _store(monkeypatch, find_tasks_failure=failure)

    assert await store.ensure_tasks() is False

    assert store.bootstrap_error is not None
    assert INFLUX_TOKEN not in store.bootstrap_error
    assert "***" in store.bootstrap_error


@pytest.mark.parametrize(
    ("log", "expected"),
    [
        pytest.param([{"message": "first"}, {"message": "  last  "}], "last", id="dicts"),
        pytest.param(
            [SimpleNamespace(message="first"), SimpleNamespace(message="last")],
            "last",
            id="log-events",
        ),
        pytest.param([{"message": "only"}], "only", id="single-entry"),
        pytest.param([], "", id="empty-log"),
        pytest.param(None, "", id="no-log"),
        pytest.param([{"message": 7}, {"message": "   "}], "", id="no-usable-message"),
    ],
)
def test_run_log_message_takes_the_last_usable_message(log: object, expected: str) -> None:
    """Contract item 11: the run log's last message is the error text, never the first."""
    assert client_module._run_log_message(SimpleNamespace(log=log)) == expected


async def test_ensure_tasks_reports_a_failed_latest_run_with_its_redacted_last_log_message(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Contract item 11: a task that exists and fails on every run degrades storage health.

    The message names the task and carries the run log's last entry, redacted, never
    the first entry — which embeds the whole Flux body.
    """
    body = TASK_DEFINITIONS[0].render(BUCKETS, org=INFLUX_ORG)
    existing = SimpleNamespace(id="task-raw", name="raw_to_5m", flux=body, status="active")
    log = [
        {"message": body},
        {"message": f"error @4:21-4:37: duration is not Subtractable (token {INFLUX_TOKEN})"},
    ]
    store, fakes = _store(
        monkeypatch, tasks=[existing], runs={"task-raw": [_run("failed", log=log)]}
    )

    with caplog.at_level(logging.WARNING, logger="app.influx.client"):
        assert await store.ensure_tasks() is False

    reported = store.bootstrap_error
    assert reported is not None
    assert "raw_to_5m" in reported
    assert "duration is not Subtractable" in reported
    assert "option task" not in reported
    assert INFLUX_TOKEN not in reported
    assert "***" in reported
    assert "InfluxDB task bootstrap failed" in caplog.text
    assert INFLUX_TOKEN not in caplog.text
    assert fakes.tasks.run_calls[0] == {"task_id": "task-raw", "limit": 5}
    # The other rollup task is still ensured before the failed run is reported.
    assert [created.description for created in fakes.tasks.created] == ["Fleetview rollup 5m_to_1h"]


async def test_a_failed_run_log_message_is_redacted_then_capped(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract item 11: the recorded log text is redacted before it is capped."""
    existing = SimpleNamespace(
        id="task-raw",
        name="raw_to_5m",
        flux=TASK_DEFINITIONS[0].render(BUCKETS, org=INFLUX_ORG),
        status="active",
    )
    log = [{"message": f"error with token {INFLUX_TOKEN} then " + "x" * 600}]
    store, _fakes = _store(
        monkeypatch, tasks=[existing], runs={"task-raw": [_run("failed", log=log)]}
    )

    assert await store.ensure_tasks() is False

    reported = store.bootstrap_error
    assert reported is not None
    prefix = "task 'raw_to_5m' latest run failed: "
    assert reported.startswith(prefix)
    assert len(reported) <= len(prefix) + 200
    assert reported.endswith("...")
    assert INFLUX_TOKEN not in reported
    assert "***" in reported


async def test_a_failed_run_without_a_log_message_is_reported_by_task_name(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract item 11: a failed run whose log carries nothing still names the task."""
    existing = SimpleNamespace(
        id="task-raw",
        name="raw_to_5m",
        flux=TASK_DEFINITIONS[0].render(BUCKETS, org=INFLUX_ORG),
        status="active",
    )
    store, _fakes = _store(monkeypatch, tasks=[existing], runs={"task-raw": [_run("failed")]})

    assert await store.ensure_tasks() is False

    assert store.bootstrap_error == "task 'raw_to_5m' latest run failed without a log message"


async def test_ensure_tasks_takes_the_newest_run_by_start_time_when_instants_tie(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract item 11: runs sharing one ``scheduled_for`` are ordered by start time.

    InfluxDB orders runs by ``scheduled_for`` descending and leaves runs that share
    one schedule instant unordered (observed on 2.10.3: a failed manual run came
    back ahead of an earlier success at the same instant). The run that started last
    decides, so a later success is not reported as a failure of the task.
    """
    existing = SimpleNamespace(
        id="task-raw",
        name="raw_to_5m",
        flux=TASK_DEFINITIONS[0].render(BUCKETS, org=INFLUX_ORG),
        status="active",
    )
    same_instant = COLLECTED_AT
    runs = [
        _run(
            "failed",
            log=[{"message": "duration is not Subtractable"}],
            scheduled_for=same_instant,
            started_at=same_instant + timedelta(seconds=5),
            run_id="run-b",
        ),
        _run(
            "success",
            log=[{"message": "completed"}],
            scheduled_for=same_instant,
            started_at=same_instant + timedelta(seconds=1),
            run_id="run-a",
        ),
        _run(
            "success",
            log=[{"message": "completed"}],
            scheduled_for=same_instant,
            started_at=same_instant + timedelta(seconds=7),
            run_id="run-c",
        ),
    ]
    store, _fakes = _store(monkeypatch, tasks=[existing], runs={"task-raw": runs})

    assert await store.ensure_tasks() is True
    assert store.bootstrap_error is None


async def test_ensure_tasks_still_reports_a_failure_that_started_last_at_a_tied_instant(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract item 11: the order of equally scheduled runs decides, not their position."""
    existing = SimpleNamespace(
        id="task-raw",
        name="raw_to_5m",
        flux=TASK_DEFINITIONS[0].render(BUCKETS, org=INFLUX_ORG),
        status="active",
    )
    runs = [
        _run(
            "success",
            log=[{"message": "completed"}],
            started_at=COLLECTED_AT + timedelta(seconds=1),
            run_id="run-a",
        ),
        _run(
            "failed",
            log=[{"message": "duration is not Subtractable"}],
            started_at=COLLECTED_AT + timedelta(seconds=4),
            run_id="run-b",
        ),
    ]
    store, _fakes = _store(monkeypatch, tasks=[existing], runs={"task-raw": runs})

    assert await store.ensure_tasks() is False
    assert store.bootstrap_error is not None
    assert "duration is not Subtractable" in store.bootstrap_error


@pytest.mark.parametrize("status", ["success", "canceled"], ids=["succeeded", "not-failed"])
async def test_ensure_tasks_accepts_a_latest_run_that_did_not_fail(
    monkeypatch: pytest.MonkeyPatch, status: str
) -> None:
    """Contract item 11: only a ``failed`` latest run is a bootstrap failure."""
    existing = SimpleNamespace(
        id="task-raw",
        name="raw_to_5m",
        flux=TASK_DEFINITIONS[0].render(BUCKETS, org=INFLUX_ORG),
        status="active",
    )
    store, _fakes = _store(
        monkeypatch, tasks=[existing], runs={"task-raw": [_run(status, log=[{"message": "ok"}])]}
    )

    assert await store.ensure_tasks() is True
    assert store.bootstrap_error is None


async def test_ensure_tasks_treats_a_brand_new_task_with_no_runs_as_healthy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract item 11: a task created a moment ago has no runs and has not failed."""
    store, fakes = _store(monkeypatch)

    assert await store.ensure_tasks() is True

    assert store.bootstrap_error is None
    assert [call["limit"] for call in fakes.tasks.run_calls] == [5, 5]


async def test_a_failed_task_survives_a_successful_ensure_buckets_until_a_later_run_succeeds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract item 11: each bootstrap scope owns its error slot, so neither clears the other."""
    existing = SimpleNamespace(
        id="task-raw",
        name="raw_to_5m",
        flux=TASK_DEFINITIONS[0].render(BUCKETS, org=INFLUX_ORG),
        status="active",
    )
    store, fakes = _store(
        monkeypatch,
        tasks=[existing],
        runs={"task-raw": [_run("failed", log=[{"message": "duration is not Subtractable"}])]},
    )

    assert await store.ensure_tasks() is False
    assert store.bootstrap_error is not None
    assert "raw_to_5m" in store.bootstrap_error

    # A scheduler tick that converges the buckets must not erase the task failure.
    assert await store.ensure_buckets() is True
    assert store.bootstrap_error is not None
    assert "raw_to_5m" in store.bootstrap_error

    # The next tick sees a successful latest run and clears the task slot.
    fakes.tasks.runs["task-raw"] = [_run("success", log=[{"message": "completed"}])]
    assert await store.ensure_tasks() is True
    assert store.bootstrap_error is None


async def test_a_bucket_failure_survives_a_successful_ensure_tasks_until_buckets_converge(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract item 11: a task success does not clear the bucket slot either."""
    store, fakes = _store(monkeypatch, find_buckets_failure=RuntimeError("bucket listing failed"))

    assert await store.ensure_tasks() is True
    assert await store.ensure_buckets() is False
    assert store.bootstrap_error == "bucket listing failed"

    assert await store.ensure_tasks() is True
    assert store.bootstrap_error == "bucket listing failed"

    fakes.buckets.failure = None
    assert await store.ensure_buckets() is True
    assert store.bootstrap_error is None


# --- Contract item 12: the health probe ------------------------------------------


@pytest.mark.parametrize(
    ("answer", "expected"),
    [
        pytest.param(True, True, id="answering"),
        pytest.param("ok", True, id="truthy-non-bool"),
        pytest.param(False, False, id="not-answering"),
        pytest.param(None, False, id="no-answer"),
    ],
)
async def test_ping_reports_whether_influx_answers(
    monkeypatch: pytest.MonkeyPatch, answer: object, expected: bool
) -> None:
    """Contract item 12: ``ping`` answers a bool and never raises."""
    store, _fakes = _store(monkeypatch, ping_result=answer)

    assert await store.ping() is expected


async def test_ping_returns_false_without_raising_when_the_probe_fails(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Contract item 12: a failing probe is ``False``, logged at debug without the token."""
    failure = ConnectionRefusedError(f"refused connection for token {INFLUX_TOKEN}")
    store, _fakes = _store(monkeypatch, ping_failure=failure)

    with caplog.at_level(logging.DEBUG, logger="app.influx.client"):
        assert await store.ping() is False

    assert "InfluxDB ping failed" in caplog.text
    assert INFLUX_TOKEN not in caplog.text


async def test_ping_gives_up_when_the_probe_exceeds_its_two_second_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract item 12: a hung probe is bounded by the two-second timeout."""
    assert client_module._PING_TIMEOUT_SECONDS == 2.0
    store, _fakes = _store(monkeypatch, ping_delay=30.0)

    started = time.monotonic()
    assert await store.ping() is False
    elapsed = time.monotonic() - started

    assert 1.9 <= elapsed < 10.0


# --- Contract item 13: shutdown ---------------------------------------------------


async def test_close_is_a_no_op_on_a_store_that_never_opened_a_client(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract item 13: closing an unused store touches nothing, twice over, and never raises."""
    store, fakes = _store(monkeypatch)

    await store.close()
    await store.close()

    assert fakes.async_clients == []
    assert fakes.admin_clients == []


async def test_close_closes_both_clients_once_and_drops_the_cached_handles(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract item 13: close is idempotent and a later use builds a fresh client."""
    store, fakes = _store(monkeypatch)
    await store.write_samples(_points(1))
    assert await store.ensure_buckets() is True

    await store.close()

    assert fakes.async_clients[0].close_calls == 1
    assert fakes.admin_clients[0].close_calls == 1

    await store.close()

    assert fakes.async_clients[0].close_calls == 1
    assert fakes.admin_clients[0].close_calls == 1

    await store.write_samples(_points(1))

    assert len(fakes.async_clients) == 2
    assert fakes.async_clients[1].write_api_calls == 1


async def test_close_keeps_closing_the_other_client_when_one_close_fails(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Contract item 13: a failing close is logged redacted and never raises during the drain."""
    store, fakes = _store(
        monkeypatch,
        async_close_failure=RuntimeError(f"async close failed for token {INFLUX_TOKEN}"),
        admin_close_failure=RuntimeError("admin close failed"),
    )
    await store.write_samples(_points(1))
    assert await store.ensure_buckets() is True

    with caplog.at_level(logging.WARNING, logger="app.influx.client"):
        await store.close()

    assert fakes.async_clients[0].close_calls == 1
    assert fakes.admin_clients[0].close_calls == 1
    assert "InfluxDB async client close failed" in caplog.text
    assert "InfluxDB admin client close failed" in caplog.text
    assert "admin close failed" in caplog.text
    assert INFLUX_TOKEN not in caplog.text


# --- Contract item 14: the process-wide store ------------------------------------


def test_get_influx_returns_one_cached_store_and_reset_clears_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract item 14: one store per process until ``reset_influx_cache`` clears it."""
    configured = _settings()
    monkeypatch.setattr(client_module, "get_settings", lambda: configured)

    first = get_influx()
    assert isinstance(first, InfluxStore)
    assert get_influx() is first

    reset_influx_cache()

    second = get_influx()
    assert second is not first
    assert get_influx() is second


async def test_a_store_built_without_settings_reads_the_process_configuration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract item 14: the store's own default is ``get_settings()``, bucket names and all."""
    fakes = _Fakes()
    monkeypatch.setattr(client_module, "InfluxDBClientAsync", fakes.build_async_client)
    monkeypatch.setattr(client_module, "InfluxDBClient", fakes.build_admin_client)
    monkeypatch.setattr(client_module, "get_settings", lambda: _settings())

    store = InfluxStore()
    await store.write_samples(_points(1))

    assert fakes.write.calls[0]["bucket"] == "site_raw"
    assert fakes.write.calls[0]["org"] == INFLUX_ORG
