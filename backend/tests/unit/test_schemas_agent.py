"""Unit tests for the agent wire contracts in ``app.schemas.agent``.

Every model in this module is agent-originated, so the tolerance rule is
``extra="ignore"``: a newer agent release may add a key behind the same
``schema_version`` and the report still validates, with the unknown key dropped from
the dump. The strictness is kept where it decides behaviour — ``schema_version``
(only :data:`SUPPORTED_SCHEMA_VERSIONS`), ``host_id`` (a ULID) and ``sequence`` — and
the field names, bounds, defaults and literal vocabularies asserted here are the payload
shape of plan 0.4.2. The models are validated directly: ingest runs these same pydantic
models through ``model_validate`` and serialises through the JSON dump exercised here. A
log line's ``message`` is held to the characters a stored line may carry — no NUL, no DEL
and no unpaired surrogate, since a line is data stored as the file carries it and a tab or
an ANSI escape is ordinary log content — so the boundary answers ``422 message`` instead of
failing the insert; a report's ``agent_version`` is a single-line value and is held to
printable text, because ingest writes it verbatim into ``hosts.agent_version``.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import UTC, datetime, timedelta, timezone

import pytest
from pydantic import BaseModel, ValidationError

from app.agent_hub.protocol import FrameType
from app.schemas import agent
from app.schemas.agent import (
    SUPPORTED_SCHEMA_VERSIONS,
    AgentFrameEnvelope,
    AgentLogBatch,
    AgentLogLine,
    AgentReport,
    ConnectionInfo,
    ContainerInfo,
    CpuMetrics,
    DiskMetrics,
    InterfaceInfo,
    InventoryBlock,
    ListeningPort,
    LogSourceInfo,
    MemMetrics,
    MetricsBlock,
    NetMetrics,
    ProcessInfo,
    ReportAck,
    ServiceCheckResult,
    ServiceSignalIn,
    SystemdUnit,
)

ULID = "01JQ8Z6T9K4M2X5V7B1C3D5E7F"
COLLECTED_AT = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
NAIVE_TIMESTAMP = datetime(2026, 5, 4, 10, 15, 30)
PLUS_TWO = timezone(timedelta(hours=2))
CPU_FIELDS = ("usage_user", "usage_system", "usage_idle", "usage_iowait", "usage_steal")
MEM_BYTE_FIELDS = ("used_bytes", "available_bytes", "total_bytes", "cached_bytes")

# The rule text `AgentLogLine.message` raises, asserted verbatim: a reworded rule is a
# contract change and must fail here rather than pass silently.
_MESSAGE_TEXT_RULE = "message must not contain NUL, DEL or unpaired surrogates"

# The rule text `AgentReport.agent_version` raises, asserted verbatim for the same reason.
_AGENT_VERSION_TEXT_RULE = (
    "agent_version must not contain control characters or unpaired surrogates"
)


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


def _inventory(**overrides: object) -> dict[str, object]:
    payload: dict[str, object] = {
        "hostname": "web-1",
        "fqdn": "web-1.eu-west-1.internal",
        "os": "Debian GNU/Linux 13 (trixie)",
        "kernel": "6.12.9-amd64",
        "arch": "amd64",
        "boot_time": "2026-04-28T03:11:02Z",
        "uptime_seconds": 546_268,
        "load1": 1.42,
        "load5": 1.18,
        "load15": 0.96,
    }
    payload.update(overrides)
    return payload


def _report(**overrides: object) -> dict[str, object]:
    payload: dict[str, object] = {
        "schema_version": 1,
        "host_id": ULID,
        "sequence": 1842,
        "collected_at": "2026-05-04T10:15:30Z",
        "interval_seconds": 30,
        "clock_offset_ms": 42,
        "agent_version": "1.0.0",
        "metrics": _metrics(),
        "inventory": _inventory(),
        "services": [
            {
                "signature": "nginx",
                "unit": "nginx.service",
                "state": "active",
                "ports": [80, 443],
                "checks": [{"name": "http", "status": "ok", "latency_ms": 4}],
            }
        ],
    }
    payload.update(overrides)
    return payload


def _connection(**overrides: object) -> dict[str, object]:
    payload: dict[str, object] = {
        "protocol": "tcp",
        "local_address": "10.0.0.5",
        "local_port": 51234,
        "remote_address": "10.0.0.9",
        "remote_port": 5432,
        "state": "ESTABLISHED",
    }
    payload.update(overrides)
    return payload


_MINIMAL_PAYLOADS: list[tuple[type[BaseModel], dict[str, object]]] = [
    (AgentFrameEnvelope, {"type": "ping"}),
    (AgentLogBatch, {"host_id": ULID, "source_id": 4}),
    (AgentLogLine, {"ts": COLLECTED_AT, "message": "started"}),
    (AgentReport, _report()),
    (ConnectionInfo, _connection()),
    (
        ContainerInfo,
        {"id": "a1b2c3d4e5f6", "name": "web-1", "image": "nginx:1.26", "state": "running"},
    ),
    (CpuMetrics, _cpu()),
    (DiskMetrics, _disk()),
    (InterfaceInfo, {"name": "eth0"}),
    (InventoryBlock, _inventory()),
    (ListeningPort, {"protocol": "tcp", "address": "127.0.0.1", "port": 80}),
    (LogSourceInfo, {"id": "3", "path": "/var/log/syslog"}),
    (MemMetrics, _mem()),
    (MetricsBlock, _metrics()),
    (NetMetrics, _net()),
    (ProcessInfo, {"pid": 1, "name": "systemd"}),
    (ReportAck, {"accepted": True, "duplicate": False}),
    (ServiceCheckResult, {"name": "tcp"}),
    (ServiceSignalIn, {"signature": "redis"}),
    (SystemdUnit, {"name": "nginx.service", "active_state": "active"}),
]


def _items(item: Callable[[int], object]) -> Callable[[int], list[object]]:
    return lambda count: [item(index) for index in range(count)]


# Every collection the ingest contract carries: the model, the smallest valid payload
# around it, the field, the bound and a builder for that many entries. The numbers are
# pinned as literals rather than read from ``app.schemas.agent`` so a silent change to a
# cap fails this test; each mirrors an agent cap (agent/internal/collector and
# agent/internal/config) except the container and interface-address bounds, which the
# agent itself does not cap.
_COLLECTION_BOUNDS = [
    pytest.param(
        MetricsBlock, {"mem": _mem()}, "disk", 64, _items(lambda _: _disk()), id="metrics-disk"
    ),
    pytest.param(
        MetricsBlock, {"mem": _mem()}, "net", 64, _items(lambda _: _net()), id="metrics-net"
    ),
    pytest.param(
        InterfaceInfo,
        {"name": "eth0"},
        "addresses",
        256,
        _items(lambda index: f"10.0.0.{index}"),
        id="interface-addresses",
    ),
    pytest.param(
        ContainerInfo,
        {"id": "a1b2c3d4e5f6", "name": "web-1", "image": "nginx:1.26", "state": "running"},
        "ports",
        1024,
        _items(lambda index: {"PrivatePort": 8000 + index, "Type": "tcp"}),
        id="container-ports",
    ),
    pytest.param(
        ContainerInfo,
        {"id": "a1b2c3d4e5f6", "name": "web-1", "image": "nginx:1.26", "state": "running"},
        "labels",
        256,
        lambda count: {f"label-{index}": "value" for index in range(count)},
        id="container-labels",
    ),
    pytest.param(
        InventoryBlock,
        _inventory(),
        "interfaces",
        64,
        _items(lambda index: {"name": f"eth{index}"}),
        id="inventory-interfaces",
    ),
    pytest.param(
        InventoryBlock,
        _inventory(),
        "listening_ports",
        1024,
        _items(lambda index: {"protocol": "tcp", "address": "127.0.0.1", "port": index}),
        id="inventory-listening-ports",
    ),
    pytest.param(
        InventoryBlock,
        _inventory(),
        "connections",
        2048,
        _items(lambda _: _connection()),
        id="inventory-connections",
    ),
    pytest.param(
        InventoryBlock,
        _inventory(),
        "processes",
        1024,
        _items(lambda index: {"pid": index + 1, "name": "systemd"}),
        id="inventory-processes",
    ),
    pytest.param(
        InventoryBlock,
        _inventory(),
        "units",
        512,
        _items(lambda index: {"name": f"unit-{index}.service", "active_state": "active"}),
        id="inventory-units",
    ),
    pytest.param(
        InventoryBlock,
        _inventory(),
        "containers",
        256,
        _items(
            lambda index: {
                "id": f"c{index}",
                "name": f"web-{index}",
                "image": "nginx:1.26",
                "state": "running",
            }
        ),
        id="inventory-containers",
    ),
    pytest.param(
        InventoryBlock,
        _inventory(),
        "log_sources",
        128,
        _items(lambda index: {"id": str(index + 1), "path": "/var/log/syslog"}),
        id="inventory-log-sources",
    ),
    pytest.param(
        ServiceSignalIn,
        {"signature": "nginx"},
        "ports",
        1024,
        _items(lambda index: index + 1),
        id="service-ports",
    ),
    pytest.param(
        ServiceSignalIn,
        {"signature": "nginx"},
        "checks",
        1152,
        _items(lambda index: {"name": f"check-{index}"}),
        id="service-checks",
    ),
    pytest.param(
        AgentReport,
        _report(),
        "services",
        64,
        _items(lambda index: {"signature": f"svc-{index}"}),
        id="report-services",
    ),
    pytest.param(
        AgentLogBatch,
        {"host_id": ULID, "source_id": 1},
        "lines",
        1000,
        _items(lambda index: {"ts": "2026-05-04T10:15:30Z", "message": f"line {index}"}),
        id="log-batch-lines",
    ),
]


_EXPECTED_FIELDS: list[tuple[type[BaseModel], tuple[str, ...]]] = [
    (AgentFrameEnvelope, ("id", "type", "stream_id", "seq", "payload", "error")),
    (
        AgentLogBatch,
        ("schema_version", "host_id", "source_id", "sent_at", "dropped", "lines"),
    ),
    (AgentLogLine, ("ts", "level", "message")),
    (
        AgentReport,
        (
            "schema_version",
            "host_id",
            "sequence",
            "collected_at",
            "interval_seconds",
            "clock_offset_ms",
            "agent_version",
            "metrics",
            "inventory",
            "services",
            "spool_dropped",
        ),
    ),
    (
        ConnectionInfo,
        (
            "protocol",
            "local_address",
            "local_port",
            "remote_address",
            "remote_port",
            "state",
            "pid",
            "process",
        ),
    ),
    (
        ContainerInfo,
        (
            "id",
            "name",
            "image",
            "image_digest",
            "state",
            "status",
            "ports",
            "labels",
            "compose_project",
        ),
    ),
    (CpuMetrics, CPU_FIELDS),
    (
        DiskMetrics,
        (
            "device",
            "path",
            "fstype",
            "used_percent",
            "used_bytes",
            "free_bytes",
            "total_bytes",
            "inodes_free",
        ),
    ),
    (InterfaceInfo, ("name", "mac", "addresses", "up")),
    (
        InventoryBlock,
        (
            "hostname",
            "fqdn",
            "os",
            "kernel",
            "arch",
            "boot_time",
            "uptime_seconds",
            "load1",
            "load5",
            "load15",
            "interfaces",
            "listening_ports",
            "connections",
            "processes",
            "units",
            "containers",
            "log_sources",
            "systemd",
            "container_runtime_error",
        ),
    ),
    (ListeningPort, ("protocol", "address", "port", "pid", "process")),
    (LogSourceInfo, ("id", "path", "size_bytes", "inode")),
    (
        MemMetrics,
        (
            "used_percent",
            "used_bytes",
            "available_bytes",
            "total_bytes",
            "cached_bytes",
            "swap_used_percent",
        ),
    ),
    (MetricsBlock, ("cpu", "mem", "disk", "net")),
    (NetMetrics, ("interface", "recv_bps", "sent_bps", "recv_errors", "sent_errors")),
    (
        ProcessInfo,
        (
            "pid",
            "ppid",
            "name",
            "user",
            "cpu_percent",
            "rss_bytes",
            "start_time",
            "cmdline_hash",
        ),
    ),
    (ReportAck, ("accepted", "duplicate")),
    (ServiceCheckResult, ("name", "status", "latency_ms", "detail")),
    (ServiceSignalIn, ("signature", "unit", "state", "ports", "checks")),
    (SystemdUnit, ("name", "active_state", "sub_state", "enabled")),
]

_FLOAT_FIELDS: list[tuple[type[BaseModel], Callable[..., dict[str, object]], str]] = [
    (CpuMetrics, _cpu, "usage_user"),
    (CpuMetrics, _cpu, "usage_system"),
    (CpuMetrics, _cpu, "usage_idle"),
    (CpuMetrics, _cpu, "usage_iowait"),
    (CpuMetrics, _cpu, "usage_steal"),
    (MemMetrics, _mem, "used_percent"),
    (MemMetrics, _mem, "swap_used_percent"),
    (DiskMetrics, _disk, "used_percent"),
    (NetMetrics, _net, "recv_bps"),
    (NetMetrics, _net, "sent_bps"),
]


def test_the_module_exports_its_documented_contract_names() -> None:
    for name in agent.__all__:
        assert hasattr(agent, name), name
    assert isinstance(SUPPORTED_SCHEMA_VERSIONS, frozenset)
    assert sorted(SUPPORTED_SCHEMA_VERSIONS) == [1]


@pytest.mark.parametrize(
    ("model", "expected_fields"),
    [pytest.param(model, fields, id=model.__name__) for model, fields in _EXPECTED_FIELDS],
)
def test_field_names_match_the_agent_json_contract(
    model: type[BaseModel], expected_fields: tuple[str, ...]
) -> None:
    assert tuple(model.model_fields) == expected_fields


@pytest.mark.parametrize(
    ("model", "payload"),
    [pytest.param(model, payload, id=model.__name__) for model, payload in _MINIMAL_PAYLOADS],
)
def test_unknown_keys_are_ignored_and_dropped(
    model: type[BaseModel], payload: dict[str, object]
) -> None:
    assert model.model_config["extra"] == "ignore"

    validated = model.model_validate({**payload, "future_field": "value"})

    assert "future_field" not in validated.model_dump()
    assert "future_field" not in json.loads(validated.model_dump_json())


@pytest.mark.parametrize("version", sorted(SUPPORTED_SCHEMA_VERSIONS))
def test_a_supported_schema_version_is_accepted(version: int) -> None:
    assert AgentReport.model_validate(_report(schema_version=version)).schema_version == version


@pytest.mark.parametrize("version", [0, 2, -1, 99])
def test_an_unsupported_schema_version_is_refused(version: int) -> None:
    with pytest.raises(ValidationError) as excinfo:
        AgentReport.model_validate(_report(schema_version=version))

    errors = excinfo.value.errors()
    assert [(error["type"], error["loc"]) for error in errors] == [
        ("value_error", ("schema_version",))
    ]
    assert errors[0]["msg"] == (
        f"Value error, unsupported schema_version {version}; supported: [1]"
    )


@pytest.mark.parametrize(
    "host_id",
    [
        pytest.param("01jq8z6t9k4m2x5v7b1c3d5e7f", id="lowercase"),
        pytest.param("01JQ8Z6T9K4M2X5V7B1C3D5E7", id="short"),
        pytest.param("01JQ8Z6T9K4M2X5V7B1C3D5E7FF", id="long"),
        pytest.param("01JQ8Z6T9K4M2X5V7B1C3D5E7I", id="letter-i"),
        pytest.param("01JQ8Z6T9K4M2X5V7B1C3D5E7L", id="letter-l"),
        pytest.param("01JQ8Z6T9K4M2X5V7B1C3D5E7O", id="letter-o"),
        pytest.param("01JQ8Z6T9K4M2X5V7B1C3D5E7U", id="letter-u"),
        pytest.param("", id="empty"),
    ],
)
def test_host_id_must_be_a_ulid(host_id: str) -> None:
    with pytest.raises(ValidationError) as report_excinfo:
        AgentReport.model_validate(_report(host_id=host_id))
    assert [(e["type"], e["loc"]) for e in report_excinfo.value.errors()] == [
        ("string_pattern_mismatch", ("host_id",))
    ]

    with pytest.raises(ValidationError) as batch_excinfo:
        AgentLogBatch.model_validate({"host_id": host_id, "source_id": 1})
    assert [(e["type"], e["loc"]) for e in batch_excinfo.value.errors()] == [
        ("string_pattern_mismatch", ("host_id",))
    ]


def test_agent_report_defaults_optional_envelope_fields() -> None:
    payload = _report()
    for optional in ("interval_seconds", "clock_offset_ms", "agent_version", "services"):
        del payload[optional]

    report = AgentReport.model_validate(payload)

    assert report.interval_seconds == 30
    assert report.clock_offset_ms == 0
    assert report.agent_version == ""
    assert report.services == []
    assert report.spool_dropped == 0
    assert set(report.model_dump()) == {
        "schema_version",
        "host_id",
        "sequence",
        "collected_at",
        "interval_seconds",
        "clock_offset_ms",
        "agent_version",
        "metrics",
        "inventory",
        "services",
        "spool_dropped",
    }


@pytest.mark.parametrize(
    "field",
    ["schema_version", "host_id", "sequence", "collected_at", "metrics", "inventory"],
)
def test_agent_report_requires_its_contract_fields(field: str) -> None:
    payload = _report()
    del payload[field]

    with pytest.raises(ValidationError) as excinfo:
        AgentReport.model_validate(payload)

    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [("missing", (field,))]


@pytest.mark.parametrize("interval", [1, 30, 3600])
def test_interval_seconds_accepts_its_range(interval: int) -> None:
    report = AgentReport.model_validate(_report(interval_seconds=interval))

    assert report.interval_seconds == interval


@pytest.mark.parametrize(
    ("interval", "error_type"),
    [(0, "greater_than_equal"), (3601, "less_than_equal"), (-30, "greater_than_equal")],
)
def test_interval_seconds_refuses_values_outside_1_to_3600(interval: int, error_type: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        AgentReport.model_validate(_report(interval_seconds=interval))

    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [
        (error_type, ("interval_seconds",))
    ]


@pytest.mark.parametrize("clock_offset_ms", [-(2**31), 0, 2**31 - 1])
def test_clock_offset_ms_accepts_the_int32_column_range(clock_offset_ms: int) -> None:
    """The whole int32 range is accepted, including the extremes the agent clamps to."""
    report = AgentReport.model_validate(_report(clock_offset_ms=clock_offset_ms))

    assert report.clock_offset_ms == clock_offset_ms


@pytest.mark.parametrize(
    ("clock_offset_ms", "error_type"),
    [(-(2**31) - 1, "greater_than_equal"), (2**31, "less_than_equal")],
)
def test_clock_offset_ms_refuses_values_outside_the_int32_column_range(
    clock_offset_ms: int, error_type: str
) -> None:
    """A value ``hosts.clock_offset_ms`` cannot store is refused at validation."""
    with pytest.raises(ValidationError) as excinfo:
        AgentReport.model_validate(_report(clock_offset_ms=clock_offset_ms))

    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [
        (error_type, ("clock_offset_ms",))
    ]


def test_sequence_starts_at_zero_and_refuses_a_negative_value() -> None:
    assert AgentReport.model_validate(_report(sequence=0)).sequence == 0

    with pytest.raises(ValidationError) as excinfo:
        AgentReport.model_validate(_report(sequence=-1))

    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [
        ("greater_than_equal", ("sequence",))
    ]


def test_spool_dropped_refuses_a_negative_count() -> None:
    assert AgentReport.model_validate(_report(spool_dropped=7)).spool_dropped == 7

    with pytest.raises(ValidationError) as excinfo:
        AgentReport.model_validate(_report(spool_dropped=-1))

    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [
        ("greater_than_equal", ("spool_dropped",))
    ]


def test_agent_version_is_capped_at_64_characters() -> None:
    longest = "1." + "0" * 62
    assert len(longest) == 64
    assert AgentReport.model_validate(_report(agent_version=longest)).agent_version == longest

    with pytest.raises(ValidationError) as excinfo:
        AgentReport.model_validate(_report(agent_version="x" * 65))

    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [
        ("string_too_long", ("agent_version",))
    ]


@pytest.mark.parametrize(
    "version",
    [
        pytest.param("1.0.0\x00", id="nul-byte"),
        pytest.param("1.0.0\x07", id="bell"),
        pytest.param("1.0\n0", id="newline"),
        pytest.param("1.0.0\x7f", id="del"),
    ],
)
def test_agent_version_refuses_a_control_character(version: str) -> None:
    """``agent_version`` is written verbatim into ``hosts.agent_version``, a ``text`` column.

    PostgreSQL refuses a NUL byte outright, so a version carrying one reached the driver and
    failed the host-row ``UPDATE`` as an unhandled ``500``. The boundary refuses it instead,
    at the ``agent_version`` member the report named.
    """
    with pytest.raises(ValidationError) as excinfo:
        AgentReport.model_validate(_report(agent_version=version))

    assert [(e["type"], e["loc"], e["msg"]) for e in excinfo.value.errors()] == [
        ("value_error", ("agent_version",), f"Value error, {_AGENT_VERSION_TEXT_RULE}")
    ]


def test_agent_version_refuses_a_lone_surrogate() -> None:
    """A lone surrogate is not UTF-8 text; pydantic's own string check refuses it first.

    ``agent_version`` declares a length bound, so pydantic validates the string itself before
    the character rule runs: the refusal still names ``agent_version``.
    """
    with pytest.raises(ValidationError) as excinfo:
        AgentReport.model_validate(_report(agent_version="1.0\ud800"))

    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [
        ("string_unicode", ("agent_version",))
    ]


@pytest.mark.parametrize(
    "version",
    [
        pytest.param("1.2.3", id="semver"),
        pytest.param("1.2.3-rc1+build 🚀", id="prerelease-with-emoji"),
    ],
)
def test_agent_version_accepts_printable_text(version: str) -> None:
    """The character rule refuses controls only: a version string stays accepted."""
    assert AgentReport.model_validate(_report(agent_version=version)).agent_version == version


def test_a_refused_agent_version_message_never_echoes_the_rejected_value() -> None:
    """The version reaches the log, so the rule text that refuses it repeats no input."""
    with pytest.raises(ValidationError) as excinfo:
        AgentReport.model_validate(_report(agent_version="hunter2\x00"))

    messages = [e["msg"] for e in excinfo.value.errors()]

    assert messages == [f"Value error, {_AGENT_VERSION_TEXT_RULE}"]
    assert all("hunter2" not in message for message in messages)


def test_collected_at_is_normalised_to_utc_and_serialised_as_zulu() -> None:
    report = AgentReport.model_validate(
        _report(collected_at=datetime(2026, 5, 4, 12, 15, 30, tzinfo=PLUS_TWO))
    )

    assert report.collected_at == COLLECTED_AT
    assert report.collected_at.tzinfo is UTC
    assert json.loads(report.model_dump_json())["collected_at"] == "2026-05-04T10:15:30Z"


def test_collected_at_refuses_a_naive_timestamp() -> None:
    with pytest.raises(ValidationError, match="timezone-aware"):
        AgentReport.model_validate(_report(collected_at=NAIVE_TIMESTAMP))


def test_agent_report_parses_the_plan_payload_and_round_trips() -> None:
    report = AgentReport.model_validate({**_report(), "future_field": "value"})

    assert report.schema_version == 1
    assert report.host_id == ULID
    assert report.sequence == 1842
    assert report.collected_at == COLLECTED_AT
    assert report.interval_seconds == 30
    assert report.clock_offset_ms == 42
    assert report.agent_version == "1.0.0"
    assert report.spool_dropped == 0

    assert report.metrics.cpu == CpuMetrics.model_validate(_cpu())
    assert report.metrics.mem == MemMetrics.model_validate(_mem())
    assert report.metrics.disk == [DiskMetrics.model_validate(_disk())]
    assert report.metrics.net == [NetMetrics.model_validate(_net())]

    assert report.inventory.hostname == "web-1"
    assert report.inventory.fqdn == "web-1.eu-west-1.internal"
    assert report.inventory.os == "Debian GNU/Linux 13 (trixie)"
    assert report.inventory.kernel == "6.12.9-amd64"
    assert report.inventory.arch == "amd64"
    assert report.inventory.boot_time == datetime(2026, 4, 28, 3, 11, 2, tzinfo=UTC)
    assert report.inventory.uptime_seconds == 546_268
    assert (report.inventory.load1, report.inventory.load5, report.inventory.load15) == (
        1.42,
        1.18,
        0.96,
    )
    assert report.inventory.systemd is True

    assert [service.signature for service in report.services] == ["nginx"]
    service = report.services[0]
    assert (service.unit, service.state, service.ports) == ("nginx.service", "active", [80, 443])
    assert service.checks == [ServiceCheckResult(name="http", status="ok", latency_ms=4)]

    dumped = json.loads(report.model_dump_json())
    assert "future_field" not in dumped
    assert set(dumped) == set(AgentReport.model_fields)
    assert AgentReport.model_validate_json(report.model_dump_json()) == report


@pytest.mark.parametrize("field", CPU_FIELDS)
@pytest.mark.parametrize("value", [0.0, 50.5, 100.0])
def test_cpu_usage_fields_accept_percentages_in_range(field: str, value: float) -> None:
    cpu = CpuMetrics.model_validate(_cpu(**{field: value}))

    assert getattr(cpu, field) == value


@pytest.mark.parametrize("field", CPU_FIELDS)
@pytest.mark.parametrize(
    ("value", "error_type"),
    [(-0.1, "greater_than_equal"), (100.1, "less_than_equal")],
)
def test_cpu_usage_fields_refuse_a_percentage_out_of_range(
    field: str, value: float, error_type: str
) -> None:
    with pytest.raises(ValidationError) as excinfo:
        CpuMetrics.model_validate(_cpu(**{field: value}))

    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [(error_type, (field,))]


def test_cpu_metrics_has_no_usage_total_field() -> None:
    assert "usage_total" not in CpuMetrics.model_fields

    cpu = CpuMetrics.model_validate(_cpu(usage_total=99.9))

    assert set(cpu.model_dump()) == set(CPU_FIELDS)


@pytest.mark.parametrize(
    ("model", "builder", "field", "value"),
    [
        pytest.param(model, builder, field, value, id=f"{model.__name__}.{field}.{label}")
        for model, builder, field in _FLOAT_FIELDS
        for value, label in [(float("nan"), "nan"), (float("inf"), "inf"), (float("-inf"), "-inf")]
    ],
)
def test_non_finite_values_are_refused(
    model: type[BaseModel],
    builder: Callable[..., dict[str, object]],
    field: str,
    value: float,
) -> None:
    assert model.model_config["allow_inf_nan"] is False

    with pytest.raises(ValidationError) as excinfo:
        model.model_validate(builder(**{field: value}))

    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [("finite_number", (field,))]


def test_metrics_block_refuses_a_non_finite_value_in_any_family() -> None:
    assert MetricsBlock.model_config["allow_inf_nan"] is False

    for overrides in (
        {"cpu": _cpu(usage_idle=float("nan"))},
        {"mem": _mem(used_percent=float("inf"))},
        {"disk": [_disk(used_percent=float("-inf"))]},
        {"net": [_net(recv_bps=float("nan"))]},
    ):
        with pytest.raises(ValidationError) as excinfo:
            MetricsBlock.model_validate(_metrics(**overrides))

        assert [e["type"] for e in excinfo.value.errors()] == ["finite_number"]


@pytest.mark.parametrize("field", ["used_percent", "swap_used_percent"])
@pytest.mark.parametrize("value", [0.0, 63.4, 100.0])
def test_mem_percentage_fields_accept_their_range(field: str, value: float) -> None:
    mem = MemMetrics.model_validate(_mem(**{field: value}))

    assert getattr(mem, field) == value


@pytest.mark.parametrize("field", ["used_percent", "swap_used_percent"])
@pytest.mark.parametrize(
    ("value", "error_type"),
    [(-0.1, "greater_than_equal"), (100.1, "less_than_equal")],
)
def test_mem_percentage_fields_refuse_values_out_of_range(
    field: str, value: float, error_type: str
) -> None:
    with pytest.raises(ValidationError) as excinfo:
        MemMetrics.model_validate(_mem(**{field: value}))

    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [(error_type, (field,))]


def test_mem_used_bytes_refuses_a_negative_value() -> None:
    assert MemMetrics.model_validate(_mem(used_bytes=0)).used_bytes == 0

    with pytest.raises(ValidationError) as excinfo:
        MemMetrics.model_validate(_mem(used_bytes=-1))

    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [
        ("greater_than_equal", ("used_bytes",))
    ]


@pytest.mark.parametrize("field", MEM_BYTE_FIELDS)
def test_mem_byte_fields_require_whole_numbers(field: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        MemMetrics.model_validate(_mem(**{field: 1.5}))

    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [("int_from_float", (field,))]


@pytest.mark.parametrize("field", ["device", "path", "fstype"])
def test_disk_metrics_requires_its_filesystem_identity(field: str) -> None:
    payload = _disk()
    del payload[field]

    with pytest.raises(ValidationError) as excinfo:
        DiskMetrics.model_validate(payload)

    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [("missing", (field,))]


@pytest.mark.parametrize("used_percent", [0.0, 71.8, 100.0])
def test_disk_used_percent_accepts_its_range(used_percent: float) -> None:
    disk = DiskMetrics.model_validate(_disk(used_percent=used_percent))

    assert disk.used_percent == used_percent


@pytest.mark.parametrize(
    ("used_percent", "error_type"),
    [(-0.1, "greater_than_equal"), (100.1, "less_than_equal")],
)
def test_disk_used_percent_refuses_values_out_of_range(
    used_percent: float, error_type: str
) -> None:
    with pytest.raises(ValidationError) as excinfo:
        DiskMetrics.model_validate(_disk(used_percent=used_percent))

    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [
        (error_type, ("used_percent",))
    ]


def test_disk_metrics_carries_its_usage_fields() -> None:
    disk = DiskMetrics.model_validate(_disk())

    assert disk.device == "/dev/vda1"
    assert disk.path == "/"
    assert disk.fstype == "ext4"
    assert disk.used_bytes == 26_843_545_600
    assert disk.free_bytes == 10_737_418_240
    assert disk.total_bytes == 40_265_318_400
    assert disk.inodes_free == 1_183_422


@pytest.mark.parametrize("field", ["recv_bps", "sent_bps"])
@pytest.mark.parametrize("value", [0.0, 1_827_341.5])
def test_net_throughput_accepts_zero_and_positive_rates(field: str, value: float) -> None:
    net = NetMetrics.model_validate(_net(**{field: value}))

    assert getattr(net, field) == value


@pytest.mark.parametrize("field", ["recv_bps", "sent_bps"])
def test_net_throughput_refuses_a_negative_rate(field: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        NetMetrics.model_validate(_net(**{field: -0.1}))

    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [
        ("greater_than_equal", (field,))
    ]


@pytest.mark.parametrize("field", ["recv_errors", "sent_errors"])
def test_net_error_counters_are_non_negative_integers(field: str) -> None:
    assert getattr(NetMetrics.model_validate(_net(**{field: 0})), field) == 0

    with pytest.raises(ValidationError) as negative_excinfo:
        NetMetrics.model_validate(_net(**{field: -1}))
    assert [(e["type"], e["loc"]) for e in negative_excinfo.value.errors()] == [
        ("greater_than_equal", (field,))
    ]

    with pytest.raises(ValidationError) as fractional_excinfo:
        NetMetrics.model_validate(_net(**{field: 1.5}))
    assert [(e["type"], e["loc"]) for e in fractional_excinfo.value.errors()] == [
        ("int_from_float", (field,))
    ]


def test_net_metrics_requires_an_interface() -> None:
    payload = _net()
    del payload["interface"]

    with pytest.raises(ValidationError) as excinfo:
        NetMetrics.model_validate(payload)

    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [("missing", ("interface",))]


def test_metrics_block_defaults_disk_and_net_to_independent_empty_lists() -> None:
    block = MetricsBlock.model_validate({"cpu": _cpu(), "mem": _mem()})
    other = MetricsBlock.model_validate({"cpu": _cpu(), "mem": _mem()})

    assert block.disk == []
    assert block.net == []
    assert block.disk is not other.disk
    assert block.net is not other.net
    assert set(block.model_dump()) == {"cpu", "mem", "disk", "net"}


def test_metrics_block_requires_mem_and_defaults_an_absent_cpu_to_none() -> None:
    """Only ``mem`` is required: a cycle with no CPU measurement omits ``cpu``."""
    payload = _metrics()
    del payload["mem"]

    with pytest.raises(ValidationError) as excinfo:
        MetricsBlock.model_validate(payload)

    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [("missing", ("mem",))]

    unmeasured = _metrics()
    del unmeasured["cpu"]
    block = MetricsBlock.model_validate(unmeasured)

    assert block.cpu is None
    assert block.mem == MemMetrics.model_validate(_mem())
    assert block.disk == [DiskMetrics.model_validate(_disk())]
    assert block.net == [NetMetrics.model_validate(_net())]


def test_interface_info_defaults_and_full_shape() -> None:
    minimal = InterfaceInfo.model_validate({"name": "eth0"})
    assert minimal.model_dump() == {"name": "eth0", "mac": None, "addresses": [], "up": True}

    full = InterfaceInfo.model_validate(
        {
            "name": "eth0",
            "mac": "52:54:00:12:34:56",
            "addresses": ["10.0.0.5", "fd00::5"],
            "up": False,
            "mtu": 1500,
        }
    )
    assert full.mac == "52:54:00:12:34:56"
    assert full.addresses == ["10.0.0.5", "fd00::5"]
    assert full.up is False

    with pytest.raises(ValidationError) as excinfo:
        InterfaceInfo.model_validate({})
    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [("missing", ("name",))]


@pytest.mark.parametrize("protocol", ["tcp", "udp"])
def test_listening_port_accepts_the_two_transport_protocols(protocol: str) -> None:
    port = ListeningPort.model_validate({"protocol": protocol, "address": "127.0.0.1", "port": 80})

    assert port.protocol == protocol
    assert port.pid is None
    assert port.process is None


@pytest.mark.parametrize("protocol", ["sctp", "TCP", ""])
def test_listening_port_refuses_another_protocol(protocol: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        ListeningPort.model_validate({"protocol": protocol, "address": "127.0.0.1", "port": 80})

    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [
        ("literal_error", ("protocol",))
    ]


@pytest.mark.parametrize("port", [0, 80, 65535])
def test_listening_port_accepts_the_whole_port_range(port: int) -> None:
    parsed = ListeningPort.model_validate({"protocol": "tcp", "address": "::", "port": port})

    assert parsed.port == port


@pytest.mark.parametrize(
    ("port", "error_type"),
    [(-1, "greater_than_equal"), (65536, "less_than_equal")],
)
def test_listening_port_refuses_a_port_outside_0_to_65535(port: int, error_type: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        ListeningPort.model_validate({"protocol": "tcp", "address": "::", "port": port})

    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [(error_type, ("port",))]


def test_listening_port_carries_its_owning_process_when_known() -> None:
    port = ListeningPort.model_validate(
        {"protocol": "udp", "address": "127.0.0.1", "port": 53, "pid": 640, "process": "dnsmasq"}
    )

    assert (port.pid, port.process) == (640, "dnsmasq")


@pytest.mark.parametrize("field", ["address", "port"])
def test_listening_port_requires_address_and_port(field: str) -> None:
    payload: dict[str, object] = {"protocol": "tcp", "address": "127.0.0.1", "port": 80}
    del payload[field]

    with pytest.raises(ValidationError) as excinfo:
        ListeningPort.model_validate(payload)

    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [("missing", (field,))]


def test_connection_info_carries_both_endpoints() -> None:
    connection = ConnectionInfo.model_validate(_connection(pid=812, process="psql"))

    assert connection.local_address == "10.0.0.5"
    assert connection.local_port == 51234
    assert connection.remote_address == "10.0.0.9"
    assert connection.remote_port == 5432
    assert connection.state == "ESTABLISHED"
    assert (connection.pid, connection.process) == (812, "psql")


def test_connection_info_optional_owner_defaults_to_none() -> None:
    connection = ConnectionInfo.model_validate(_connection(protocol="udp"))

    assert connection.protocol == "udp"
    assert connection.pid is None
    assert connection.process is None


@pytest.mark.parametrize("protocol", ["sctp", "TCP", ""])
def test_connection_info_refuses_another_protocol(protocol: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        ConnectionInfo.model_validate(_connection(protocol=protocol))

    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [
        ("literal_error", ("protocol",))
    ]


@pytest.mark.parametrize("field", ["local_address", "local_port", "remote_address", "remote_port"])
def test_connection_info_requires_both_endpoints(field: str) -> None:
    payload = _connection()
    del payload[field]

    with pytest.raises(ValidationError) as excinfo:
        ConnectionInfo.model_validate(payload)

    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [("missing", (field,))]


def test_process_info_is_represented_by_a_cmdline_hash_never_the_command_line() -> None:
    assert "cmdline" not in ProcessInfo.model_fields

    process = ProcessInfo.model_validate(
        {"pid": 812, "name": "psql", "cmdline": "psql -h 10.0.0.9"}
    )

    assert process.model_dump() == {
        "pid": 812,
        "ppid": None,
        "name": "psql",
        "user": None,
        "cpu_percent": 0.0,
        "rss_bytes": 0,
        "start_time": None,
        "cmdline_hash": None,
    }


def test_process_info_carries_the_extended_fields_and_normalises_its_start_time() -> None:
    process = ProcessInfo.model_validate(
        {
            "pid": 812,
            "ppid": 1,
            "name": "psql",
            "user": "postgres",
            "cpu_percent": 3.5,
            "rss_bytes": 20_971_520,
            "start_time": datetime(2026, 5, 4, 12, 15, 30, tzinfo=PLUS_TWO),
            "cmdline_hash": "9f86d081884c7d659a2feaa0c55ad015",
        }
    )

    assert process.ppid == 1
    assert process.user == "postgres"
    assert process.cpu_percent == 3.5
    assert process.rss_bytes == 20_971_520
    assert process.start_time == COLLECTED_AT
    assert process.start_time is not None
    assert process.start_time.tzinfo is UTC
    assert process.cmdline_hash == "9f86d081884c7d659a2feaa0c55ad015"


def test_process_info_refuses_a_naive_start_time() -> None:
    with pytest.raises(ValidationError, match="timezone-aware"):
        ProcessInfo.model_validate({"pid": 1, "name": "systemd", "start_time": NAIVE_TIMESTAMP})


def test_systemd_unit_defaults_and_full_state() -> None:
    minimal = SystemdUnit.model_validate({"name": "nginx.service", "active_state": "inactive"})
    assert minimal.model_dump() == {
        "name": "nginx.service",
        "active_state": "inactive",
        "sub_state": None,
        "enabled": None,
    }

    unit = SystemdUnit.model_validate(
        {
            "name": "nginx.service",
            "active_state": "active",
            "sub_state": "running",
            "enabled": True,
        }
    )
    assert (unit.active_state, unit.sub_state, unit.enabled) == ("active", "running", True)


@pytest.mark.parametrize("field", ["name", "active_state"])
def test_systemd_unit_requires_name_and_active_state(field: str) -> None:
    payload: dict[str, object] = {"name": "nginx.service", "active_state": "active"}
    del payload[field]

    with pytest.raises(ValidationError) as excinfo:
        SystemdUnit.model_validate(payload)

    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [("missing", (field,))]


def test_container_info_defaults_ports_and_labels() -> None:
    container = ContainerInfo.model_validate(
        {"id": "a1b2c3d4e5f6", "name": "web-1", "image": "nginx:1.26", "state": "exited"}
    )

    assert container.model_dump() == {
        "id": "a1b2c3d4e5f6",
        "name": "web-1",
        "image": "nginx:1.26",
        "image_digest": None,
        "state": "exited",
        "status": None,
        "ports": [],
        "labels": {},
        "compose_project": None,
    }


def test_container_info_keeps_the_engine_api_port_bindings_verbatim() -> None:
    ports = [{"IP": "127.0.0.1", "PrivatePort": 80, "PublicPort": 8080, "Type": "tcp"}]
    container = ContainerInfo.model_validate(
        {
            "id": "a1b2c3d4e5f6",
            "name": "web-1",
            "image": "nginx:1.26",
            "image_digest": "sha256:9f86d081884c7d659a2feaa0c55ad015",
            "state": "running",
            "status": "Up 3 hours",
            "ports": ports,
            "labels": {"com.docker.compose.project": "fleetview"},
            "compose_project": "fleetview",
        }
    )

    assert container.ports == ports
    assert container.labels == {"com.docker.compose.project": "fleetview"}
    assert container.compose_project == "fleetview"
    assert container.image_digest == "sha256:9f86d081884c7d659a2feaa0c55ad015"
    assert container.status == "Up 3 hours"


def test_container_info_labels_must_be_strings() -> None:
    with pytest.raises(ValidationError) as excinfo:
        ContainerInfo.model_validate(
            {
                "id": "a1b2c3d4e5f6",
                "name": "web-1",
                "image": "nginx:1.26",
                "state": "running",
                "labels": {"com.docker.compose.project": 1},
            }
        )

    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [
        ("string_type", ("labels", "com.docker.compose.project"))
    ]


def test_log_source_info_keeps_the_agent_side_identifier_as_a_string() -> None:
    source = LogSourceInfo.model_validate({"id": "3", "path": "/var/log/nginx/access.log"})

    assert source.id == "3"
    assert source.size_bytes == 0
    assert source.inode is None

    tracked = LogSourceInfo.model_validate(
        {"id": "3", "path": "/var/log/nginx/access.log", "size_bytes": 4_096, "inode": 118_342}
    )
    assert (tracked.size_bytes, tracked.inode) == (4_096, 118_342)

    with pytest.raises(ValidationError) as excinfo:
        LogSourceInfo.model_validate({"id": 3, "path": "/var/log/nginx/access.log"})
    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [("string_type", ("id",))]


def test_inventory_block_defaults_every_extended_field() -> None:
    inventory = InventoryBlock.model_validate({"hostname": "web-1"})

    assert inventory.model_dump() == {
        "hostname": "web-1",
        "fqdn": None,
        "os": "",
        "kernel": "",
        "arch": "",
        "boot_time": None,
        "uptime_seconds": 0,
        "load1": 0.0,
        "load5": 0.0,
        "load15": 0.0,
        "interfaces": [],
        "listening_ports": [],
        "connections": [],
        "processes": [],
        "units": [],
        "containers": [],
        "log_sources": [],
        "systemd": True,
        "container_runtime_error": None,
    }


def test_inventory_block_parses_every_nested_host_fact() -> None:
    inventory = InventoryBlock.model_validate(
        _inventory(
            interfaces=[
                {
                    "name": "eth0",
                    "mac": "52:54:00:12:34:56",
                    "addresses": ["10.0.0.5", "fd00::5"],
                    "up": True,
                }
            ],
            listening_ports=[
                {
                    "protocol": "tcp",
                    "address": "127.0.0.1",
                    "port": 22,
                    "pid": 600,
                    "process": "sshd",
                }
            ],
            connections=[_connection(pid=812, process="psql")],
            processes=[{"pid": 1, "ppid": 0, "name": "systemd", "cmdline_hash": "abc123"}],
            units=[
                {
                    "name": "nginx.service",
                    "active_state": "active",
                    "sub_state": "running",
                    "enabled": True,
                }
            ],
            containers=[
                {"id": "a1b2c3d4e5f6", "name": "web-1", "image": "nginx:1.26", "state": "running"}
            ],
            log_sources=[
                {"id": "3", "path": "/var/log/syslog", "size_bytes": 4_096, "inode": 118_342}
            ],
        )
    )

    assert inventory.boot_time == datetime(2026, 4, 28, 3, 11, 2, tzinfo=UTC)
    assert inventory.interfaces == [
        InterfaceInfo(
            name="eth0",
            mac="52:54:00:12:34:56",
            addresses=["10.0.0.5", "fd00::5"],
            up=True,
        )
    ]
    assert inventory.listening_ports == [
        ListeningPort(protocol="tcp", address="127.0.0.1", port=22, pid=600, process="sshd")
    ]
    assert inventory.connections == [
        ConnectionInfo.model_validate(_connection(pid=812, process="psql"))
    ]
    assert inventory.processes == [
        ProcessInfo(pid=1, ppid=0, name="systemd", cmdline_hash="abc123")
    ]
    assert inventory.units == [
        SystemdUnit(
            name="nginx.service",
            active_state="active",
            sub_state="running",
            enabled=True,
        )
    ]
    assert inventory.containers == [
        ContainerInfo(id="a1b2c3d4e5f6", name="web-1", image="nginx:1.26", state="running")
    ]
    assert inventory.log_sources == [
        LogSourceInfo(id="3", path="/var/log/syslog", size_bytes=4_096, inode=118_342)
    ]


def test_inventory_block_reports_a_host_without_systemd() -> None:
    inventory = InventoryBlock.model_validate({"hostname": "ctr-1", "systemd": False, "units": []})

    assert inventory.systemd is False
    assert inventory.units == []


@pytest.mark.parametrize(
    "code",
    [
        pytest.param("runtime_unavailable", id="runtime-unavailable"),
        pytest.param("daemon_denied", id="unknown-future-code"),
    ],
)
def test_agent_report_preserves_the_container_runtime_error_code(code: str) -> None:
    report = AgentReport.model_validate(
        _report(inventory=_inventory(container_runtime_error=code, containers=[]))
    )

    assert report.inventory.container_runtime_error == code
    assert report.model_dump()["inventory"]["container_runtime_error"] == code
    assert json.loads(report.model_dump_json())["inventory"]["container_runtime_error"] == code


def test_agent_report_tells_an_unreachable_daemon_from_an_empty_host() -> None:
    unreachable = AgentReport.model_validate(
        _report(inventory=_inventory(container_runtime_error="runtime_unavailable", containers=[]))
    )
    empty = AgentReport.model_validate(_report(inventory=_inventory(containers=[])))

    assert unreachable.inventory.containers == empty.inventory.containers == []
    assert unreachable.inventory.container_runtime_error == "runtime_unavailable"
    assert empty.inventory.container_runtime_error is None
    assert json.loads(empty.model_dump_json())["inventory"]["container_runtime_error"] is None


def test_inventory_block_rejects_a_naive_boot_time() -> None:
    with pytest.raises(ValidationError, match="timezone-aware"):
        InventoryBlock.model_validate(_inventory(boot_time=NAIVE_TIMESTAMP))


def test_inventory_block_requires_a_hostname() -> None:
    with pytest.raises(ValidationError) as excinfo:
        InventoryBlock.model_validate({})

    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [("missing", ("hostname",))]


@pytest.mark.parametrize("status", ["ok", "degraded", "down", "unknown"])
def test_service_check_result_accepts_the_four_statuses(status: str) -> None:
    check = ServiceCheckResult.model_validate(
        {"name": "http", "status": status, "latency_ms": 4, "detail": "connection_refused"}
    )

    assert check.status == status
    assert check.latency_ms == 4
    assert isinstance(check.latency_ms, int)
    assert check.detail == "connection_refused"


@pytest.mark.parametrize("latency_ms", [12.5, 0.5])
def test_service_check_result_refuses_a_fractional_latency(latency_ms: float) -> None:
    with pytest.raises(ValidationError) as excinfo:
        ServiceCheckResult.model_validate({"name": "http", "latency_ms": latency_ms})

    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [
        ("int_from_float", ("latency_ms",))
    ]


@pytest.mark.parametrize("status", ["healthy", "OK", ""])
def test_service_check_result_refuses_an_unknown_status(status: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        ServiceCheckResult.model_validate({"name": "http", "status": status})

    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [
        ("literal_error", ("status",))
    ]


def test_service_check_result_defaults_to_unknown_without_a_measurement() -> None:
    check = ServiceCheckResult.model_validate({"name": "http"})

    assert check.model_dump() == {
        "name": "http",
        "status": "unknown",
        "latency_ms": None,
        "detail": None,
    }

    with pytest.raises(ValidationError) as excinfo:
        ServiceCheckResult.model_validate({})
    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [("missing", ("name",))]


def test_service_signal_defaults_and_nested_checks() -> None:
    minimal = ServiceSignalIn.model_validate({"signature": "redis"})
    assert minimal.model_dump() == {
        "signature": "redis",
        "unit": None,
        "state": "",
        "ports": [],
        "checks": [],
    }

    signal = ServiceSignalIn.model_validate(
        {
            "signature": "nginx",
            "unit": "nginx.service",
            "state": "active",
            "ports": [80, 443],
            "checks": [{"name": "http", "status": "ok", "latency_ms": 4}],
        }
    )
    assert signal.unit == "nginx.service"
    assert signal.state == "active"
    assert signal.ports == [80, 443]
    assert signal.checks == [ServiceCheckResult(name="http", status="ok", latency_ms=4)]


def test_service_signal_refuses_a_bad_nested_check() -> None:
    with pytest.raises(ValidationError) as excinfo:
        ServiceSignalIn.model_validate(
            {"signature": "nginx", "checks": [{"name": "http", "status": "fine"}]}
        )

    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [
        ("literal_error", ("checks", 0, "status"))
    ]


@pytest.mark.parametrize(("field", "width"), [("signature", 64), ("unit", 255)])
def test_service_signal_bounds_follow_the_services_columns(field: str, width: int) -> None:
    """Discovery writes both verbatim, so each is capped at its column's width.

    ``services.signature`` is ``VARCHAR(64)`` and ``services.unit`` is ``VARCHAR(255)``
    (plan 0.7.2), so a longer value is refused here and the upsert cannot fail with a
    ``DataError`` inside ingest's discovery savepoint.
    """
    longest = "s" * width
    payload = {"signature": "nginx", "unit": "nginx.service", field: longest}
    assert getattr(ServiceSignalIn.model_validate(payload), field) == longest

    with pytest.raises(ValidationError) as excinfo:
        ServiceSignalIn.model_validate({**payload, field: "s" * (width + 1)})

    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [
        ("string_too_long", (field,))
    ]


def test_agent_log_line_defaults_and_caps() -> None:
    longest = AgentLogLine.model_validate({"ts": COLLECTED_AT, "message": "x" * 65_536})
    assert longest.level == "info"
    assert len(longest.message) == 65_536

    level = AgentLogLine.model_validate(
        {"ts": COLLECTED_AT, "message": "m", "level": "l" * 16}
    ).level
    assert level == "l" * 16

    with pytest.raises(ValidationError) as message_excinfo:
        AgentLogLine.model_validate({"ts": COLLECTED_AT, "message": "x" * 65_537})
    assert [(e["type"], e["loc"]) for e in message_excinfo.value.errors()] == [
        ("string_too_long", ("message",))
    ]

    with pytest.raises(ValidationError) as level_excinfo:
        AgentLogLine.model_validate({"ts": COLLECTED_AT, "message": "m", "level": "l" * 17})
    assert [(e["type"], e["loc"]) for e in level_excinfo.value.errors()] == [
        ("string_too_long", ("level",))
    ]


def test_agent_log_line_requires_a_message_and_rejects_a_naive_timestamp() -> None:
    with pytest.raises(ValidationError) as excinfo:
        AgentLogLine.model_validate({"ts": COLLECTED_AT})
    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [("missing", ("message",))]

    with pytest.raises(ValidationError, match="timezone-aware"):
        AgentLogLine.model_validate({"ts": NAIVE_TIMESTAMP, "message": "m"})


def test_agent_log_line_normalises_its_timestamp_to_utc() -> None:
    line = AgentLogLine.model_validate(
        {"ts": datetime(2026, 5, 4, 12, 15, 30, tzinfo=PLUS_TWO), "message": "m"}
    )

    assert line.ts == COLLECTED_AT
    assert line.ts.tzinfo is UTC


@pytest.mark.parametrize(
    "message",
    [
        pytest.param("qa-nul\x00line", id="nul-byte"),
        pytest.param("del\x7f", id="del"),
    ],
)
def test_agent_log_line_refuses_a_message_carrying_a_nul_or_del(message: str) -> None:
    """A shipped log line is data stored verbatim, so only NUL and DEL are refused here.

    PostgreSQL refuses a NUL byte outright, so a line carrying one reached the driver
    and failed the ``INSERT`` as an unhandled ``500`` (QA-O002-F04-BACKEND-SCHEMA-CHARS);
    DEL is the other byte the stored-line contract excludes. The boundary refuses either
    at the ``message`` member the body named, and never echoes the refused line in the
    rule text.
    """
    with pytest.raises(ValidationError) as excinfo:
        AgentLogLine.model_validate({"ts": COLLECTED_AT, "message": message})

    assert [(e["type"], e["loc"], e["msg"]) for e in excinfo.value.errors()] == [
        ("value_error", ("message",), f"Value error, {_MESSAGE_TEXT_RULE}")
    ]


def test_agent_log_line_refuses_a_lone_surrogate_in_its_message() -> None:
    """A lone surrogate is not UTF-8 text; the refusal names ``message`` all the same.

    Pydantic's own ``str`` check refuses it before the character rule runs, because
    ``message`` declares a ``max_length`` constraint, so the error type is pydantic's
    ``string_unicode`` rather than the rule the model raises.
    """
    with pytest.raises(ValidationError) as excinfo:
        AgentLogLine.model_validate({"ts": COLLECTED_AT, "message": "a\ud800b"})

    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [
        ("string_unicode", ("message",))
    ]


@pytest.mark.parametrize(
    "message",
    [
        pytest.param("GET /healthz 200", id="plain"),
        pytest.param("  leading and trailing  ", id="spaces"),
        pytest.param("café — naïve", id="accented-unicode"),
        pytest.param("deployed 🚀 to web-1", id="astral-emoji"),
        pytest.param("bell\x07", id="bell"),
        pytest.param("two\nlines", id="newline"),
        pytest.param("esc\x1b[31mred", id="escape"),
        pytest.param(
            "2026-05-04T10:15:30Z INFO app qa-batch\tfield2\tfield3",
            id="tab-separated-line",
        ),
        pytest.param(
            "2026-05-04T10:15:30Z INFO app qa-esc \x1b[31mred\x1b[0m",
            id="ansi-coloured-line",
        ),
    ],
)
def test_agent_log_line_accepts_log_message_text(message: str) -> None:
    """Only NUL and DEL are refused: ordinary log content passes verbatim — a tab, a
    BEL, a newline, an ANSI escape, a space, any script and an emoji.
    """
    line = AgentLogLine.model_validate({"ts": COLLECTED_AT, "message": message})

    assert line.message == message


def test_agent_log_batch_carries_lines_for_one_source() -> None:
    batch = AgentLogBatch.model_validate(
        {
            "host_id": ULID,
            "source_id": 3,
            "lines": [{"ts": "2026-05-04T10:15:30Z", "message": "started"}],
        }
    )

    assert batch.schema_version == 1
    assert batch.host_id == ULID
    assert batch.source_id == 3
    assert batch.sent_at is None
    assert batch.dropped == 0
    assert batch.lines == [AgentLogLine(ts=COLLECTED_AT, message="started")]
    assert json.loads(batch.model_dump_json()) == {
        "schema_version": 1,
        "host_id": ULID,
        "source_id": 3,
        "sent_at": None,
        "dropped": 0,
        "lines": [{"ts": "2026-05-04T10:15:30Z", "level": "info", "message": "started"}],
    }
    assert AgentLogBatch.model_validate_json(batch.model_dump_json()) == batch


def test_agent_log_batch_accepts_the_agents_full_envelope() -> None:
    """The keys the agent sends are all part of the contract, not ignored extras."""
    batch = AgentLogBatch.model_validate(
        {
            "schema_version": 1,
            "host_id": ULID,
            "source_id": 7,
            "sent_at": "2026-05-04T10:15:30Z",
            "dropped": 2,
            "lines": [
                {
                    "seq": 1,
                    "ts": "2026-05-04T10:15:30Z",
                    "level": "warn",
                    "message": "payment-gateway timeout",
                }
            ],
        }
    )

    assert batch.schema_version == 1
    assert batch.sent_at == COLLECTED_AT
    assert batch.dropped == 2
    assert batch.lines == [
        AgentLogLine(ts=COLLECTED_AT, level="warn", message="payment-gateway timeout")
    ]
    assert json.loads(batch.model_dump_json()) == {
        "schema_version": 1,
        "host_id": ULID,
        "source_id": 7,
        "sent_at": "2026-05-04T10:15:30Z",
        "dropped": 2,
        "lines": [
            {
                "ts": "2026-05-04T10:15:30Z",
                "level": "warn",
                "message": "payment-gateway timeout",
            }
        ],
    }


def test_agent_log_batch_defaults_lines_and_requires_source_id() -> None:
    batch = AgentLogBatch.model_validate({"host_id": ULID, "source_id": 1})
    assert batch.lines == []
    assert (batch.schema_version, batch.sent_at, batch.dropped) == (1, None, 0)

    with pytest.raises(ValidationError) as excinfo:
        AgentLogBatch.model_validate({"host_id": ULID})
    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [("missing", ("source_id",))]


@pytest.mark.parametrize("source_id", ["app", "seven", ""])
def test_agent_log_batch_refuses_a_non_numeric_source_id(source_id: str) -> None:
    """``source_id`` is the integer ``log_sources.id``, never the source's name."""
    with pytest.raises(ValidationError) as excinfo:
        AgentLogBatch.model_validate({"host_id": ULID, "source_id": source_id})

    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [
        ("int_parsing", ("source_id",))
    ]


@pytest.mark.parametrize("source_id", [1, 2**63 - 1])
def test_agent_log_batch_accepts_every_bigint_source_id(source_id: int) -> None:
    """``log_sources.id`` is a BIGINT identity, so 1..2**63-1 is the whole id space."""
    batch = AgentLogBatch.model_validate({"host_id": ULID, "source_id": source_id})

    assert batch.source_id == source_id


@pytest.mark.parametrize(
    ("source_id", "error_type"),
    [(0, "greater_than_equal"), (-1, "greater_than_equal"), (2**63, "less_than_equal")],
)
def test_agent_log_batch_refuses_a_source_id_outside_the_bigint_range(
    source_id: int, error_type: str
) -> None:
    """An id no ``log_sources`` row can hold is refused before the BIGINT bind.

    ``log_entries.source_id`` is a ``BIGINT`` and the store binds this value into it,
    so a value outside the BIGINT range is refused 422 here, before that bind.
    """
    with pytest.raises(ValidationError) as excinfo:
        AgentLogBatch.model_validate({"host_id": ULID, "source_id": source_id})

    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [(error_type, ("source_id",))]


@pytest.mark.parametrize("version", [0, 2, -1, 99])
def test_an_unsupported_schema_version_is_refused_for_a_log_batch(version: int) -> None:
    with pytest.raises(ValidationError) as excinfo:
        AgentLogBatch.model_validate({"host_id": ULID, "source_id": 7, "schema_version": version})

    errors = excinfo.value.errors()
    assert [(error["type"], error["loc"]) for error in errors] == [
        ("value_error", ("schema_version",))
    ]
    assert errors[0]["msg"] == (
        f"Value error, unsupported schema_version {version}; supported: [1]"
    )


@pytest.mark.parametrize("dropped", [-1, -100])
def test_agent_log_batch_refuses_a_negative_dropped_count(dropped: int) -> None:
    with pytest.raises(ValidationError) as excinfo:
        AgentLogBatch.model_validate({"host_id": ULID, "source_id": 7, "dropped": dropped})

    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [
        ("greater_than_equal", ("dropped",))
    ]


def test_agent_log_batch_rejects_a_naive_sent_at() -> None:
    with pytest.raises(ValidationError, match="timezone-aware"):
        AgentLogBatch.model_validate({"host_id": ULID, "source_id": 7, "sent_at": NAIVE_TIMESTAMP})


@pytest.mark.parametrize(("model", "payload", "field", "bound", "collection"), _COLLECTION_BOUNDS)
def test_every_ingest_collection_is_bounded_at_its_cap(
    model: type[BaseModel],
    payload: dict[str, object],
    field: str,
    bound: int,
    collection: Callable[[int], object],
) -> None:
    """A collection at its cap validates; one entry past it is refused at the boundary.

    The cap is what keeps one authenticated-agent request from becoming an unbounded
    bulk INSERT (log lines) or an unbounded topology cache entry (the inventory
    collections), so each is pinned to the number the agent itself caps at — or to the
    documented generous bound where the agent has no cap.
    """
    at_bound = model.model_validate({**payload, field: collection(bound)})
    assert len(getattr(at_bound, field)) == bound

    with pytest.raises(ValidationError) as excinfo:
        model.model_validate({**payload, field: collection(bound + 1)})

    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [("too_long", (field,))]


@pytest.mark.parametrize(("accepted", "duplicate"), [(True, False), (True, True), (False, False)])
def test_report_ack_serialises_exactly_the_two_booleans(accepted: bool, duplicate: bool) -> None:
    ack = ReportAck.model_validate(
        {"accepted": accepted, "duplicate": duplicate, "future_field": 1}
    )

    dumped = ack.model_dump()
    assert dumped == {"accepted": accepted, "duplicate": duplicate}
    assert set(dumped) == {"accepted", "duplicate"}


@pytest.mark.parametrize("field", ["accepted", "duplicate"])
def test_report_ack_requires_both_booleans(field: str) -> None:
    payload: dict[str, object] = {"accepted": True, "duplicate": False}
    del payload[field]

    with pytest.raises(ValidationError) as excinfo:
        ReportAck.model_validate(payload)

    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [("missing", (field,))]


@pytest.mark.parametrize("frame_type", [member.value for member in FrameType])
def test_agent_frame_envelope_accepts_every_protocol_frame_type(frame_type: str) -> None:
    frame = AgentFrameEnvelope.model_validate({"type": frame_type})

    assert frame.type == frame_type


def test_agent_frame_envelope_keeps_an_unknown_frame_type_for_the_protocol_layer() -> None:
    frame = AgentFrameEnvelope.model_validate(
        {"type": "future.frame", "payload": {"op": "docker.list"}}
    )

    assert frame.type == "future.frame"
    assert frame.payload == {"op": "docker.list"}


def test_agent_frame_envelope_mirrors_the_six_field_envelope() -> None:
    frame = AgentFrameEnvelope.model_validate(
        {
            "id": "req-1",
            "type": "request",
            "stream_id": "stream-1",
            "seq": 3,
            "payload": {"op": "docker.list"},
            "error": "agent_error",
        }
    )

    assert frame.model_dump() == {
        "id": "req-1",
        "type": "request",
        "stream_id": "stream-1",
        "seq": 3,
        "payload": {"op": "docker.list"},
        "error": "agent_error",
    }
    assert AgentFrameEnvelope.model_validate_json(frame.model_dump_json()) == frame


def test_agent_frame_envelope_defaults_its_optional_fields() -> None:
    frame = AgentFrameEnvelope.model_validate({"type": "hello"})

    assert frame.model_dump() == {
        "id": None,
        "type": "hello",
        "stream_id": None,
        "seq": None,
        "payload": {},
        "error": None,
    }
    assert AgentFrameEnvelope.model_validate({"type": "pong"}).payload is not frame.payload


def test_agent_frame_envelope_requires_type_and_a_mapping_payload() -> None:
    with pytest.raises(ValidationError) as excinfo:
        AgentFrameEnvelope.model_validate({})
    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [("missing", ("type",))]

    with pytest.raises(ValidationError) as payload_excinfo:
        AgentFrameEnvelope.model_validate({"type": "hello", "payload": "oops"})
    assert [(e["type"], e["loc"]) for e in payload_excinfo.value.errors()] == [
        ("dict_type", ("payload",))
    ]


def test_agent_frame_envelope_serialises_without_null_fields() -> None:
    frame = AgentFrameEnvelope.model_validate(
        {
            "id": "req-1",
            "type": "request",
            "stream_id": "stream-1",
            "seq": 3,
            "payload": {"op": "pty.open"},
        }
    )

    assert frame.model_dump(exclude_none=True) == {
        "id": "req-1",
        "type": "request",
        "stream_id": "stream-1",
        "seq": 3,
        "payload": {"op": "pty.open"},
    }
