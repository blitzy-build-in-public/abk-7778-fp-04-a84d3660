"""Unit tests for the host inventory and host-configuration contracts in ``app.schemas.hosts``.

The module is the whole body surface of the host routes (plan 0.7.3), and this suite pins the
rules its own docstrings state: a host name is ``^[a-z0-9-]{1,64}$`` and is neither trimmed nor
case-folded; a host carries at most 32 labels whose keys match ``^[a-z0-9._-]{1,64}$`` and whose
values are at most 256 characters of printable text — no C0 control character other than TAB
and ESC, no DEL and no unpaired surrogate; a log source's path is absolute and confined under
its ``allowed_root`` on a path boundary, and the normalised path is what the model returns, while
its name, its path and its ``allowed_root`` are free text written verbatim and so are printable
text too — no C0 control character other than TAB and ESC, no DEL and no unpaired surrogate; a
service check's ``kind`` fixes which
of ``port`` and ``path`` are meaningful, while the update models judge no cross-field rule because
a partial body names only the members it changes.

Three properties are pinned here because a later change could quietly reverse them. Every model is
closed (``extra="forbid"``), so a member the contract does not declare is refused instead of
dropped — including ``registered_at`` on a host row and any token-digest field on the two models
that carry a secret. ``HostRead.labels`` has no NULL: an absent key defaults to ``{}``, an explicit
null is refused, and the ORM's label rows are folded into that same mapping. And a rejected value
is never echoed in the message, which is what every rule constant in the module promises. The two
write responses of the log-source and service-check routes nest the same read row their list
routes return under plan 0.7.3's ``{source}`` and ``{check}`` keys — the shape the dashboard
client reads — and refuse a flat row.

The host-name validator re-raises the allowlist's rule text as a ``ValueError`` for FastAPI to
render, and it is the only judge: both request models publish the rule on the JSON schema as a
non-validating annotation rather than as a pydantic ``Field`` constraint, so the refusal a client
sees carries the allowlist's text, the annotation is held equal to
``app.security.allowlist.HOST_NAME_RE``, and a monkeypatched allowlist proves nothing else
validates the name.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone
from types import MappingProxyType, SimpleNamespace
from typing import Any, get_args

import pytest
import sqlalchemy as sa
from pydantic import BaseModel, ValidationError

from app.db.models import ServiceCheck
from app.schemas import hosts
from app.schemas.common import AppError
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
from app.security import allowlist as security_allowlist

HOST_ID = "01ARZ3NDEKTSV4RRFFQ69G5FAV"
NOW = datetime(2026, 3, 1, 10, 0, tzinfo=UTC)
PLUS_TWO = timezone(timedelta(hours=2))

# The rule texts the module raises, asserted verbatim: a reworded rule is a contract change and
# must fail here rather than pass silently.
_HOST_NAME_RULE = "host name must match ^[a-z0-9-]{1,64}$"
_LABEL_KEY_RULE = "label key must match ^[a-z0-9._-]{1,64}$"
_LABEL_VALUE_RULE = "label value must be at most 256 characters"
_LABEL_VALUE_TEXT_RULE = "label value must not contain control characters or unpaired surrogates"
_LABEL_COUNT_RULE = "a host may carry at most 32 labels"
_LOG_SOURCE_NAME_TEXT_RULE = (
    "log source name must not contain control characters or unpaired surrogates"
)
_LOG_PATH_TEXT_RULE = "log path must not contain control characters or unpaired surrogates"
_ALLOWED_ROOT_TEXT_RULE = "allowed_root must not contain control characters or unpaired surrogates"
_LOG_PATH_ABSOLUTE_RULE = "log path must be an absolute path"
_ALLOWED_ROOT_ABSOLUTE_RULE = "allowed_root must be an absolute path"
_LOG_PATH_CONTAINMENT_RULE = (
    "log path must be absolute, contain no '..' segment and lie inside its allowed root"
)
_TARGET_RULE = "target must not contain whitespace or control characters"
_HTTP_PATH_RULE = (
    "an http check path must start with '/' and contain no whitespace or control character"
)
_TCP_PORT_RULE = "a tcp check requires a port"
_TCP_PATH_RULE = "a tcp check takes no path"
_PROCESS_PORT_RULE = "a process check takes no port"
_PROCESS_PATH_RULE = "a process check takes no path"

# The maximum widths the module bounds a check's members by: the agent's probe surface stays
# inside the columns it is stored in.
_MAX_CHECK_PATH_LENGTH = 2048


def _errors(
    excinfo: pytest.ExceptionInfo[ValidationError],
) -> list[tuple[str, tuple[Any, ...], str]]:
    """Return ``(type, location, message)`` for every error pydantic reported."""
    return [(error["type"], error["loc"], error["msg"]) for error in excinfo.value.errors()]


def _locations(excinfo: pytest.ExceptionInfo[ValidationError]) -> list[tuple[str, tuple[Any, ...]]]:
    """Return ``(type, location)`` only, for refusals whose message the test does not pin."""
    return [(error["type"], error["loc"]) for error in excinfo.value.errors()]


def _host_payload(**overrides: object) -> dict[str, object]:
    """A minimal valid ``HostRead`` payload."""
    payload: dict[str, object] = {"id": HOST_ID, "name": "sim-a", "status": "up"}
    payload.update(overrides)
    return payload


def _log_source_row(**overrides: object) -> dict[str, object]:
    """A stored ``log_sources`` row as the endpoints read it."""
    row: dict[str, object] = {
        "id": 3,
        "name": "nginx-error",
        "path": "/var/log/nginx/error.log",
        "allowed_root": "/var/log",
        "enabled": True,
        "rejection_reason": None,
    }
    row.update(overrides)
    return row


def _config_sync_rejection(**overrides: object) -> dict[str, object]:
    """One refused entry of a ``config.sync`` push, as the agent reported it."""
    row: dict[str, object] = {
        "list": "log_sources",
        "index": 2,
        "id": "7",
        "reason": (
            'log_sources[2].path "/etc/passwd" is outside the locally granted roots [/var/log]'
        ),
    }
    row.update(overrides)
    return row


def _service_check_row(**overrides: object) -> dict[str, object]:
    """A stored ``service_checks`` row as the endpoints read it."""
    row: dict[str, object] = {
        "id": 11,
        "kind": "tcp",
        "target": "10.0.0.5",
        "port": 5432,
        "path": None,
        "interval_seconds": 60,
    }
    row.update(overrides)
    return row


# --------------------------------------------------------------------------- host names


@pytest.mark.parametrize(
    "name",
    [
        pytest.param("a", id="one-character"),
        pytest.param("0", id="digit"),
        pytest.param("sim-a", id="typical"),
        pytest.param("a" * 64, id="sixty-four-characters"),
        pytest.param("-leading", id="leading-hyphen"),
        pytest.param("trailing-", id="trailing-hyphen"),
        pytest.param("sim-01-web-02", id="hyphens-between-groups"),
    ],
)
def test_host_create_accepts_a_name_of_the_published_shape(name: str) -> None:
    created = HostCreate(name=name)

    assert created.name == name
    assert created.labels == {}
    assert created.model_dump() == {"name": name, "labels": {}}


@pytest.mark.parametrize(
    "name",
    [
        pytest.param("", id="empty"),
        pytest.param("a" * 65, id="sixty-five-characters"),
        pytest.param("SIM-A", id="upper-case"),
        pytest.param("Sim-A", id="mixed-case"),
        pytest.param("sim_a", id="underscore"),
        pytest.param("sim.a", id="dot"),
        pytest.param("sim a", id="space"),
        pytest.param(" sim-a", id="leading-space"),
        pytest.param("sim-a ", id="trailing-space"),
        pytest.param("sim-a\n", id="trailing-newline"),
        pytest.param("sim-a;rm -rf /", id="shell-metacharacters"),
        pytest.param("sim-é", id="non-ascii"),
    ],
)
def test_host_create_refuses_a_name_outside_the_published_shape(name: str) -> None:
    """No trimming and no case folding: the raw value is judged by the allowlist's one pattern."""
    with pytest.raises(ValidationError) as excinfo:
        HostCreate(name=name)

    assert _errors(excinfo) == [("value_error", ("name",), f"Value error, {_HOST_NAME_RULE}")]
    if name:
        assert name not in excinfo.value.errors()[0]["msg"]


def test_the_name_validator_reraises_the_allowlist_rule_as_a_value_error() -> None:
    """``app.security.allowlist`` is the judge, and its ``AppError`` reaches the client re-raised.

    The helper turns an allowlist ``AppError`` into a ``ValueError``, and both request models go
    through it: the refusal a client sees carries the allowlist's rule text and pydantic's
    ``value_error`` type, never the rejected name.
    """
    with pytest.raises(ValueError) as excinfo:
        hosts._validate_host_name("Sim_A")

    assert str(excinfo.value) == _HOST_NAME_RULE
    assert isinstance(excinfo.value.__cause__, AppError)
    assert "Sim_A" not in str(excinfo.value)
    assert hosts._validate_host_name("sim-a") == "sim-a"
    assert HostCreate(name="sim-a").name == "sim-a"

    for refusal in (
        lambda: HostCreate(name="SIM_A"),
        lambda: HostUpdate(name="SIM_A"),
    ):
        with pytest.raises(ValidationError) as raised:
            refusal()

        assert raised.value.errors()[0]["type"] == "value_error"
        assert _errors(raised) == [("value_error", ("name",), f"Value error, {_HOST_NAME_RULE}")]
        assert "SIM_A" not in raised.value.errors()[0]["msg"]


def test_the_published_name_annotation_restates_the_allowlist_rule() -> None:
    """The JSON-schema annotation is a restatement of the allowlist's pattern, not a second rule.

    The models validate through ``app.security.allowlist.HOST_NAME_RE`` alone, so the annotation
    must move with the allowlist or the published OpenAPI shape stops matching the rule.
    """
    name_schema: dict[str, Any] = HostCreate.model_json_schema()["properties"]["name"]
    update_schema: dict[str, Any] = HostUpdate.model_json_schema()["properties"]["name"]
    update_name: dict[str, Any] = next(
        branch for branch in update_schema["anyOf"] if branch.get("type") == "string"
    )

    for published in (name_schema, update_name):
        assert published["pattern"] == security_allowlist.HOST_NAME_RE.pattern
        assert published["minLength"] == 1
        assert published["maxLength"] == 64


def test_the_allowlist_is_the_only_judge_of_a_host_name(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Neither model re-judges a name: whatever the allowlist accepts is accepted unchanged."""
    monkeypatch.setattr(security_allowlist, "validate_host_name", lambda name: name)

    assert HostCreate(name="SIM-A").name == "SIM-A"
    assert HostUpdate(name="SIM-A").name == "SIM-A"


# ------------------------------------------------------------------------------ host labels


@pytest.mark.parametrize(
    "labels",
    [
        pytest.param({}, id="empty"),
        pytest.param({"env": "prod"}, id="one-label"),
        pytest.param({"a" * 64: "v" * 256}, id="key-and-value-at-their-bounds"),
        pytest.param({"a.b_c-d9": "ok"}, id="every-key-character"),
        pytest.param({"env": ""}, id="empty-value"),
        pytest.param({f"k{i}": f"v{i}" for i in range(32)}, id="thirty-two-labels"),
    ],
)
def test_host_create_accepts_labels_within_the_bounds(labels: dict[str, str]) -> None:
    created = HostCreate(name="sim-a", labels=labels)

    assert created.labels == labels
    assert isinstance(created.labels, dict)
    assert created.model_dump()["labels"] == labels


def test_unset_labels_default_to_an_empty_mapping() -> None:
    created = HostCreate(name="sim-a")

    assert created.labels == {}
    assert "labels" in created.model_dump()


@pytest.mark.parametrize(
    ("labels", "rule"),
    [
        pytest.param({"Env": "prod"}, _LABEL_KEY_RULE, id="upper-case-key"),
        pytest.param({"k" * 65: "v"}, _LABEL_KEY_RULE, id="key-of-sixty-five-characters"),
        pytest.param({"": "v"}, _LABEL_KEY_RULE, id="empty-key"),
        pytest.param({"env prod": "v"}, _LABEL_KEY_RULE, id="key-with-space"),
        pytest.param({"env/prod": "v"}, _LABEL_KEY_RULE, id="key-with-slash"),
        pytest.param({"env:prod": "v"}, _LABEL_KEY_RULE, id="key-with-colon"),
        pytest.param({"env\n": "v"}, _LABEL_KEY_RULE, id="key-with-newline"),
        pytest.param({"env": "v" * 257}, _LABEL_VALUE_RULE, id="value-of-257-characters"),
        pytest.param(
            {f"k{i}": f"v{i}" for i in range(33)}, _LABEL_COUNT_RULE, id="thirty-three-labels"
        ),
    ],
)
def test_host_create_refuses_labels_outside_the_bounds(labels: dict[str, str], rule: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        HostCreate(name="sim-a", labels=labels)

    assert _errors(excinfo) == [("value_error", ("labels",), f"Value error, {rule}")]


@pytest.mark.parametrize(
    "value",
    [
        pytest.param("a\x00b", id="nul-byte"),
        pytest.param("a\x07b", id="bell"),
        pytest.param("a\nb", id="newline"),
        pytest.param("a\x1fb", id="unit-separator"),
        pytest.param("a\x7fb", id="del"),
        pytest.param("a\ud800b", id="lone-surrogate"),
        pytest.param("a\udfffb", id="lone-surrogate-at-the-top-of-the-range"),
    ],
)
def test_host_create_refuses_a_label_value_carrying_control_characters_or_a_surrogate(
    value: str,
) -> None:
    """``host_labels.value`` is a UTF-8 ``text`` column written verbatim.

    PostgreSQL refuses a NUL byte outright and no UTF-8 encoding can carry a lone
    surrogate, so both reached the driver and failed the ``INSERT`` as an unhandled
    ``500`` (QA-O002-F04-BACKEND-SCHEMA-CHARS). The boundary refuses them instead, at
    the ``labels`` member the client named.
    """
    with pytest.raises(ValidationError) as excinfo:
        HostCreate(name="sim-a", labels={"env": value})

    assert _errors(excinfo) == [
        ("value_error", ("labels",), f"Value error, {_LABEL_VALUE_TEXT_RULE}")
    ]


@pytest.mark.parametrize(
    "value",
    [
        pytest.param("prod value", id="space"),
        pytest.param("café", id="accented-latin"),
        pytest.param("東京", id="cjk"),
        pytest.param("deployed 🚀", id="astral-emoji"),
    ],
)
def test_host_create_accepts_a_label_value_of_printable_text(value: str) -> None:
    """The character rule refuses controls only: a space, any script and an emoji pass."""
    created = HostCreate(name="sim-a", labels={"env": value})

    assert created.labels == {"env": value}


@pytest.mark.parametrize(
    ("labels", "refused", "rule"),
    [
        pytest.param({"env": "hunter2" * 40}, "hunter2", _LABEL_VALUE_RULE, id="value"),
        pytest.param({"env": "hunter2\x00"}, "hunter2", _LABEL_VALUE_TEXT_RULE, id="value-text"),
        pytest.param({"Hunter2": "prod"}, "Hunter2", _LABEL_KEY_RULE, id="key"),
    ],
)
def test_a_refused_label_message_never_echoes_the_rejected_value(
    labels: dict[str, str], refused: str, rule: str
) -> None:
    """A label can itself carry a secret-shaped string, and the message reaches the log.

    Pydantic's own ``ValidationError`` rendering repeats the input; the rule message the module
    raises — the text that reaches the response body and the log — never does.
    """
    with pytest.raises(ValidationError) as excinfo:
        HostCreate(name="sim-a", labels=labels)

    messages = [error["msg"] for error in excinfo.value.errors()]

    assert messages == [f"Value error, {rule}"]
    assert all(refused not in message for message in messages)


def test_host_labels_must_be_a_mapping_of_strings() -> None:
    with pytest.raises(ValidationError) as excinfo:
        HostCreate.model_validate({"name": "sim-a", "labels": {"env": 1}})

    assert _locations(excinfo) == [("string_type", ("labels", "env"))]

    with pytest.raises(ValidationError) as excinfo:
        HostCreate.model_validate({"name": "sim-a", "labels": None})

    assert _locations(excinfo) == [("dict_type", ("labels",))]


# ------------------------------------------------------------------------ host partial edits


def test_an_empty_host_update_sets_no_member() -> None:
    update = HostUpdate()

    assert update.model_dump(exclude_unset=True) == {}
    assert update.name is None
    assert update.labels is None
    assert update.disabled is None


def test_a_host_update_carries_only_the_members_the_request_named() -> None:
    """``exclude_unset`` is what keeps a rename from rewriting the host's labels."""
    update = HostUpdate(name="sim-b", disabled=True)

    assert update.model_dump(exclude_unset=True) == {"name": "sim-b", "disabled": True}


@pytest.mark.parametrize("member", ["name", "labels", "disabled"])
def test_a_member_set_to_null_is_distinct_from_an_absent_one(member: str) -> None:
    update = HostUpdate.model_validate({member: None})

    assert update.model_dump(exclude_unset=True) == {member: None}


def test_a_host_update_validates_a_name_and_labels_it_was_given() -> None:
    update = HostUpdate(name="sim-b", labels={"env": "prod"})

    assert update.name == "sim-b"
    assert update.labels == {"env": "prod"}

    with pytest.raises(ValidationError) as excinfo:
        HostUpdate.model_validate({"name": "SIM-B"})

    assert _locations(excinfo) == [("value_error", ("name",))]

    with pytest.raises(ValidationError) as excinfo:
        HostUpdate.model_validate({"labels": {"env": "v" * 257}})

    assert _errors(excinfo) == [("value_error", ("labels",), f"Value error, {_LABEL_VALUE_RULE}")]


@pytest.mark.parametrize(
    "value",
    [
        pytest.param("a\x00b", id="nul-byte"),
        pytest.param("a\x07b", id="control-character"),
        pytest.param("a\x7fb", id="del"),
        pytest.param("a\ud800b", id="lone-surrogate"),
    ],
)
def test_a_host_update_refuses_a_label_value_carrying_control_characters_or_a_surrogate(
    value: str,
) -> None:
    """``PATCH /hosts/{id}`` judges ``labels`` with the same rules as ``POST /hosts``."""
    with pytest.raises(ValidationError) as excinfo:
        HostUpdate.model_validate({"labels": {"env": value}})

    assert _errors(excinfo) == [
        ("value_error", ("labels",), f"Value error, {_LABEL_VALUE_TEXT_RULE}")
    ]


# ------------------------------------------------------------------------------- host read


def test_a_minimal_host_read_fills_the_documented_defaults() -> None:
    host = HostRead.model_validate(_host_payload())

    assert host.last_report_at is None
    assert host.report_interval_seconds == 30
    assert host.clock_offset_ms is None
    assert host.agent_version is None
    assert host.token_last_four is None
    assert host.token_created_at is None
    assert host.token_revoked_at is None
    assert host.open_alerts == 0
    assert host.labels == {}
    assert host.model_dump() == {
        "id": HOST_ID,
        "name": "sim-a",
        "status": "up",
        "last_report_at": None,
        "report_interval_seconds": 30,
        "clock_offset_ms": None,
        "agent_version": None,
        "token_last_four": None,
        "token_created_at": None,
        "token_revoked_at": None,
        "open_alerts": 0,
        "labels": {},
    }


def test_a_full_host_read_round_trips_and_normalises_its_timestamp_to_utc() -> None:
    host = HostRead.model_validate(
        _host_payload(
            last_report_at=datetime(2026, 3, 1, 12, 0, tzinfo=PLUS_TWO),
            report_interval_seconds=15,
            clock_offset_ms=-1_250,
            agent_version="1.4.0",
            token_last_four="9ZqA",
            token_created_at=datetime(2026, 3, 1, 12, 0, tzinfo=PLUS_TWO),
            token_revoked_at=datetime(2026, 3, 2, 12, 0, tzinfo=PLUS_TWO),
            open_alerts=3,
            labels={"env": "prod"},
        )
    )

    assert host.last_report_at == NOW
    assert host.last_report_at is not None
    assert host.last_report_at.tzinfo is UTC
    assert host.report_interval_seconds == 15
    assert host.clock_offset_ms == -1_250
    assert host.agent_version == "1.4.0"
    assert host.token_last_four == "9ZqA"
    assert host.token_created_at == NOW
    assert host.token_created_at is not None
    assert host.token_created_at.tzinfo is UTC
    assert host.token_revoked_at == NOW + timedelta(days=1)
    assert host.token_revoked_at is not None
    assert host.token_revoked_at.tzinfo is UTC
    assert host.open_alerts == 3
    assert host.model_dump()["last_report_at"] == NOW
    assert '"last_report_at":"2026-03-01T10:00:00Z"' in host.model_dump_json()
    assert '"token_created_at":"2026-03-01T10:00:00Z"' in host.model_dump_json()


@pytest.mark.parametrize("status", ["pending", "up", "degraded", "down", "auth_failed", "disabled"])
def test_host_read_accepts_every_status_of_the_closed_set(status: str) -> None:
    assert HostRead.model_validate(_host_payload(status=status)).status == status


@pytest.mark.parametrize("status", ["", "UP", "Healthy", "unknown", "ok", "maintenance"])
def test_host_read_refuses_a_status_outside_the_closed_set(status: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        HostRead.model_validate(_host_payload(status=status))

    assert _locations(excinfo) == [("literal_error", ("status",))]


@pytest.mark.parametrize(
    "host_id",
    [
        pytest.param("", id="empty"),
        pytest.param("01ARZ3NDEKTSV4RRFFQ69G5FA", id="twenty-five-characters"),
        pytest.param("01ARZ3NDEKTSV4RRFFQ69G5FAV1", id="twenty-seven-characters"),
        pytest.param("01arz3ndektsv4rrffq69g5fav", id="lower-case"),
        pytest.param("01ARZ3NDEKTSV4RRFFQ69G5FAI", id="character-outside-the-alphabet"),
    ],
)
def test_host_read_refuses_an_identifier_that_is_not_a_ulid(host_id: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        HostRead.model_validate(_host_payload(id=host_id))

    assert _locations(excinfo) == [("string_pattern_mismatch", ("id",))]


def test_host_read_refuses_a_naive_last_report_at() -> None:
    with pytest.raises(ValidationError) as excinfo:
        HostRead.model_validate(_host_payload(last_report_at=datetime(2026, 3, 1, 10, 0)))

    assert _errors(excinfo) == [
        ("value_error", ("last_report_at",), "Value error, datetime must be timezone-aware (UTC)")
    ]


@pytest.mark.parametrize("member", ["token_created_at", "token_revoked_at"])
def test_host_read_refuses_a_naive_token_timestamp(member: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        HostRead.model_validate(_host_payload(**{member: datetime(2026, 3, 1, 10, 0)}))

    assert _errors(excinfo) == [
        ("value_error", (member,), "Value error, datetime must be timezone-aware (UTC)")
    ]


@pytest.mark.parametrize(
    "member",
    ["agent_token", "token", "token_hash", "token_digest", "last_four"],
)
def test_host_read_refuses_a_token_member_it_does_not_declare(member: str) -> None:
    """Only the three metadata members exist: neither the token nor its digest has a field."""
    with pytest.raises(ValidationError) as excinfo:
        HostRead.model_validate(_host_payload(**{member: "deadbeef"}))

    assert _locations(excinfo) == [("extra_forbidden", (member,))]


def test_host_read_assembles_a_mapping_from_the_orm_label_rows() -> None:
    rows = [
        SimpleNamespace(key="env", value="prod"),
        SimpleNamespace(key="tier", value="web"),
    ]

    host = HostRead.model_validate(_host_payload(labels=rows))

    assert host.labels == {"env": "prod", "tier": "web"}
    assert isinstance(host.labels, dict)
    assert host.model_dump()["labels"] == {"env": "prod", "tier": "web"}


def test_host_read_accepts_the_label_rows_as_a_tuple() -> None:
    rows = (SimpleNamespace(key="env", value="prod"),)

    host = HostRead.model_validate(_host_payload(labels=rows))

    assert host.labels == {"env": "prod"}


def test_host_read_returns_a_mapping_it_was_given_untouched() -> None:
    host = HostRead.model_validate(_host_payload(labels=MappingProxyType({"env": "prod"})))

    assert host.labels == {"env": "prod"}
    assert isinstance(host.labels, dict)


@pytest.mark.parametrize(
    "labels",
    [
        pytest.param(None, id="null"),
        pytest.param(5, id="not-iterable"),
        pytest.param("env=prod", id="string"),
        pytest.param(b"env=prod", id="bytes"),
        pytest.param([{"key": "env", "value": "prod"}], id="plain-dict-rows"),
        pytest.param([SimpleNamespace(key="env")], id="row-without-a-value"),
        pytest.param([SimpleNamespace(key=1, value="prod")], id="row-with-a-non-string-key"),
        pytest.param([SimpleNamespace(key="env", value=1)], id="row-with-a-non-string-value"),
    ],
)
def test_host_read_refuses_a_labels_value_it_cannot_fold_into_a_mapping(labels: object) -> None:
    """Only a mapping or a sequence of key/value rows is a label set; nothing else is coerced."""
    with pytest.raises(ValidationError) as excinfo:
        HostRead.model_validate(_host_payload(labels=labels))

    assert _locations(excinfo) == [("dict_type", ("labels",))]


def test_host_read_validates_an_orm_row_and_drops_the_columns_it_does_not_declare() -> None:
    row = SimpleNamespace(
        id=HOST_ID,
        name="sim-a",
        status="up",
        registered_at=NOW,
        report_interval_seconds=30,
        labels=[SimpleNamespace(key="env", value="prod")],
        open_alerts=2,
    )

    host = HostRead.model_validate(row)

    assert host.id == HOST_ID
    assert host.labels == {"env": "prod"}
    assert host.open_alerts == 2
    assert "registered_at" not in host.model_dump()


def test_registered_at_is_not_a_member_of_the_response_contract() -> None:
    with pytest.raises(ValidationError) as excinfo:
        HostRead.model_validate(_host_payload(registered_at=NOW))

    assert _locations(excinfo) == [("extra_forbidden", ("registered_at",))]


# --------------------------------------------------------------------- host latest metrics


def test_a_host_that_has_not_reported_yet_has_no_latest_metrics() -> None:
    metrics = HostLatestMetrics()

    assert metrics.model_dump() == {
        "collected_at": None,
        "cpu_percent": None,
        "mem_percent": None,
        "disk_percent": None,
        "net_recv_bps": None,
        "net_sent_bps": None,
    }


def test_latest_metrics_carry_the_newest_sample_and_its_collection_time() -> None:
    metrics = HostLatestMetrics.model_validate(
        {
            "collected_at": datetime(2026, 3, 1, 12, 0, tzinfo=PLUS_TWO),
            "cpu_percent": 42.5,
            "mem_percent": 71.25,
            "disk_percent": 88.0,
            "net_recv_bps": 1_234.5,
            "net_sent_bps": 512.0,
        }
    )

    assert metrics.collected_at == NOW
    assert metrics.collected_at is not None
    assert metrics.collected_at.tzinfo is UTC
    assert metrics.cpu_percent == 42.5
    assert metrics.mem_percent == 71.25
    assert metrics.disk_percent == 88.0
    assert metrics.net_recv_bps == 1_234.5
    assert metrics.net_sent_bps == 512.0


def test_latest_metrics_refuse_a_naive_collection_time() -> None:
    with pytest.raises(ValidationError) as excinfo:
        HostLatestMetrics.model_validate({"collected_at": datetime(2026, 3, 1, 10, 0)})

    assert _errors(excinfo) == [
        ("value_error", ("collected_at",), "Value error, datetime must be timezone-aware (UTC)")
    ]


# -------------------------------------------------------------------------------- host detail


def test_host_detail_defaults_to_no_counts_and_an_empty_metric_record() -> None:
    detail = HostDetail.model_validate({"host": _host_payload()})

    assert detail.counts == {}
    assert detail.latest_metrics == HostLatestMetrics()
    assert detail.model_dump()["host"]["id"] == HOST_ID


def test_host_detail_carries_the_assembled_counts_and_latest_metrics() -> None:
    detail = HostDetail.model_validate(
        {
            "host": _host_payload(open_alerts=1),
            "counts": {"open_alerts": 1, "services": 4, "deployments": 2, "log_sources": 3},
            "latest_metrics": {"cpu_percent": 12.0},
        }
    )

    assert detail.counts == {"open_alerts": 1, "services": 4, "deployments": 2, "log_sources": 3}
    assert detail.host.open_alerts == 1
    assert detail.latest_metrics.cpu_percent == 12.0
    assert detail.latest_metrics.mem_percent is None


def test_host_detail_requires_its_host_member() -> None:
    with pytest.raises(ValidationError) as excinfo:
        HostDetail.model_validate({"counts": {}})

    assert _locations(excinfo) == [("missing", ("host",))]


def test_host_detail_refuses_a_count_that_is_not_an_integer() -> None:
    with pytest.raises(ValidationError) as excinfo:
        HostDetail.model_validate({"host": _host_payload(), "counts": {"services": "many"}})

    assert _locations(excinfo) == [("int_parsing", ("counts", "services"))]


# ------------------------------------------------------------------- host creation and token


def test_host_created_carries_the_host_and_the_one_time_agent_token() -> None:
    created = HostCreated.model_validate(
        {
            "host": _host_payload(labels=[SimpleNamespace(key="env", value="prod")]),
            "agent_token": "one-time-agent-token",
        }
    )

    assert created.agent_token == "one-time-agent-token"
    assert created.host.labels == {"env": "prod"}
    assert set(created.model_dump()) == {"host", "agent_token"}


@pytest.mark.parametrize("member", ["host", "agent_token"])
def test_host_created_requires_both_of_its_members(member: str) -> None:
    payload: dict[str, object] = {"host": _host_payload(), "agent_token": "one-time-agent-token"}
    del payload[member]

    with pytest.raises(ValidationError) as excinfo:
        HostCreated.model_validate(payload)

    assert _locations(excinfo) == [("missing", (member,))]


def test_the_rotated_token_response_serialises_the_token_and_nothing_else() -> None:
    response = AgentTokenResponse(agent_token="rotated-agent-token")

    assert response.model_dump() == {"agent_token": "rotated-agent-token"}
    assert response.model_dump_json() == '{"agent_token":"rotated-agent-token"}'
    assert list(AgentTokenResponse.model_fields) == ["agent_token"]


def test_host_created_hides_the_agent_token_from_its_repr() -> None:
    created = HostCreated.model_validate(
        {"host": _host_payload(), "agent_token": "plaintext-sentinel"}
    )

    assert created.agent_token == "plaintext-sentinel"
    assert "plaintext-sentinel" not in repr(created)
    assert "agent_token" not in repr(created)
    assert created.model_dump()["agent_token"] == "plaintext-sentinel"


def test_the_rotated_token_response_hides_the_agent_token_from_its_repr() -> None:
    response = AgentTokenResponse(agent_token="plaintext-sentinel")

    assert response.agent_token == "plaintext-sentinel"
    assert "plaintext-sentinel" not in repr(response)
    assert "agent_token" not in repr(response)
    assert response.model_dump() == {"agent_token": "plaintext-sentinel"}


def test_the_rotated_token_response_requires_the_token() -> None:
    with pytest.raises(ValidationError) as excinfo:
        AgentTokenResponse.model_validate({})

    assert _locations(excinfo) == [("missing", ("agent_token",))]


@pytest.mark.parametrize("member", ["agent_token_hash", "token_hash", "last_four", "token_digest"])
@pytest.mark.parametrize(
    ("model", "payload"),
    [
        pytest.param(
            HostCreated,
            {"host": _host_payload(), "agent_token": "one-time-agent-token"},
            id="host_created",
        ),
        pytest.param(AgentTokenResponse, {"agent_token": "rotated-agent-token"}, id="rotation"),
    ],
)
def test_no_token_digest_is_a_member_of_either_token_response(
    model: type[BaseModel], payload: dict[str, object], member: str
) -> None:
    """The backend keeps only the argon2id digest and the last four characters."""
    with pytest.raises(ValidationError) as excinfo:
        model.model_validate({**payload, member: "deadbeef"})

    assert _locations(excinfo) == [("extra_forbidden", (member,))]


# ------------------------------------------------------------------------------- log sources


def test_a_log_source_confines_its_path_under_the_allowed_root() -> None:
    source = LogSourceCreate(
        name="nginx-error", path="/var/log/nginx/error.log", allowed_root="/var/log"
    )

    assert source.path == "/var/log/nginx/error.log"
    assert source.allowed_root == "/var/log"
    assert source.enabled is True
    assert source.model_dump() == {
        "name": "nginx-error",
        "path": "/var/log/nginx/error.log",
        "allowed_root": "/var/log",
        "enabled": True,
    }


def test_a_log_source_may_be_configured_disabled_and_at_the_name_bound() -> None:
    source = LogSourceCreate(
        name="n" * 64, path="/var/log/app.log", allowed_root="/var/log", enabled=False
    )

    assert source.enabled is False
    assert len(source.name) == 64


@pytest.mark.parametrize(
    ("path", "allowed_root", "normalised"),
    [
        pytest.param("/var/log/app.log", "/var/log", "/var/log/app.log", id="inside-the-root"),
        pytest.param(
            "/var/log/../log/app.log",
            "/var/log",
            "/var/log/app.log",
            id="dot-dot-that-stays-inside-the-root",
        ),
        pytest.param("/var/log/./app.log", "/var/log", "/var/log/app.log", id="dot-segment"),
        pytest.param("/var/log//app.log", "/var/log", "/var/log/app.log", id="double-slash"),
        pytest.param("/var/log/app.log/", "/var/log/", "/var/log/app.log", id="trailing-slashes"),
        pytest.param(
            "/srv/anything/at/all.log",
            "/",
            "/srv/anything/at/all.log",
            id="a-root-of-the-filesystem",
        ),
    ],
)
def test_a_log_source_returns_the_normalised_path_it_judged(
    path: str, allowed_root: str, normalised: str
) -> None:
    """The stored value is the path the allowlist normalised, never the raw request text."""
    source = LogSourceCreate(name="app", path=path, allowed_root=allowed_root)

    assert source.path == normalised


@pytest.mark.parametrize("allowed_root", ["var/log", "./var/log", "logs", ""])
def test_a_log_source_requires_an_absolute_allowed_root(allowed_root: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        LogSourceCreate(name="app", path="/var/log/app.log", allowed_root=allowed_root)

    assert _errors(excinfo) == [("value_error", (), f"Value error, {_ALLOWED_ROOT_ABSOLUTE_RULE}")]


@pytest.mark.parametrize("path", ["var/log/app.log", "./app.log", "app.log", ""])
def test_a_log_source_requires_an_absolute_path(path: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        LogSourceCreate(name="app", path=path, allowed_root="/var/log")

    assert _errors(excinfo) == [("value_error", (), f"Value error, {_LOG_PATH_ABSOLUTE_RULE}")]


@pytest.mark.parametrize(
    ("path", "allowed_root"),
    [
        pytest.param("/var/logs-evil/app.log", "/var/logs", id="shared-prefix-on-a-path-boundary"),
        pytest.param("/var/log-evil/app.log", "/var/log", id="sibling-with-a-shared-prefix"),
        pytest.param("/etc/passwd", "/var/log", id="outside-the-root"),
        pytest.param("/", "/var/log", id="the-filesystem-root"),
        pytest.param("/var", "/var/log", id="the-parent-of-the-root"),
        pytest.param("/var/log/app.log", "/var/log/nginx", id="a-deeper-root"),
        pytest.param("/var/log/../../etc/passwd", "/var/log", id="dot-dot-out-of-the-root"),
        pytest.param("/var/log", "/var/log", id="the-root-itself"),
    ],
)
def test_a_log_source_refuses_a_path_outside_its_allowed_root(path: str, allowed_root: str) -> None:
    """Containment is decided on a path boundary, so a shared prefix is not containment."""
    with pytest.raises(ValidationError) as excinfo:
        LogSourceCreate(name="app", path=path, allowed_root=allowed_root)

    assert _errors(excinfo) == [("value_error", (), f"Value error, {_LOG_PATH_CONTAINMENT_RULE}")]


@pytest.mark.parametrize(
    ("path", "allowed_root", "field", "rule"),
    [
        pytest.param("/var/log/app\x00.log", "/var/log", "path", _LOG_PATH_TEXT_RULE, id="nul"),
        pytest.param(
            "/var/log/app\x07.log", "/var/log", "path", _LOG_PATH_TEXT_RULE, id="bell-in-the-path"
        ),
        pytest.param(
            "/var/log/app\n.log", "/var/log", "path", _LOG_PATH_TEXT_RULE, id="newline-in-the-path"
        ),
        pytest.param(
            "/var/log/app\x7f.log", "/var/log", "path", _LOG_PATH_TEXT_RULE, id="del-in-the-path"
        ),
        pytest.param(
            "/var/log/app.log",
            "/var/log\x00",
            "allowed_root",
            _ALLOWED_ROOT_TEXT_RULE,
            id="nul-in-the-root",
        ),
        pytest.param(
            "/var/log/app.log",
            "/var/lo\x07g",
            "allowed_root",
            _ALLOWED_ROOT_TEXT_RULE,
            id="bell-in-the-root",
        ),
        pytest.param(
            "/var/log/app.log",
            "/var/log\n",
            "allowed_root",
            _ALLOWED_ROOT_TEXT_RULE,
            id="newline-in-the-root",
        ),
        pytest.param(
            "/var/log/app.log",
            "/var/log\x7f",
            "allowed_root",
            _ALLOWED_ROOT_TEXT_RULE,
            id="del-in-the-root",
        ),
    ],
)
def test_a_log_source_refuses_a_path_or_root_carrying_a_control_character(
    path: str, allowed_root: str, field: str, rule: str
) -> None:
    """``log_sources.path`` and ``log_sources.allowed_root`` are UTF-8 ``text`` columns.

    Both are stored verbatim and travel on to the agent's ``config.sync`` frame, so a NUL
    byte the driver refuses — and the C0 controls and DEL the database would store and the
    dashboard would then render — are refused at the boundary, at the member the body named.
    """
    with pytest.raises(ValidationError) as excinfo:
        LogSourceCreate(name="app", path=path, allowed_root=allowed_root)

    assert _errors(excinfo) == [("value_error", (field,), f"Value error, {rule}")]


@pytest.mark.parametrize(
    ("path", "allowed_root", "field", "rule"),
    [
        pytest.param(
            "/var/log/app\ud800.log",
            "/var/log",
            "path",
            _LOG_PATH_TEXT_RULE,
            id="surrogate-in-the-path",
        ),
        pytest.param(
            "/var/log/app.log",
            "/var/log\ud800",
            "allowed_root",
            _ALLOWED_ROOT_TEXT_RULE,
            id="surrogate-in-the-root",
        ),
    ],
)
def test_a_log_source_refuses_an_unpaired_surrogate_in_its_path_or_root(
    path: str, allowed_root: str, field: str, rule: str
) -> None:
    """A lone surrogate is not UTF-8 text, and an unconstrained ``str`` field accepts it.

    Neither member carries a length bound, so pydantic's own string check does not run: the
    character rule is what refuses a value no ``text`` column could hold, at the member named.
    """
    with pytest.raises(ValidationError) as excinfo:
        LogSourceCreate(name="app", path=path, allowed_root=allowed_root)

    assert _errors(excinfo) == [("value_error", (field,), f"Value error, {rule}")]


@pytest.mark.parametrize(
    "path",
    [
        pytest.param("/var/log/my app.log", id="space"),
        pytest.param("/var/log/café.log", id="accented-latin"),
        pytest.param("/var/log/東京.log", id="cjk"),
        pytest.param("/var/log/deployed 🚀.log", id="astral-emoji"),
    ],
)
def test_a_log_source_accepts_a_path_of_printable_text(path: str) -> None:
    """The character rule refuses controls only: a path's spaces and any script pass."""
    source = LogSourceCreate(name="app", path=path, allowed_root="/var/log")

    assert source.path == path
    assert source.allowed_root == "/var/log"


def test_a_refused_log_path_message_never_echoes_the_rejected_value() -> None:
    """A path can itself carry a secret-shaped string, and the message reaches the log."""
    with pytest.raises(ValidationError) as excinfo:
        LogSourceCreate(name="app", path="/var/log/hunter2\x07.log", allowed_root="/var/log")

    messages = [error["msg"] for error in excinfo.value.errors()]

    assert messages == [f"Value error, {_LOG_PATH_TEXT_RULE}"]
    assert all("hunter2" not in message for message in messages)


@pytest.mark.parametrize(
    ("name", "error_type"),
    [("", "string_too_short"), ("n" * 65, "string_too_long")],
)
def test_a_log_source_name_is_bounded(name: str, error_type: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        LogSourceCreate(name=name, path="/var/log/app.log", allowed_root="/var/log")

    assert _locations(excinfo) == [(error_type, ("name",))]


@pytest.mark.parametrize(
    "name",
    [
        pytest.param("a\x00b", id="nul-byte"),
        pytest.param("a\x07b", id="bell"),
        pytest.param("a\nb", id="newline"),
        pytest.param("a\x7fb", id="del"),
    ],
)
def test_a_log_source_refuses_a_name_carrying_a_control_character(name: str) -> None:
    """``log_sources.name`` is a UTF-8 ``text`` column written verbatim.

    PostgreSQL refuses a NUL byte outright, so a name carrying one reached the driver and
    failed the ``INSERT`` as an unhandled ``500``. The boundary refuses it instead, at the
    ``name`` member the body named.
    """
    with pytest.raises(ValidationError) as excinfo:
        LogSourceCreate(name=name, path="/var/log/app.log", allowed_root="/var/log")

    assert _errors(excinfo) == [
        ("value_error", ("name",), f"Value error, {_LOG_SOURCE_NAME_TEXT_RULE}")
    ]


def test_a_log_source_refuses_a_lone_surrogate_in_its_name() -> None:
    """A lone surrogate is not UTF-8 text; pydantic's own string check refuses it first.

    ``name`` declares a length bound, so pydantic validates the string itself before the
    character rule runs: the refusal still names the ``name`` member.
    """
    with pytest.raises(ValidationError) as excinfo:
        LogSourceCreate(name="a\ud800b", path="/var/log/app.log", allowed_root="/var/log")

    assert _locations(excinfo) == [("string_unicode", ("name",))]


@pytest.mark.parametrize(
    "name",
    [
        pytest.param("app log", id="space"),
        pytest.param("café", id="accented-latin"),
        pytest.param("東京", id="cjk"),
        pytest.param("deployed 🚀", id="astral-emoji"),
    ],
)
def test_a_log_source_accepts_a_name_of_printable_text(name: str) -> None:
    """The character rule refuses controls only: a space, any script and an emoji pass."""
    source = LogSourceCreate(name=name, path="/var/log/app.log", allowed_root="/var/log")

    assert source.name == name


def test_a_refused_log_source_name_message_never_echoes_the_rejected_value() -> None:
    """A source name can itself carry a secret-shaped string, and the message reaches the log.

    Pydantic's own ``ValidationError`` rendering repeats the input; the rule message the module
    raises — the text that reaches the response body and the log — never does.
    """
    with pytest.raises(ValidationError) as excinfo:
        LogSourceCreate(name="hunter2\x00", path="/var/log/app.log", allowed_root="/var/log")

    messages = [error["msg"] for error in excinfo.value.errors()]

    assert messages == [f"Value error, {_LOG_SOURCE_NAME_TEXT_RULE}"]
    assert all("hunter2" not in message for message in messages)


def test_an_empty_log_source_update_sets_no_member() -> None:
    update = LogSourceUpdate()

    assert update.model_dump(exclude_unset=True) == {}
    assert update.enabled is None
    assert update.path is None


def test_a_log_source_update_enables_or_disables_the_source() -> None:
    update = LogSourceUpdate(enabled=False)

    assert update.model_dump(exclude_unset=True) == {"enabled": False}


def test_a_log_source_update_normalises_a_replacement_path() -> None:
    update = LogSourceUpdate(path="/var/log/./nginx/../nginx/access.log")

    assert update.path == "/var/log/nginx/access.log"


def test_a_log_source_update_resolves_a_dot_dot_segment_away() -> None:
    """The model judges the path's shape only; the handler holds the stored root's containment.

    ``/var/log/../../etc/passwd`` normalises to ``/etc/passwd``, which carries no ``..`` segment,
    so the shape rule passes here and the handler's re-validation against the source's stored
    ``allowed_root`` is the gate that refuses it.
    """
    update = LogSourceUpdate(path="/var/log/../../etc/passwd")

    assert update.path == "/etc/passwd"


def test_a_log_source_update_may_clear_the_path_with_a_null() -> None:
    update = LogSourceUpdate.model_validate({"path": None})

    assert update.model_dump(exclude_unset=True) == {"path": None}


@pytest.mark.parametrize("path", ["var/log/app.log", "./app.log", "app.log", ""])
def test_a_log_source_update_requires_an_absolute_path(path: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        LogSourceUpdate(path=path)

    assert _errors(excinfo) == [("value_error", (), f"Value error, {_LOG_PATH_ABSOLUTE_RULE}")]


@pytest.mark.parametrize(
    "path",
    [
        pytest.param("/var/log/app\x00.log", id="nul-byte"),
        pytest.param("/var/log/app\x07.log", id="bell"),
        pytest.param("/var/log/app\n.log", id="newline"),
        pytest.param("/var/log/app\x7f.log", id="del"),
        pytest.param("/var/log/app\ud800.log", id="lone-surrogate"),
    ],
)
def test_a_log_source_update_refuses_a_replacement_path_carrying_a_control_character(
    path: str,
) -> None:
    """A replacement path is written verbatim into ``log_sources.path``, so the rule still holds.

    ``PATCH`` carries no ``allowed_root``, so the model judges the path's shape alone; the
    character rule is part of that shape and answers at the ``path`` member the body named.
    """
    with pytest.raises(ValidationError) as excinfo:
        LogSourceUpdate(path=path)

    assert _errors(excinfo) == [("value_error", ("path",), f"Value error, {_LOG_PATH_TEXT_RULE}")]


def test_a_log_source_update_accepts_a_path_of_printable_text() -> None:
    """The character rule refuses controls only: a path's spaces and any script pass."""
    update = LogSourceUpdate(path="/var/log/my app café.log")

    assert update.path == "/var/log/my app café.log"


def test_a_log_source_row_round_trips_before_the_agent_has_reported_a_size() -> None:
    source = LogSourceRead.model_validate(_log_source_row())

    assert source.last_seen_size is None
    assert source.model_dump() == _log_source_row(last_seen_size=None)


def test_a_log_source_row_carries_the_size_the_agent_reported() -> None:
    source = LogSourceRead.model_validate(_log_source_row(last_seen_size=48_213))

    assert source.last_seen_size == 48_213
    assert source.model_dump()["last_seen_size"] == 48_213


def test_a_log_source_row_validates_an_orm_object() -> None:
    source = LogSourceRead.model_validate(SimpleNamespace(**_log_source_row()))

    assert source.id == 3
    assert source.name == "nginx-error"
    assert source.allowed_root == "/var/log"
    assert source.enabled is True


@pytest.mark.parametrize("member", ["id", "name", "path", "allowed_root", "enabled"])
def test_a_log_source_row_requires_every_stored_column(member: str) -> None:
    row = _log_source_row()
    del row[member]

    with pytest.raises(ValidationError) as excinfo:
        LogSourceRead.model_validate(row)

    assert _locations(excinfo) == [("missing", (member,))]


# ---------------------------------------------------------------------------- service checks


@pytest.mark.parametrize(
    ("kind", "members", "expected"),
    [
        pytest.param(
            "tcp",
            {"target": "10.0.0.5", "port": 5432},
            {
                "kind": "tcp",
                "target": "10.0.0.5",
                "port": 5432,
                "path": None,
                "interval_seconds": 60,
            },
            id="tcp-defaults-its-interval",
        ),
        pytest.param(
            "http",
            {"target": "api.internal", "port": 8080, "path": "/health", "interval_seconds": 10},
            {
                "kind": "http",
                "target": "api.internal",
                "port": 8080,
                "path": "/health",
                "interval_seconds": 10,
            },
            id="http-with-port-and-path",
        ),
        pytest.param(
            "http",
            {"target": "api.internal"},
            {
                "kind": "http",
                "target": "api.internal",
                "port": None,
                "path": None,
                "interval_seconds": 60,
            },
            id="http-leaves-the-scheme-defaults-alone",
        ),
        pytest.param(
            "http",
            {"target": "api.internal", "path": "/"},
            {
                "kind": "http",
                "target": "api.internal",
                "port": None,
                "path": "/",
                "interval_seconds": 60,
            },
            id="http-root-path",
        ),
        pytest.param(
            "process",
            {"target": "nginx", "interval_seconds": 3600},
            {
                "kind": "process",
                "target": "nginx",
                "port": None,
                "path": None,
                "interval_seconds": 3600,
            },
            id="process-at-the-interval-ceiling",
        ),
    ],
)
def test_a_service_check_accepts_the_members_its_kind_allows(
    kind: str, members: dict[str, object], expected: dict[str, object]
) -> None:
    check = ServiceCheckCreate.model_validate({"kind": kind, **members})

    assert check.model_dump() == expected


@pytest.mark.parametrize(
    ("payload", "rule"),
    [
        pytest.param(
            {"kind": "tcp", "target": "10.0.0.5"}, _TCP_PORT_RULE, id="tcp-without-a-port"
        ),
        pytest.param(
            {"kind": "tcp", "target": "10.0.0.5", "port": 5432, "path": "/health"},
            _TCP_PATH_RULE,
            id="tcp-with-a-path",
        ),
        pytest.param(
            {"kind": "process", "target": "nginx", "port": 80},
            _PROCESS_PORT_RULE,
            id="process-with-a-port",
        ),
        pytest.param(
            {"kind": "process", "target": "nginx", "path": "/health"},
            _PROCESS_PATH_RULE,
            id="process-with-a-path",
        ),
        pytest.param(
            {"kind": "http", "target": "api.internal", "path": "health"},
            _HTTP_PATH_RULE,
            id="http-path-without-a-leading-slash",
        ),
        pytest.param(
            {"kind": "http", "target": "api.internal", "path": ""},
            _HTTP_PATH_RULE,
            id="http-empty-path",
        ),
        pytest.param(
            {"kind": "http", "target": "api.internal", "path": "/he alth"},
            _HTTP_PATH_RULE,
            id="http-path-with-a-space",
        ),
        pytest.param(
            {"kind": "http", "target": "api.internal", "path": "/health\t"},
            _HTTP_PATH_RULE,
            id="http-path-with-a-tab",
        ),
        pytest.param(
            {"kind": "http", "target": "api.internal", "path": "/health\n"},
            _HTTP_PATH_RULE,
            id="http-path-with-a-newline",
        ),
        pytest.param(
            {"kind": "http", "target": "api.internal", "path": "/health\x00"},
            _HTTP_PATH_RULE,
            id="http-path-with-a-nul",
        ),
        pytest.param(
            {"kind": "http", "target": "api.internal", "path": "/health\x7f"},
            _HTTP_PATH_RULE,
            id="http-path-with-a-control-character",
        ),
    ],
)
def test_a_service_check_refuses_a_member_its_kind_forbids(
    payload: dict[str, object], rule: str
) -> None:
    with pytest.raises(ValidationError) as excinfo:
        ServiceCheckCreate.model_validate(payload)

    assert _errors(excinfo) == [("value_error", (), f"Value error, {rule}")]


@pytest.mark.parametrize(
    "target", ["127.0.0.1", "::1", "api-1.internal", "host_name", "10.0.0.5:5432", "a" * 255]
)
def test_a_service_check_target_accepts_any_non_whitespace_name(target: str) -> None:
    check = ServiceCheckCreate.model_validate({"kind": "process", "target": target})

    assert check.target == target


@pytest.mark.parametrize(
    "target",
    [
        "10.0.0.5 ",
        " 10.0.0.5",
        "10.0.0.5\t",
        "10.0.0.5\n",
        "10.0.0.5\r",
        "10.0.0.5\x00",
        "10.0.0.5\x1b",
        "10.0.0.5\x7f",
        "10.0.0.5\xa0",
        "10.0.0.5 $(reboot)",
    ],
)
def test_a_service_check_target_carries_no_whitespace_or_control_character(target: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        ServiceCheckCreate.model_validate({"kind": "tcp", "target": target, "port": 5432})

    assert _errors(excinfo) == [("value_error", ("target",), f"Value error, {_TARGET_RULE}")]


@pytest.mark.parametrize(
    ("target", "error_type"),
    [("", "string_too_short"), ("a" * 256, "string_too_long")],
)
def test_a_service_check_target_is_bounded(target: str, error_type: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        ServiceCheckCreate.model_validate({"kind": "process", "target": target})

    assert _locations(excinfo) == [(error_type, ("target",))]


@pytest.mark.parametrize(
    ("port", "error_type"),
    [(0, "greater_than_equal"), (-1, "greater_than_equal"), (65_536, "less_than_equal")],
)
def test_a_service_check_port_is_bounded_to_a_tcp_port(port: int, error_type: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        ServiceCheckCreate.model_validate({"kind": "tcp", "target": "10.0.0.5", "port": port})

    assert _locations(excinfo) == [(error_type, ("port",))]


@pytest.mark.parametrize(
    ("interval", "error_type"),
    [(9, "greater_than_equal"), (0, "greater_than_equal"), (3_601, "less_than_equal")],
)
def test_a_service_check_interval_is_bounded(interval: int, error_type: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        ServiceCheckCreate.model_validate(
            {"kind": "process", "target": "nginx", "interval_seconds": interval}
        )

    assert _locations(excinfo) == [(error_type, ("interval_seconds",))]


def test_a_service_check_create_defaults_its_interval_to_the_column_server_default() -> None:
    """An omitted interval lands on the cadence a row inserted without the column stores."""
    check = ServiceCheckCreate.model_validate({"kind": "process", "target": "nginx"})
    server_default = ServiceCheck.__table__.c.interval_seconds.server_default

    assert check.interval_seconds == 60
    assert isinstance(server_default, sa.DefaultClause)
    assert isinstance(server_default.arg, sa.TextClause)
    assert str(server_default.arg) == str(check.interval_seconds)


def test_a_service_check_path_at_the_column_width_is_accepted() -> None:
    path = "/" + "a" * (_MAX_CHECK_PATH_LENGTH - 1)

    check = ServiceCheckCreate.model_validate(
        {"kind": "http", "target": "api.internal", "path": path}
    )

    assert check.path == path
    assert len(check.path) == _MAX_CHECK_PATH_LENGTH


def test_a_service_check_path_wider_than_the_column_is_refused() -> None:
    path = "/" + "a" * _MAX_CHECK_PATH_LENGTH

    with pytest.raises(ValidationError) as excinfo:
        ServiceCheckCreate.model_validate({"kind": "http", "target": "api.internal", "path": path})

    assert _locations(excinfo) == [("string_too_long", ("path",))]


@pytest.mark.parametrize("kind", ["", "TCP", "icmp", "udp", "shell"])
def test_a_service_check_kind_is_one_of_the_three_probe_kinds(kind: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        ServiceCheckCreate.model_validate({"kind": kind, "target": "nginx"})

    assert _locations(excinfo) == [("literal_error", ("kind",))]


def test_an_empty_service_check_update_sets_no_member() -> None:
    update = ServiceCheckUpdate()

    assert update.model_dump(exclude_unset=True) == {}
    assert update.kind is None
    assert update.port is None
    assert update.path is None


@pytest.mark.parametrize(
    "payload",
    [
        pytest.param({"kind": "process"}, id="kind-process-without-clearing-the-port"),
        pytest.param({"kind": "tcp"}, id="kind-tcp-without-a-port"),
        pytest.param({"kind": "tcp", "port": None}, id="tcp-clearing-its-port"),
        pytest.param({"kind": "http", "path": "/health"}, id="http-with-a-path"),
        pytest.param({"path": None}, id="clearing-a-path"),
        pytest.param({"port": None}, id="clearing-a-port"),
        pytest.param({"target": None}, id="clearing-a-target"),
    ],
)
def test_a_service_check_update_judges_no_cross_field_rule(payload: dict[str, object]) -> None:
    """A partial body names only what it changes; the handler merges and re-validates it."""
    update = ServiceCheckUpdate.model_validate(payload)

    assert update.model_dump(exclude_unset=True) == payload


def test_a_service_check_update_refuses_the_enabled_member_of_a_log_source() -> None:
    """``PATCH`` bodies of the two host-scoped configs do not borrow each other's members."""
    with pytest.raises(ValidationError) as excinfo:
        ServiceCheckUpdate.model_validate({"enabled": False})

    assert _locations(excinfo) == [("extra_forbidden", ("enabled",))]


def test_a_service_check_update_still_judges_the_members_it_was_given() -> None:
    with pytest.raises(ValidationError) as excinfo:
        ServiceCheckUpdate.model_validate({"target": "10.0.0.5 "})

    assert _errors(excinfo) == [("value_error", ("target",), f"Value error, {_TARGET_RULE}")]


@pytest.mark.parametrize("path", ["health", "/he alth", "/health\t", "/health\x7f", " "])
def test_a_service_check_update_refuses_a_path_that_is_not_an_http_path(path: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        ServiceCheckUpdate.model_validate({"path": path})

    assert _errors(excinfo) == [("value_error", ("path",), f"Value error, {_HTTP_PATH_RULE}")]


@pytest.mark.parametrize(
    ("payload", "error_type", "loc"),
    [
        pytest.param({"port": 0}, "greater_than_equal", ("port",), id="port-zero"),
        pytest.param({"port": 65_536}, "less_than_equal", ("port",), id="port-over-the-ceiling"),
        pytest.param(
            {"interval_seconds": 9},
            "greater_than_equal",
            ("interval_seconds",),
            id="interval-under",
        ),
        pytest.param(
            {"interval_seconds": 3_601},
            "less_than_equal",
            ("interval_seconds",),
            id="interval-over",
        ),
        pytest.param({"kind": "udp"}, "literal_error", ("kind",), id="kind-outside-the-set"),
        pytest.param({"target": ""}, "string_too_short", ("target",), id="empty-target"),
        pytest.param({"target": "a" * 256}, "string_too_long", ("target",), id="over-long-target"),
        pytest.param(
            {"path": "/" + "a" * _MAX_CHECK_PATH_LENGTH},
            "string_too_long",
            ("path",),
            id="over-wide-path",
        ),
    ],
)
def test_a_service_check_update_holds_the_bounds_of_the_members_it_names(
    payload: dict[str, object], error_type: str, loc: tuple[str, ...]
) -> None:
    with pytest.raises(ValidationError) as excinfo:
        ServiceCheckUpdate.model_validate(payload)

    assert _locations(excinfo) == [(error_type, loc)]


@pytest.mark.parametrize(
    ("overrides", "expected"),
    [
        pytest.param({}, None, id="tcp"),
        pytest.param(
            {"kind": "http", "port": 8080, "path": "/health"},
            {
                "id": 11,
                "kind": "http",
                "target": "10.0.0.5",
                "port": 8080,
                "path": "/health",
                "interval_seconds": 60,
            },
            id="http",
        ),
        pytest.param(
            {"kind": "http", "port": None},
            {
                "id": 11,
                "kind": "http",
                "target": "10.0.0.5",
                "port": None,
                "path": None,
                "interval_seconds": 60,
            },
            id="http-with-no-port",
        ),
        pytest.param(
            {"kind": "process", "port": None, "target": "nginx"},
            {
                "id": 11,
                "kind": "process",
                "target": "nginx",
                "port": None,
                "path": None,
                "interval_seconds": 60,
            },
            id="process",
        ),
    ],
)
def test_a_stored_service_check_row_round_trips(
    overrides: dict[str, object], expected: dict[str, object] | None
) -> None:
    row = _service_check_row(**overrides)

    check = ServiceCheckRead.model_validate(row)

    assert check.model_dump() == (row if expected is None else expected)


def test_a_service_check_row_reads_an_absent_port_and_path_as_null() -> None:
    check = ServiceCheckRead.model_validate(
        {"id": 11, "kind": "process", "target": "nginx", "interval_seconds": 60}
    )

    assert check.port is None
    assert check.path is None


def test_a_service_check_row_validates_an_orm_object() -> None:
    check = ServiceCheckRead.model_validate(
        SimpleNamespace(**_service_check_row(kind="process", port=None, target="nginx"))
    )

    assert check.kind == "process"
    assert check.port is None
    assert check.interval_seconds == 60


@pytest.mark.parametrize("member", ["id", "kind", "target", "interval_seconds"])
def test_a_service_check_row_requires_every_non_nullable_column(member: str) -> None:
    row = _service_check_row()
    del row[member]

    with pytest.raises(ValidationError) as excinfo:
        ServiceCheckRead.model_validate(row)

    assert _locations(excinfo) == [("missing", (member,))]


# ----------------------------------------- host, log-source and service-check write responses

# A host row carrying every member ``HostRead`` declares: the wrapper's round trip compares
# the dump against this mapping, so a row missing a defaulted member would compare against
# the defaults instead of against the row the handler passed in.
_HOST_ROW: dict[str, object] = _host_payload(
    last_report_at=NOW,
    report_interval_seconds=30,
    clock_offset_ms=12,
    agent_version="1.4.0",
    token_last_four="9ZqA",
    token_created_at=NOW,
    token_revoked_at=NOW + timedelta(days=1),
    open_alerts=2,
    labels={"env": "prod"},
)

# The three write-response wrappers of plan 0.7.3, each with the key it nests the read row
# under and a row carrying every member the read model declares, so the round trip is exact.
_WRITE_WRAPPERS: list[tuple[type[BaseModel], str, dict[str, object]]] = [
    (HostResponse, "host", _HOST_ROW),
    (LogSourceResponse, "source", _log_source_row(last_seen_size=48_213)),
    (ServiceCheckResponse, "check", _service_check_row()),
]


@pytest.mark.parametrize(
    ("model", "key", "row"),
    _WRITE_WRAPPERS,
    ids=[model.__name__ for model, _, _ in _WRITE_WRAPPERS],
)
def test_a_write_response_nests_the_read_row_under_its_wrapper_key(
    model: type[BaseModel], key: str, row: dict[str, object]
) -> None:
    """The wrapper is the same read row one level down, under the key the client reads."""
    response = model.model_validate({key: row})

    assert list(model.model_fields) == [key]
    assert response.model_dump() == {key: row}


@pytest.mark.parametrize(
    ("model", "key", "row"),
    _WRITE_WRAPPERS,
    ids=[model.__name__ for model, _, _ in _WRITE_WRAPPERS],
)
def test_a_write_response_requires_its_wrapper_key(
    model: type[BaseModel], key: str, row: dict[str, object]
) -> None:
    with pytest.raises(ValidationError) as excinfo:
        model.model_validate({})

    assert _locations(excinfo) == [("missing", (key,))]


@pytest.mark.parametrize(
    ("model", "key", "row"),
    _WRITE_WRAPPERS,
    ids=[model.__name__ for model, _, _ in _WRITE_WRAPPERS],
)
def test_a_write_response_refuses_the_flat_read_row(
    model: type[BaseModel], key: str, row: dict[str, object]
) -> None:
    """Closed at both levels: a flat row is a missing wrapper key plus forbidden members."""
    with pytest.raises(ValidationError) as excinfo:
        model.model_validate(row)

    assert set(_locations(excinfo)) == {("missing", (key,))} | {
        ("extra_forbidden", (member,)) for member in row
    }


@pytest.mark.parametrize(
    ("model", "key", "row"),
    _WRITE_WRAPPERS,
    ids=[model.__name__ for model, _, _ in _WRITE_WRAPPERS],
)
def test_a_write_response_refuses_a_top_level_member_it_does_not_declare(
    model: type[BaseModel], key: str, row: dict[str, object]
) -> None:
    """The sibling wrapper's key is refused too: ``{source}`` is not a ``{check}`` body."""
    sibling_key = "check" if key == "source" else "source"

    with pytest.raises(ValidationError) as excinfo:
        model.model_validate({key: row, sibling_key: row})

    assert _locations(excinfo) == [("extra_forbidden", (sibling_key,))]


# ------------------------------------------------------------------------- the module surface

# One valid payload per declared model. The table is the suite's coverage ledger: every model the
# module declares appears here, so a model added to ``__all__`` without a payload fails the export
# test below rather than sitting untested.
_MODEL_PAYLOADS: list[tuple[type[BaseModel], dict[str, object]]] = [
    (HostCreate, {"name": "sim-a", "labels": {"env": "prod"}}),
    (HostUpdate, {"name": "sim-b", "labels": {"env": "prod"}, "disabled": True}),
    (HostRead, _host_payload()),
    (HostResponse, {"host": _host_payload()}),
    (HostLatestMetrics, {"cpu_percent": 1.5}),
    (ConfigSyncRejection, _config_sync_rejection()),
    (ConfigSyncStatus, {"status": "applied", "at": NOW, "rejected": [], "error": None}),
    (HostDetail, {"host": _host_payload()}),
    (HostSummaryMetrics, {"cpu_percent": 1.5}),
    (HostSummaryRow, {"host": _host_payload(), "metrics": {"cpu_percent": 1.5}}),
    (
        HostSummaryList,
        {"total": 2, "hosts": [{"host": _host_payload(), "metrics": {"cpu_percent": 1.5}}]},
    ),
    (HostCreated, {"host": _host_payload(), "agent_token": "one-time-agent-token"}),
    (AgentTokenResponse, {"agent_token": "rotated-agent-token"}),
    (
        LogSourceCreate,
        {"name": "app", "path": "/var/log/app.log", "allowed_root": "/var/log"},
    ),
    (LogSourceUpdate, {"enabled": False}),
    (LogSourceRead, _log_source_row()),
    (LogSourceResponse, {"source": _log_source_row()}),
    (ServiceCheckCreate, {"kind": "tcp", "target": "10.0.0.5", "port": 5432}),
    (ServiceCheckUpdate, {"interval_seconds": 30}),
    (ServiceCheckRead, _service_check_row()),
    (ServiceCheckResponse, {"check": _service_check_row()}),
]


def test_every_model_the_module_exports_is_covered_by_this_suite() -> None:
    exported_models = {name for name in hosts.__all__ if isinstance(getattr(hosts, name), type)}

    assert exported_models == {model.__name__ for model, _ in _MODEL_PAYLOADS}
    assert set(hosts.__all__) == exported_models | {
        "ConfigSyncState",
        "HostStatus",
        "ServiceCheckKind",
    }


def test_the_literal_vocabularies_are_the_closed_sets_the_tables_fix() -> None:
    assert get_args(hosts.HostStatus) == (
        "pending",
        "up",
        "degraded",
        "down",
        "auth_failed",
        "disabled",
    )
    assert get_args(hosts.ServiceCheckKind) == ("tcp", "http", "process")
    assert get_args(hosts.ConfigSyncState) == ("applied", "partial", "failed")


@pytest.mark.parametrize(
    ("model", "payload"),
    _MODEL_PAYLOADS,
    ids=[model.__name__ for model, _ in _MODEL_PAYLOADS],
)
def test_every_declared_model_validates_its_minimal_payload(
    model: type[BaseModel], payload: dict[str, object]
) -> None:
    assert isinstance(model.model_validate(payload), BaseModel)


@pytest.mark.parametrize(
    ("model", "payload"),
    _MODEL_PAYLOADS,
    ids=[model.__name__ for model, _ in _MODEL_PAYLOADS],
)
def test_every_declared_model_refuses_a_member_it_does_not_declare(
    model: type[BaseModel], payload: dict[str, object]
) -> None:
    """Closed models: a member the contract does not name fails loudly instead of vanishing."""
    with pytest.raises(ValidationError) as excinfo:
        model.model_validate({**payload, "undeclared_member": "value"})

    assert _locations(excinfo) == [("extra_forbidden", ("undeclared_member",))]


def test_only_the_two_token_responses_declare_a_member_that_carries_the_agent_token() -> None:
    """No model carries the token or its digest; ``HostRead`` carries metadata only."""
    carriers = {
        model.__name__ for model, _ in _MODEL_PAYLOADS if "agent_token" in model.model_fields
    }

    assert carriers == {"HostCreated", "AgentTokenResponse"}
    token_members = {
        model.__name__: sorted(name for name in model.model_fields if "token" in name)
        for model, _ in _MODEL_PAYLOADS
    }
    assert {name: members for name, members in token_members.items() if members} == {
        "HostRead": ["token_created_at", "token_last_four", "token_revoked_at"],
        "HostCreated": ["agent_token"],
        "AgentTokenResponse": ["agent_token"],
    }
    assert {
        model.__name__
        for model, _ in _MODEL_PAYLOADS
        if any("hash" in name or "digest" in name for name in model.model_fields)
    } == set()
    assert AgentTokenResponse.model_fields["agent_token"].annotation is str
