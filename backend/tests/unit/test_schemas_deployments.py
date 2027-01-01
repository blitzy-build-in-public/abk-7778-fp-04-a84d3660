"""Unit tests for the deployment, rollback and stream contracts in ``app.schemas.deployments``.

The module is the whole body surface of the deployment routes (plan 0.7.3), and this suite pins the
rules its own docstrings state. A deploy request names a configured object, never a command: every
model is closed (``extra="forbid"``), so a member the contract does not declare is refused instead
of dropped — a ``command`` on a deploy request, a ``request_id`` on a deployment row (idempotency
lives in ``job_runs``, never on ``deployments``) and a ``seq`` or ``ts`` on a stream frame. A
target's ``repo_path`` and ``compose_file`` are absolute normalised paths with no ``..`` segment
and no NUL byte, and ``app.security.allowlist`` stays the one definition of both shapes. Every
stored member of a target — ``repo_path``, ``compose_file``, ``remote``, ``branch`` and
``service_name`` whichever restart path it names — is held to the target stored-text rule
before any other check: a NUL byte, any C0 control (TAB and ESC included), a DEL or an
unpaired surrogate is refused under the member that carried it, so a NUL byte answers ``422``
naming the member rather than the allowlist's ``400``.
``service_kind`` picks one of the two configured restart argv forms: ``compose`` requires a compose
file, ``systemd`` refuses one and holds its single unit name to the unit-name alphabet, so a compose
service name is bounded in length but not held to that alphabet. A commit sha is 40 lower-case hex
characters whenever it is present — ``from_sha`` and ``to_sha`` on a history row, ``to_sha`` on a
stream frame. The idempotency key of a deploy or a rollback is a 26-character Crockford ULID or a
UUID v4 and nothing else, and a UUID is canonicalised to lower case so one key in either spelling is
one ``job_runs.run_key``; a rollback's key is optional because the handler derives one for a
bodyless call. A deploy request's ``target_id`` is bounded to the signed 64-bit range
``deployment_targets.id`` holds, so an id the column cannot carry is refused at the contract
while both ends of the range are accepted. ``output_excerpt`` is bounded by
``MAX_OUTPUT_EXCERPT_LENGTH``, and every timestamp is timezone-aware and normalised to UTC.

Two facts are pinned as the module implements them, because a later change could quietly reverse
either. The allowlist validators are called directly from the field validators (imported
function-locally so ``app.security`` stays out of this package's import graph), so a value the
allowlist refuses leaves pydantic as an :class:`app.schemas.common.AppError` carrying the
allowlist's rule text, while only the rules the module raises itself arrive as pydantic
``value_error`` entries. And ``compose_file`` is held to the checkout path's shape with no
containment test against ``repo_path``: neither the module nor the plan states one.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any

import pytest
from pydantic import ValidationError

from app.schemas import deployments
from app.schemas.common import AppError, ErrorCode
from app.schemas.deployments import (
    MAX_OUTPUT_EXCERPT_LENGTH,
    DeploymentAccepted,
    DeploymentCreate,
    DeploymentRead,
    DeploymentStreamFrame,
    DeploymentTargetCreate,
    DeploymentTargetRead,
    DeploymentTargetResponse,
    RollbackRequest,
    RollbackResponse,
)

HOST_ID = "01ARZ3NDEKTSV4RRFFQ69G5FAV"
REQUEST_ULID = "01BX5ZZKBKACTAV9WEVGEMMVRZ"
REQUEST_UUID4 = "550e8400-e29b-41d4-a716-446655440000"
SHA_A = "0123456789abcdef" * 2 + "01234567"
SHA_B = "fedcba9876543210" * 2 + "fedcba98"
NOW = datetime(2026, 3, 1, 10, 0, tzinfo=UTC)
LATER = NOW + timedelta(minutes=2, seconds=5)
PLUS_TWO = timezone(timedelta(hours=2))

# The rule texts the module and the allowlist it delegates to raise, asserted verbatim: a reworded
# rule is a contract change and must fail here rather than pass silently.
_SHA_RULE = "commit sha must be 40 lower-case hex characters"
_REQUEST_ID_RULE = "request_id must be a 26-character ULID or a UUID v4"
_COMPOSE_FILE_REQUIRED_RULE = (
    "compose_file is required when service_kind is 'compose': the restart argv is "
    "`docker compose -f <compose_file> up -d --no-deps <service>`"
)
_COMPOSE_FILE_REFUSED_RULE = "compose_file applies only when service_kind is 'compose'"
_REPO_PATH_RULE = "repository path must be absolute and contain no '..' segment"
_REPO_PATH_TEXT_RULE = "repo_path must not contain control characters or unpaired surrogates"
_COMPOSE_FILE_TEXT_RULE = "compose_file must not contain control characters or unpaired surrogates"
_REMOTE_TEXT_RULE = "remote must not contain control characters or unpaired surrogates"
_BRANCH_TEXT_RULE = "branch must not contain control characters or unpaired surrogates"
_SERVICE_NAME_TEXT_RULE = "service_name must not contain control characters or unpaired surrogates"
_UNIT_NAME_RULE = "unit name must match ^[A-Za-z0-9@._:-]{1,255}$"
_REVISION_RULE = (
    "revision must be a 40-character lowercase hex sha or a branch name matching "
    "^[A-Za-z0-9._/-]{1,255}$ with no leading '-' or '/', no trailing '/' or '.lock', "
    "and no '..' or '//'"
)
_NAIVE_DATETIME_RULE = "datetime must be timezone-aware (UTC)"


def _errors(
    excinfo: pytest.ExceptionInfo[ValidationError],
) -> list[tuple[str, tuple[Any, ...], str]]:
    """Return ``(type, location, message)`` for every error pydantic reported."""
    return [(error["type"], error["loc"], error["msg"]) for error in excinfo.value.errors()]


def _locations(excinfo: pytest.ExceptionInfo[ValidationError]) -> list[tuple[str, tuple[Any, ...]]]:
    """Return ``(type, location)`` only, for refusals whose message is pydantic's own."""
    return [(error["type"], error["loc"]) for error in excinfo.value.errors()]


def _rule_error(rule: str) -> tuple[str, tuple[Any, ...], str]:
    """The error tuple a module rule raised from a model- or field-level validator produces."""
    return ("value_error", (), f"Value error, {rule}")


def _target_payload(**overrides: object) -> dict[str, object]:
    """A valid systemd ``DeploymentTargetCreate`` payload with every member named explicitly."""
    payload: dict[str, object] = {
        "repo_path": "/srv/app",
        "remote": "origin",
        "branch": "main",
        "service_kind": "systemd",
        "service_name": "fleetview-web.service",
        "compose_file": None,
    }
    payload.update(overrides)
    return payload


def _compose_payload(**overrides: object) -> dict[str, object]:
    """A valid compose ``DeploymentTargetCreate`` payload."""
    payload = _target_payload(
        service_kind="compose",
        service_name="web",
        compose_file="/srv/app/docker-compose.yml",
    )
    payload.update(overrides)
    return payload


def _target_row(**overrides: object) -> dict[str, object]:
    """A stored ``deployment_targets`` row as the endpoint reads it."""
    row: dict[str, object] = {
        "id": 4,
        "repo_path": "/srv/app",
        "remote": "origin",
        "branch": "main",
        "service_kind": "systemd",
        "service_name": "nginx.service",
        "compose_file": None,
        "rejection_reason": None,
    }
    row.update(overrides)
    return row


def _deploy_create_payload(**overrides: object) -> dict[str, object]:
    """A valid ``DeploymentCreate`` payload with every member named explicitly."""
    payload: dict[str, object] = {
        "host_id": HOST_ID,
        "target_id": 7,
        "ref": None,
        "request_id": REQUEST_ULID,
    }
    payload.update(overrides)
    return payload


def _deployment_row(**overrides: object) -> dict[str, object]:
    """A finished ``deployments`` row as the history endpoint reads it."""
    row: dict[str, object] = {
        "id": 12,
        "host_id": HOST_ID,
        "target_id": 7,
        "requested_by": 3,
        "kind": "deploy",
        "from_sha": SHA_A,
        "to_sha": SHA_B,
        "status": "succeeded",
        "started_at": NOW,
        "finished_at": LATER,
        "output_excerpt": None,
    }
    row.update(overrides)
    return row


# --------------------------------------------------------------------------- module surface


def test_the_module_exports_the_contract_models_and_the_excerpt_ceiling() -> None:
    assert set(deployments.__all__) == {
        "MAX_OUTPUT_EXCERPT_LENGTH",
        "DeploymentAccepted",
        "DeploymentCreate",
        "DeploymentKind",
        "DeploymentRead",
        "DeploymentStatus",
        "DeploymentStreamFrame",
        "DeploymentTargetCreate",
        "DeploymentTargetRead",
        "DeploymentTargetResponse",
        "RollbackRequest",
        "RollbackResponse",
        "ServiceKind",
    }
    for name in deployments.__all__:
        assert hasattr(deployments, name)
    assert MAX_OUTPUT_EXCERPT_LENGTH == 8192


# ----------------------------------------------------------------------- deployment targets


def test_a_minimal_target_create_fills_the_documented_defaults() -> None:
    target = DeploymentTargetCreate.model_validate(
        {"repo_path": "/srv/app", "service_name": "nginx.service"}
    )

    assert target.remote == "origin"
    assert target.branch == "main"
    assert target.service_kind == "systemd"
    assert target.compose_file is None
    assert target.model_dump() == {
        "repo_path": "/srv/app",
        "remote": "origin",
        "branch": "main",
        "service_kind": "systemd",
        "service_name": "nginx.service",
        "compose_file": None,
    }


def test_a_systemd_target_carries_its_configuration_verbatim() -> None:
    target = DeploymentTargetCreate.model_validate(_target_payload())

    assert target.model_dump() == _target_payload()


def test_a_compose_target_carries_the_compose_file_it_restarts() -> None:
    target = DeploymentTargetCreate.model_validate(_compose_payload())

    assert target.service_kind == "compose"
    assert target.service_name == "web"
    assert target.compose_file == "/srv/app/docker-compose.yml"
    assert target.model_dump() == _compose_payload()


@pytest.mark.parametrize(
    ("repo_path", "expected"),
    [
        pytest.param("/srv/app", "/srv/app", id="plain"),
        pytest.param("/", "/", id="root"),
        pytest.param("/srv//app/./repo/", "/srv/app/repo", id="normalised"),
        pytest.param("/srv/app/", "/srv/app", id="trailing-slash-dropped"),
    ],
)
def test_target_create_normalises_an_absolute_repo_path(repo_path: str, expected: str) -> None:
    target = DeploymentTargetCreate.model_validate(_target_payload(repo_path=repo_path))

    assert target.repo_path == expected
    assert target.model_dump()["repo_path"] == expected


@pytest.mark.parametrize(
    ("repo_path", "rule"),
    [
        pytest.param("srv/app", _REPO_PATH_RULE, id="relative"),
        pytest.param("./srv/app", _REPO_PATH_RULE, id="dot-relative"),
        pytest.param("", _REPO_PATH_RULE, id="empty"),
        pytest.param("/srv/../etc", _REPO_PATH_RULE, id="traversal"),
        pytest.param("/srv/app/..", _REPO_PATH_RULE, id="trailing-traversal"),
    ],
)
def test_target_create_refuses_a_repo_path_that_is_not_an_absolute_normalised_path(
    repo_path: str, rule: str
) -> None:
    with pytest.raises(AppError) as excinfo:
        DeploymentTargetCreate.model_validate(_target_payload(repo_path=repo_path))

    assert excinfo.value.code is ErrorCode.validation_error
    assert excinfo.value.status_code == 400
    assert excinfo.value.message == rule


def test_a_target_path_that_is_not_a_string_is_a_pydantic_refusal() -> None:
    with pytest.raises(ValidationError) as excinfo:
        DeploymentTargetCreate.model_validate(_target_payload(repo_path=None))

    assert _locations(excinfo) == [("string_type", ("repo_path",))]


def test_compose_file_is_normalised_like_the_checkout_path() -> None:
    target = DeploymentTargetCreate.model_validate(
        _compose_payload(compose_file="/srv//app/./docker-compose.yml")
    )

    assert target.compose_file == "/srv/app/docker-compose.yml"


@pytest.mark.parametrize(
    ("compose_file", "rule"),
    [
        pytest.param("docker-compose.yml", _REPO_PATH_RULE, id="relative"),
        pytest.param("/srv/app/../etc/compose.yml", _REPO_PATH_RULE, id="traversal"),
        pytest.param("", _REPO_PATH_RULE, id="empty"),
    ],
)
def test_compose_file_is_held_to_the_repo_path_shape(compose_file: str, rule: str) -> None:
    with pytest.raises(AppError) as excinfo:
        DeploymentTargetCreate.model_validate(_compose_payload(compose_file=compose_file))

    assert excinfo.value.code is ErrorCode.validation_error
    assert excinfo.value.message == rule


@pytest.mark.parametrize(
    "repo_path",
    [
        pytest.param("/srv/app\x00", id="nul-byte"),
        pytest.param("/srv/ap\x07p", id="bell"),
        pytest.param("/srv/ap\tp", id="tab"),
        pytest.param("/srv/ap\x1bp", id="esc"),
        pytest.param("/srv/app\n", id="newline"),
        pytest.param("/srv/app\x1f", id="unit-separator"),
        pytest.param("/srv/app\x7f", id="del"),
        pytest.param("/srv/ap\ud800p", id="lone-surrogate"),
    ],
)
def test_target_create_refuses_a_repo_path_the_store_cannot_hold(repo_path: str) -> None:
    """``deployment_targets.repo_path`` is a ``text`` column written verbatim and pushed on.

    ``validate_repo_path`` judges the path's shape alone, so the NUL byte, the C0 controls and
    DEL it leaves through were stored and then rendered back to the dashboard and sent to the
    agent in a ``config.sync`` frame, and a lone surrogate no UTF-8 encoding can carry reached
    the driver. The target stored-text rule therefore runs first, turning every one of them —
    a NUL byte, TAB and ESC included — into a ``422`` naming ``repo_path``; the allowlist's
    shape check then judges the text that passed.
    """
    with pytest.raises(ValidationError) as excinfo:
        DeploymentTargetCreate.model_validate(_target_payload(repo_path=repo_path))

    assert _errors(excinfo) == [
        ("value_error", ("repo_path",), f"Value error, {_REPO_PATH_TEXT_RULE}"),
    ]


@pytest.mark.parametrize(
    "compose_file",
    [
        pytest.param("/srv/app/docker-compose.yml\x00", id="nul-byte"),
        pytest.param("/srv/app/docker-compose\x07.yml", id="bell"),
        pytest.param("/srv/app/docker-compose\t.yml", id="tab"),
        pytest.param("/srv/app/docker-compose\x1b.yml", id="esc"),
        pytest.param("/srv/app/docker-compose.yml\n", id="newline"),
        pytest.param("/srv/app/docker-compose\x7f.yml", id="del"),
        pytest.param("/srv/app/docker-compose\ud800.yml", id="lone-surrogate"),
    ],
)
def test_compose_file_refuses_text_the_store_cannot_hold(compose_file: str) -> None:
    """The compose file is held to the checkout's stored-text rule, under its own member."""
    with pytest.raises(ValidationError) as excinfo:
        DeploymentTargetCreate.model_validate(_compose_payload(compose_file=compose_file))

    assert _errors(excinfo) == [
        ("value_error", ("compose_file",), f"Value error, {_COMPOSE_FILE_TEXT_RULE}"),
    ]


@pytest.mark.parametrize(
    "repo_path",
    [
        pytest.param("/srv/my app", id="space"),
        pytest.param("/srv/café", id="accented-latin"),
        pytest.param("/srv/東京", id="cjk"),
        pytest.param("/srv/deployed 🚀", id="astral-emoji"),
    ],
)
def test_target_create_accepts_a_path_of_storable_text(repo_path: str) -> None:
    """The character rule refuses controls only: spaces, any script and emoji pass."""
    target = DeploymentTargetCreate.model_validate(_target_payload(repo_path=repo_path))

    assert target.repo_path == repo_path


def test_a_refused_target_member_message_never_echoes_the_rejected_value() -> None:
    """A path can itself carry a secret-shaped string, and the message reaches the log."""
    with pytest.raises(ValidationError) as excinfo:
        DeploymentTargetCreate.model_validate(_target_payload(repo_path="/srv/hunter2\x07app"))

    messages = [error["msg"] for error in excinfo.value.errors()]

    assert messages == [f"Value error, {_REPO_PATH_TEXT_RULE}"]
    assert all("hunter2" not in message for message in messages)


@pytest.mark.parametrize(
    ("payload", "field", "rule"),
    [
        pytest.param(
            _target_payload(remote="ori\x07gin"), "remote", _REMOTE_TEXT_RULE, id="remote-bell"
        ),
        pytest.param(
            _target_payload(remote="ori\x00gin"), "remote", _REMOTE_TEXT_RULE, id="remote-nul"
        ),
        pytest.param(
            _target_payload(branch="ma\nin"), "branch", _BRANCH_TEXT_RULE, id="branch-newline"
        ),
        pytest.param(
            _target_payload(branch="ma\x7fin"), "branch", _BRANCH_TEXT_RULE, id="branch-del"
        ),
        pytest.param(
            _target_payload(remote="ori\tgin"), "remote", _REMOTE_TEXT_RULE, id="remote-tab"
        ),
        pytest.param(
            _target_payload(branch="ma\x1bin"), "branch", _BRANCH_TEXT_RULE, id="branch-esc"
        ),
        pytest.param(
            _compose_payload(service_name="we\x07b"),
            "service_name",
            _SERVICE_NAME_TEXT_RULE,
            id="compose-service-bell",
        ),
        pytest.param(
            _compose_payload(service_name="we\x00b"),
            "service_name",
            _SERVICE_NAME_TEXT_RULE,
            id="compose-service-nul",
        ),
        pytest.param(
            _target_payload(service_name="de\x00mo"),
            "service_name",
            _SERVICE_NAME_TEXT_RULE,
            id="systemd-service-nul",
        ),
        pytest.param(
            _target_payload(service_name="de\x07mo"),
            "service_name",
            _SERVICE_NAME_TEXT_RULE,
            id="systemd-service-bell",
        ),
        pytest.param(
            _target_payload(service_name="nginx.service\n"),
            "service_name",
            _SERVICE_NAME_TEXT_RULE,
            id="systemd-service-trailing-newline",
        ),
    ],
)
def test_target_create_refuses_a_name_member_carrying_a_control_character(
    payload: dict[str, object], field: str, rule: str
) -> None:
    """Every stored member of a target is held to the target stored-text rule.

    ``remote``, ``branch`` and ``service_name`` — a compose service name or a systemd unit
    name alike — are written verbatim into ``deployment_targets`` and pushed to the agent in
    a ``config.sync`` frame, so a NUL byte the driver refuses, any C0 control (TAB and ESC
    included) and DEL the database would store and the dashboard would render back, answers
    ``422`` naming the member that carried it. The rule runs before every other check, so a
    systemd service name is refused here before ``app.security.allowlist.validate_unit_name``
    sees it; the unit alphabet still refuses what the text rule lets through — a space, ``;``,
    ``/``, ``|`` or a non-ASCII character.
    """
    with pytest.raises(ValidationError) as excinfo:
        DeploymentTargetCreate.model_validate(payload)

    assert _errors(excinfo) == [("value_error", (field,), f"Value error, {rule}")]


@pytest.mark.parametrize(
    ("payload", "field"),
    [
        pytest.param(_target_payload(remote="ori\ud800gin"), "remote", id="remote-lone-surrogate"),
        pytest.param(_target_payload(branch="ma\ud800in"), "branch", id="branch-lone-surrogate"),
        pytest.param(
            _compose_payload(service_name="we\ud800b"),
            "service_name",
            id="compose-service-lone-surrogate",
        ),
    ],
)
def test_a_length_bounded_name_member_refuses_a_lone_surrogate_before_the_text_rule(
    payload: dict[str, object], field: str
) -> None:
    """A lone surrogate is not UTF-8 text, and pydantic's own string check refuses it first.

    ``remote``, ``branch`` and ``service_name`` carry a length bound, so their string check
    runs before the character rule and reports ``string_unicode`` — still under the member
    that carried the value, which is what the dashboard keys its field error on.
    """
    with pytest.raises(ValidationError) as excinfo:
        DeploymentTargetCreate.model_validate(payload)

    assert _locations(excinfo) == [("string_unicode", (field,))]


@pytest.mark.parametrize(
    "payload",
    [
        pytest.param(_compose_payload(compose_file=None), id="null-compose-file"),
        pytest.param(
            {k: v for k, v in _compose_payload().items() if k != "compose_file"},
            id="absent-compose-file",
        ),
    ],
)
def test_a_compose_target_without_a_compose_file_is_refused(payload: dict[str, object]) -> None:
    with pytest.raises(ValidationError) as excinfo:
        DeploymentTargetCreate.model_validate(payload)

    assert _errors(excinfo) == [_rule_error(_COMPOSE_FILE_REQUIRED_RULE)]


def test_a_systemd_target_that_carries_a_compose_file_is_refused() -> None:
    with pytest.raises(ValidationError) as excinfo:
        DeploymentTargetCreate.model_validate(
            _target_payload(compose_file="/srv/app/docker-compose.yml")
        )

    assert _errors(excinfo) == [_rule_error(_COMPOSE_FILE_REFUSED_RULE)]


def test_the_repo_path_is_judged_before_the_restart_path_rule() -> None:
    """The field order the module documents: a bad checkout path fails as the allowlist's error."""
    with pytest.raises(AppError) as excinfo:
        DeploymentTargetCreate.model_validate(
            _compose_payload(repo_path="srv/app", compose_file=None)
        )

    assert excinfo.value.message == _REPO_PATH_RULE


def test_target_create_accepts_both_service_kinds() -> None:
    systemd = DeploymentTargetCreate.model_validate(_target_payload())
    compose = DeploymentTargetCreate.model_validate(_compose_payload())

    assert systemd.service_kind == "systemd"
    assert compose.service_kind == "compose"


@pytest.mark.parametrize("service_kind", ["", "SYSTEMD", "docker", "systemd ", "compose "])
def test_target_create_refuses_a_service_kind_outside_the_vocabulary(service_kind: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        DeploymentTargetCreate.model_validate(_target_payload(service_kind=service_kind))

    assert _locations(excinfo) == [("literal_error", ("service_kind",))]


@pytest.mark.parametrize(
    "service_name",
    [
        pytest.param("a", id="one-character"),
        pytest.param("nginx.service", id="typical-unit"),
        pytest.param("getty@tty1.service", id="template-unit"),
        pytest.param("my_unit:1", id="underscore-and-colon"),
        pytest.param("a" * 255, id="unit-at-the-length-bound"),
    ],
)
def test_a_systemd_target_accepts_a_unit_name_of_the_published_alphabet(
    service_name: str,
) -> None:
    target = DeploymentTargetCreate.model_validate(_target_payload(service_name=service_name))

    assert target.service_name == service_name


@pytest.mark.parametrize(
    "service_name",
    [
        pytest.param("nginx service", id="space"),
        pytest.param("nginx;rm", id="semicolon"),
        pytest.param("nginx/unit", id="slash"),
        pytest.param("nginx|unit", id="pipe"),
        pytest.param("nginx.service\u00e9", id="non-ascii"),
    ],
)
def test_a_systemd_target_refuses_a_service_name_outside_the_unit_alphabet(
    service_name: str,
) -> None:
    with pytest.raises(AppError) as excinfo:
        DeploymentTargetCreate.model_validate(_target_payload(service_name=service_name))

    assert excinfo.value.code is ErrorCode.validation_error
    assert excinfo.value.status_code == 400
    assert excinfo.value.message == _UNIT_NAME_RULE
    assert service_name not in excinfo.value.message


def test_a_compose_service_name_is_not_held_to_the_unit_name_alphabet() -> None:
    """Only the systemd path calls ``validate_unit_name``; a compose service is one argv word."""
    target = DeploymentTargetCreate.model_validate(_compose_payload(service_name="web;edge"))

    assert target.service_name == "web;edge"


@pytest.mark.parametrize(
    ("field", "value", "error_type"),
    [
        pytest.param("remote", "", "string_too_short", id="remote-empty"),
        pytest.param("remote", "o" * 256, "string_too_long", id="remote-256"),
        pytest.param("branch", "", "string_too_short", id="branch-empty"),
        pytest.param("branch", "b" * 256, "string_too_long", id="branch-256"),
        pytest.param("service_name", "", "string_too_short", id="service-name-empty"),
        pytest.param("service_name", "a" * 256, "string_too_long", id="service-name-256"),
    ],
)
def test_target_create_bounds_its_name_fields(field: str, value: str, error_type: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        DeploymentTargetCreate.model_validate(_target_payload(**{field: value}))

    assert _locations(excinfo) == [(error_type, (field,))]


def test_target_create_accepts_its_name_fields_at_their_upper_bound() -> None:
    target = DeploymentTargetCreate.model_validate(
        _target_payload(remote="o" * 255, branch="b" * 255, service_name="a" * 255)
    )

    assert target.remote == "o" * 255
    assert target.branch == "b" * 255
    assert target.service_name == "a" * 255


def test_a_compose_target_still_requires_a_non_empty_service_name() -> None:
    with pytest.raises(ValidationError) as excinfo:
        DeploymentTargetCreate.model_validate(_compose_payload(service_name=""))

    assert _locations(excinfo) == [("string_too_short", ("service_name",))]


@pytest.mark.parametrize("field", ["repo_path", "service_name"])
def test_target_create_requires_its_identifying_fields(field: str) -> None:
    payload = _target_payload()
    del payload[field]

    with pytest.raises(ValidationError) as excinfo:
        DeploymentTargetCreate.model_validate(payload)

    assert _locations(excinfo) == [("missing", (field,))]


@pytest.mark.parametrize("extra_field", ["host_id", "command", "restart_argv"])
def test_target_create_refuses_a_member_it_does_not_declare(extra_field: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        DeploymentTargetCreate.model_validate(_target_payload(**{extra_field: "x"}))

    assert _locations(excinfo) == [("extra_forbidden", (extra_field,))]


# ----------------------------------------------------------------------- deployment target read


def test_a_minimal_target_row_carries_no_compose_file() -> None:
    payload = _target_row()
    del payload["compose_file"]

    row = DeploymentTargetRead.model_validate(payload)

    assert row.compose_file is None
    assert row.model_dump() == _target_row()


def test_a_compose_target_row_round_trips() -> None:
    payload = _target_row(
        service_kind="compose",
        service_name="web",
        compose_file="/srv/app/docker-compose.yml",
    )

    row = DeploymentTargetRead.model_validate(payload)

    assert row.model_dump() == payload
    assert row.compose_file == "/srv/app/docker-compose.yml"


@pytest.mark.parametrize("service_kind", ["", "COMPOSE", "docker"])
def test_target_read_refuses_a_service_kind_outside_the_vocabulary(service_kind: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        DeploymentTargetRead.model_validate(_target_row(service_kind=service_kind))

    assert _locations(excinfo) == [("literal_error", ("service_kind",))]


@pytest.mark.parametrize(
    "field", ["id", "repo_path", "remote", "branch", "service_kind", "service_name"]
)
def test_target_read_requires_every_identifying_field(field: str) -> None:
    payload = _target_row()
    del payload[field]

    with pytest.raises(ValidationError) as excinfo:
        DeploymentTargetRead.model_validate(payload)

    assert _locations(excinfo) == [("missing", (field,))]


def test_target_read_refuses_a_member_it_does_not_declare() -> None:
    with pytest.raises(ValidationError) as excinfo:
        DeploymentTargetRead.model_validate(_target_row(host_id=HOST_ID))

    assert _locations(excinfo) == [("extra_forbidden", ("host_id",))]


def test_target_read_validates_an_orm_row_and_drops_the_columns_it_does_not_declare() -> None:
    row_object = SimpleNamespace(**_target_row(host_id=HOST_ID))

    row = DeploymentTargetRead.model_validate(row_object)

    assert row.model_dump() == _target_row()


def test_the_target_create_response_nests_the_target_under_its_one_key() -> None:
    """``POST /hosts/{id}/deployment-targets`` answers ``{target}`` (plan 0.7.3 line 796).

    The wrapper is the one key the published shape names, holds the same
    :class:`DeploymentTargetRead` the list route returns, and refuses any other member.
    """
    response = DeploymentTargetResponse(target=DeploymentTargetRead.model_validate(_target_row()))

    assert response.model_dump() == {"target": _target_row()}
    with pytest.raises(ValidationError) as excinfo:
        DeploymentTargetResponse.model_validate({"target": _target_row(), "host_id": HOST_ID})

    assert _locations(excinfo) == [("extra_forbidden", ("host_id",))]


# --------------------------------------------------------------------------- deploy requests


def test_a_minimal_deploy_request_carries_no_ref() -> None:
    request = DeploymentCreate.model_validate(_deploy_create_payload())

    assert request.ref is None
    assert request.model_dump() == {
        "host_id": HOST_ID,
        "target_id": 7,
        "ref": None,
        "request_id": REQUEST_ULID,
    }


@pytest.mark.parametrize(
    "ref",
    [
        pytest.param("main", id="branch"),
        pytest.param("release/1.2", id="branch-with-slash"),
        pytest.param("feature-x_y.z", id="branch-punctuation"),
        pytest.param("g" * 255, id="branch-at-the-length-bound"),
        pytest.param(SHA_A, id="resolved-sha"),
    ],
)
def test_deploy_create_accepts_a_resolved_sha_or_a_branch_name(ref: str) -> None:
    request = DeploymentCreate.model_validate(_deploy_create_payload(ref=ref))

    assert request.ref == ref


@pytest.mark.parametrize(
    "ref",
    [
        pytest.param("", id="empty"),
        pytest.param("main; rm -rf /", id="shell-metacharacters"),
        pytest.param("main$HOME", id="dollar"),
        pytest.param("`main`", id="backtick"),
        pytest.param("main branch", id="whitespace"),
        pytest.param("main\n", id="trailing-newline"),
        pytest.param("main\x00", id="nul-byte"),
        pytest.param("-main", id="leading-option"),
        pytest.param("/main", id="leading-slash"),
        pytest.param("main/", id="trailing-slash"),
        pytest.param("main.lock", id="lock-suffix"),
        pytest.param("release..1", id="double-dot"),
        pytest.param("release//1", id="double-slash"),
        pytest.param("a" * 39, id="short-sha-attempt"),
        pytest.param("a" * 41, id="long-sha-attempt"),
        pytest.param("g" * 256, id="branch-over-the-length-bound"),
    ],
)
def test_deploy_create_refuses_a_ref_the_allowlist_would_not_send_to_git(ref: str) -> None:
    with pytest.raises(AppError) as excinfo:
        DeploymentCreate.model_validate(_deploy_create_payload(ref=ref))

    assert excinfo.value.code is ErrorCode.validation_error
    assert excinfo.value.status_code == 400
    assert excinfo.value.message == _REVISION_RULE


def test_a_refused_ref_never_echoes_the_rejected_text() -> None:
    with pytest.raises(AppError) as excinfo:
        DeploymentCreate.model_validate(_deploy_create_payload(ref="main;echo hunter2"))

    assert excinfo.value.message == _REVISION_RULE
    assert "hunter2" not in excinfo.value.message


@pytest.mark.parametrize(
    ("request_id", "expected"),
    [
        pytest.param(REQUEST_ULID, REQUEST_ULID, id="ulid"),
        pytest.param(REQUEST_UUID4, REQUEST_UUID4, id="uuid-v4"),
        pytest.param(REQUEST_UUID4.upper(), REQUEST_UUID4, id="uuid-v4-upper-canonicalised"),
    ],
)
def test_deploy_create_accepts_a_ulid_or_a_uuid_v4_request_id(
    request_id: str, expected: str
) -> None:
    request = DeploymentCreate.model_validate(_deploy_create_payload(request_id=request_id))

    assert request.request_id == expected


@pytest.mark.parametrize(
    "request_id",
    [
        pytest.param("not-a-request-id", id="free-form"),
        pytest.param(REQUEST_ULID.lower(), id="lower-case-ulid"),
        pytest.param("01ARZ3NDEKTSV4RRFFQ69G5FA", id="ulid-of-twenty-five-characters"),
        pytest.param("01ARZ3NDEKTSV4RRFFQ69G5FAV1", id="ulid-of-twenty-seven-characters"),
        pytest.param("01ARZ3NDEKTSV4RRFFQ69G5FAI", id="ulid-character-outside-the-alphabet"),
        pytest.param("550e8400-e29b-11d4-a716-446655440000", id="uuid-v1"),
        pytest.param("550e8400-e29b-41d4-7716-446655440000", id="uuid-with-another-variant"),
        pytest.param("00000000-0000-0000-0000-000000000000", id="nil-uuid"),
        pytest.param("550e8400e29b41d4a716446655440000", id="uuid-without-hyphens"),
        pytest.param("rollback:12", id="derived-key-shape"),
    ],
)
def test_deploy_create_refuses_a_request_id_of_another_shape(request_id: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        DeploymentCreate.model_validate(_deploy_create_payload(request_id=request_id))

    assert _errors(excinfo) == [
        ("value_error", ("request_id",), f"Value error, {_REQUEST_ID_RULE}")
    ]


@pytest.mark.parametrize(
    ("request_id", "error_type"),
    [
        pytest.param("", "string_too_short", id="empty"),
        pytest.param("x" * 65, "string_too_long", id="sixty-five-characters"),
    ],
)
def test_deploy_create_bounds_the_request_id_length(request_id: str, error_type: str) -> None:
    """The declared bounds are judged before the idempotency rule runs."""
    with pytest.raises(ValidationError) as excinfo:
        DeploymentCreate.model_validate(_deploy_create_payload(request_id=request_id))

    assert _locations(excinfo) == [(error_type, ("request_id",))]


@pytest.mark.parametrize(
    "host_id",
    [
        pytest.param("", id="empty"),
        pytest.param("01ARZ3NDEKTSV4RRFFQ69G5FA", id="twenty-five-characters"),
        pytest.param(REQUEST_ULID.lower(), id="lower-case"),
        pytest.param("01ARZ3NDEKTSV4RRFFQ69G5FAV1", id="twenty-seven-characters"),
        pytest.param("01ARZ3NDEKTSV4RRFFQ69G5FAI", id="character-outside-the-alphabet"),
    ],
)
def test_deploy_create_refuses_a_host_id_that_is_not_a_ulid(host_id: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        DeploymentCreate.model_validate(_deploy_create_payload(host_id=host_id))

    assert _locations(excinfo) == [("string_pattern_mismatch", ("host_id",))]


def test_deploy_create_refuses_a_target_id_that_is_not_an_integer() -> None:
    with pytest.raises(ValidationError) as excinfo:
        DeploymentCreate.model_validate(_deploy_create_payload(target_id="seven"))

    assert _locations(excinfo) == [("int_parsing", ("target_id",))]


@pytest.mark.parametrize(
    ("target_id", "error_type"),
    [
        pytest.param(0, "greater_than_equal", id="zero"),
        pytest.param(-1, "greater_than_equal", id="negative"),
        pytest.param(2**63, "less_than_equal", id="one-past-the-bigint-maximum"),
        pytest.param(2**63 + 1, "less_than_equal", id="well-past-the-bigint-maximum"),
    ],
)
def test_deploy_create_bounds_the_target_id_to_the_signed_64_bit_range(
    target_id: int, error_type: str
) -> None:
    """``deployment_targets.id`` is a signed 64-bit identity: nothing else can name a row.

    A value outside the range is refused at the contract, so it cannot reach the
    ``session.get`` bind and fail there with a driver error. An id at or below zero
    names no row an identity column assigned; one past ``2**63 - 1`` does not fit the
    column at all.
    """
    with pytest.raises(ValidationError) as excinfo:
        DeploymentCreate.model_validate(_deploy_create_payload(target_id=target_id))

    assert _locations(excinfo) == [(error_type, ("target_id",))]


@pytest.mark.parametrize(
    "target_id",
    [
        pytest.param(1, id="minimum"),
        pytest.param(2**63 - 1, id="maximum"),
    ],
)
def test_deploy_create_accepts_a_target_id_inside_the_signed_64_bit_range(
    target_id: int,
) -> None:
    """Both ends of the bound are inclusive: the contract leaves row existence to the route."""
    request = DeploymentCreate.model_validate(_deploy_create_payload(target_id=target_id))

    assert request.target_id == target_id


@pytest.mark.parametrize("field", ["host_id", "target_id", "request_id"])
def test_deploy_create_requires_every_mandatory_field(field: str) -> None:
    payload = _deploy_create_payload()
    del payload[field]

    with pytest.raises(ValidationError) as excinfo:
        DeploymentCreate.model_validate(payload)

    assert _locations(excinfo) == [("missing", (field,))]


@pytest.mark.parametrize("extra_field", ["command", "repo_path", "from_sha", "target"])
def test_deploy_create_refuses_a_member_it_does_not_declare(extra_field: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        DeploymentCreate.model_validate(_deploy_create_payload(**{extra_field: "x"}))

    assert _locations(excinfo) == [("extra_forbidden", (extra_field,))]


# --------------------------------------------------------------------------- deployment read


def test_a_running_deployment_row_leaves_what_is_not_yet_known_null() -> None:
    row = DeploymentRead.model_validate(
        {
            "id": 12,
            "host_id": HOST_ID,
            "target_id": 7,
            "requested_by": None,
            "kind": "deploy",
            "status": "running",
            "started_at": NOW,
        }
    )

    assert row.from_sha is None
    assert row.to_sha is None
    assert row.finished_at is None
    assert row.output_excerpt is None
    assert row.model_dump()["status"] == "running"


def test_a_finished_rollback_row_round_trips_and_normalises_its_timestamps_to_utc() -> None:
    row = DeploymentRead.model_validate(
        _deployment_row(
            kind="rollback",
            from_sha=SHA_B,
            to_sha=SHA_A,
            started_at=datetime(2026, 3, 1, 12, 0, tzinfo=PLUS_TWO),
            finished_at=datetime(2026, 3, 1, 12, 2, 5, tzinfo=PLUS_TWO),
            output_excerpt="+ restarted fleetview-web.service",
        )
    )

    assert row.started_at == NOW
    assert row.finished_at == LATER
    assert row.started_at.tzinfo is UTC
    assert row.finished_at is not None
    assert row.finished_at.tzinfo is UTC
    assert row.model_dump() == _deployment_row(
        kind="rollback",
        from_sha=SHA_B,
        to_sha=SHA_A,
        output_excerpt="+ restarted fleetview-web.service",
    )


def test_an_iso_timestamp_string_is_parsed_and_normalised_to_utc() -> None:
    row = DeploymentRead.model_validate(
        _deployment_row(
            started_at="2026-03-01T12:00:00+02:00",
            finished_at="2026-03-01T10:02:05Z",
        )
    )

    assert row.started_at == NOW
    assert row.finished_at == LATER
    assert '"started_at":"2026-03-01T10:00:00Z"' in row.model_dump_json()


@pytest.mark.parametrize(
    ("field", "value"),
    [
        pytest.param("from_sha", None, id="from-sha-null"),
        pytest.param("to_sha", None, id="to-sha-null"),
        pytest.param("from_sha", SHA_A, id="from-sha-resolved"),
        pytest.param("to_sha", SHA_B, id="to-sha-resolved"),
    ],
)
def test_deployment_read_accepts_a_resolved_sha_or_null(field: str, value: object) -> None:
    row = DeploymentRead.model_validate(_deployment_row(**{field: value}))

    assert getattr(row, field) == value
    assert row.model_dump()[field] == value


@pytest.mark.parametrize(
    ("field", "value"),
    [
        pytest.param("from_sha", "", id="empty"),
        pytest.param("to_sha", SHA_B.upper(), id="upper-case-hex"),
        pytest.param("from_sha", SHA_A[:39], id="thirty-nine-characters"),
        pytest.param("to_sha", SHA_B + "0", id="forty-one-characters"),
        pytest.param("from_sha", "g" * 40, id="character-outside-the-hex-alphabet"),
        pytest.param("to_sha", SHA_B + "\n", id="trailing-newline"),
    ],
)
def test_deployment_read_refuses_a_malformed_sha(field: str, value: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        DeploymentRead.model_validate(_deployment_row(**{field: value}))

    assert _errors(excinfo) == [("value_error", (field,), f"Value error, {_SHA_RULE}")]


@pytest.mark.parametrize("status", ["running", "succeeded", "failed"])
def test_deployment_read_accepts_every_status_of_the_closed_set(status: str) -> None:
    assert DeploymentRead.model_validate(_deployment_row(status=status)).status == status


@pytest.mark.parametrize("status", ["", "RUNNING", "pending", "done", "success"])
def test_deployment_read_refuses_a_status_outside_the_closed_set(status: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        DeploymentRead.model_validate(_deployment_row(status=status))

    assert _locations(excinfo) == [("literal_error", ("status",))]


@pytest.mark.parametrize("kind", ["deploy", "rollback"])
def test_deployment_read_accepts_both_kinds(kind: str) -> None:
    assert DeploymentRead.model_validate(_deployment_row(kind=kind)).kind == kind


@pytest.mark.parametrize("kind", ["", "DEPLOY", "rollback_deploy", "redeploy"])
def test_deployment_read_refuses_a_kind_outside_the_vocabulary(kind: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        DeploymentRead.model_validate(_deployment_row(kind=kind))

    assert _locations(excinfo) == [("literal_error", ("kind",))]


def test_requested_by_is_null_once_the_requesting_user_is_deleted() -> None:
    row = DeploymentRead.model_validate(_deployment_row(requested_by=None))

    assert row.requested_by is None
    assert row.model_dump()["requested_by"] is None


@pytest.mark.parametrize("field", ["started_at", "finished_at"])
def test_deployment_read_refuses_a_naive_timestamp(field: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        DeploymentRead.model_validate(_deployment_row(**{field: datetime(2026, 3, 1, 10, 0)}))

    assert _errors(excinfo) == [("value_error", (field,), f"Value error, {_NAIVE_DATETIME_RULE}")]


@pytest.mark.parametrize(
    "excerpt",
    [
        pytest.param(None, id="absent"),
        pytest.param("", id="empty"),
        pytest.param("x" * MAX_OUTPUT_EXCERPT_LENGTH, id="at-the-ceiling"),
    ],
)
def test_deployment_read_accepts_an_excerpt_up_to_its_ceiling(excerpt: str | None) -> None:
    row = DeploymentRead.model_validate(_deployment_row(output_excerpt=excerpt))

    assert row.output_excerpt == excerpt
    assert row.model_dump()["output_excerpt"] == excerpt


def test_deployment_read_refuses_an_excerpt_over_its_ceiling() -> None:
    with pytest.raises(ValidationError) as excinfo:
        DeploymentRead.model_validate(
            _deployment_row(output_excerpt="x" * (MAX_OUTPUT_EXCERPT_LENGTH + 1))
        )

    assert _locations(excinfo) == [("string_too_long", ("output_excerpt",))]


@pytest.mark.parametrize(
    "field", ["id", "host_id", "target_id", "requested_by", "kind", "status", "started_at"]
)
def test_deployment_read_requires_every_declared_field(field: str) -> None:
    payload = _deployment_row()
    del payload[field]

    with pytest.raises(ValidationError) as excinfo:
        DeploymentRead.model_validate(payload)

    assert _locations(excinfo) == [("missing", (field,))]


@pytest.mark.parametrize("extra_field", ["request_id", "run_key", "command"])
def test_deployment_read_refuses_a_member_it_does_not_declare(extra_field: str) -> None:
    """No request id is stored on the deployments row: idempotency lives in ``job_runs``."""
    with pytest.raises(ValidationError) as excinfo:
        DeploymentRead.model_validate(_deployment_row(**{extra_field: "x"}))

    assert _locations(excinfo) == [("extra_forbidden", (extra_field,))]


def test_deployment_read_validates_an_orm_row_and_drops_the_columns_it_does_not_declare() -> None:
    row_object = SimpleNamespace(**_deployment_row(extra_column="ignored"))

    row = DeploymentRead.model_validate(row_object)

    assert row.model_dump() == _deployment_row()


# ------------------------------------------------------------------------- deploy acceptance


def test_deployment_accepted_carries_the_new_id_and_its_status() -> None:
    accepted = DeploymentAccepted(deployment_id=12, status="running")

    assert accepted.model_dump() == {"deployment_id": 12, "status": "running"}


@pytest.mark.parametrize("status", ["running", "succeeded", "failed"])
def test_deployment_accepted_accepts_every_status_of_the_closed_set(status: str) -> None:
    assert DeploymentAccepted(deployment_id=12, status=status).status == status


@pytest.mark.parametrize("status", ["", "PENDING", "pending", "done"])
def test_deployment_accepted_refuses_a_status_outside_the_closed_set(status: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        DeploymentAccepted.model_validate({"deployment_id": 12, "status": status})

    assert _locations(excinfo) == [("literal_error", ("status",))]


@pytest.mark.parametrize("field", ["deployment_id", "status"])
def test_deployment_accepted_requires_both_members(field: str) -> None:
    payload: dict[str, object] = {"deployment_id": 12, "status": "running"}
    del payload[field]

    with pytest.raises(ValidationError) as excinfo:
        DeploymentAccepted.model_validate(payload)

    assert _locations(excinfo) == [("missing", (field,))]


def test_deployment_accepted_refuses_a_member_it_does_not_declare() -> None:
    with pytest.raises(ValidationError) as excinfo:
        DeploymentAccepted.model_validate(
            {"deployment_id": 12, "status": "running", "request_id": REQUEST_ULID}
        )

    assert _locations(excinfo) == [("extra_forbidden", ("request_id",))]


# ------------------------------------------------------------------------------- rollback


def test_a_bodyless_rollback_request_leaves_the_key_to_the_handler() -> None:
    request = RollbackRequest()

    assert request.request_id is None
    assert request.model_dump() == {"request_id": None}


def test_an_empty_rollback_body_validates() -> None:
    assert RollbackRequest.model_validate({}).request_id is None


def test_an_explicitly_null_rollback_key_leaves_the_key_to_the_handler() -> None:
    assert RollbackRequest.model_validate({"request_id": None}).request_id is None


@pytest.mark.parametrize(
    ("request_id", "expected"),
    [
        pytest.param(REQUEST_ULID, REQUEST_ULID, id="ulid"),
        pytest.param(REQUEST_UUID4, REQUEST_UUID4, id="uuid-v4"),
        pytest.param(REQUEST_UUID4.upper(), REQUEST_UUID4, id="uuid-v4-upper-canonicalised"),
    ],
)
def test_rollback_request_accepts_and_canonicalises_a_supplied_key(
    request_id: str, expected: str
) -> None:
    request = RollbackRequest.model_validate({"request_id": request_id})

    assert request.request_id == expected


@pytest.mark.parametrize(
    "request_id",
    [
        pytest.param("not-a-request-id", id="free-form"),
        pytest.param("rollback:12", id="derived-key-shape"),
        pytest.param(REQUEST_ULID.lower(), id="lower-case-ulid"),
        pytest.param("550e8400-e29b-11d4-a716-446655440000", id="uuid-v1"),
        pytest.param("550e8400-e29b-41d4-7716-446655440000", id="uuid-with-another-variant"),
    ],
)
def test_rollback_request_refuses_a_supplied_key_of_another_shape(request_id: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        RollbackRequest.model_validate({"request_id": request_id})

    assert _errors(excinfo) == [
        ("value_error", ("request_id",), f"Value error, {_REQUEST_ID_RULE}")
    ]


@pytest.mark.parametrize(
    ("request_id", "error_type"),
    [
        pytest.param("", "string_too_short", id="empty"),
        pytest.param("x" * 65, "string_too_long", id="sixty-five-characters"),
    ],
)
def test_rollback_request_bounds_a_supplied_key(request_id: str, error_type: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        RollbackRequest.model_validate({"request_id": request_id})

    assert _locations(excinfo) == [(error_type, ("request_id",))]


def test_rollback_request_refuses_a_member_it_does_not_declare() -> None:
    with pytest.raises(ValidationError) as excinfo:
        RollbackRequest.model_validate({"request_id": None, "deployment_id": 12})

    assert _locations(excinfo) == [("extra_forbidden", ("deployment_id",))]


def test_rollback_response_carries_only_the_new_deployment_id() -> None:
    response = RollbackResponse(deployment_id=13)

    assert response.model_dump() == {"deployment_id": 13}


def test_rollback_response_requires_the_new_deployment_id() -> None:
    with pytest.raises(ValidationError) as excinfo:
        RollbackResponse.model_validate({})

    assert _locations(excinfo) == [("missing", ("deployment_id",))]


def test_rollback_response_refuses_a_member_it_does_not_declare() -> None:
    with pytest.raises(ValidationError) as excinfo:
        RollbackResponse.model_validate({"deployment_id": 13, "status": "succeeded"})

    assert _locations(excinfo) == [("extra_forbidden", ("status",))]


# -------------------------------------------------------------------------- stream frames


def test_an_output_frame_carries_the_line_and_the_stream_it_came_from() -> None:
    frame = DeploymentStreamFrame.model_validate(
        {
            "type": "output",
            "line": "+ go build ./...",
            "stream": "stdout",
            "status": None,
            "to_sha": None,
        }
    )

    assert frame.model_dump() == {
        "type": "output",
        "line": "+ go build ./...",
        "status": None,
        "stream": "stdout",
        "to_sha": None,
    }


@pytest.mark.parametrize("stream", ["stdout", "stderr"])
def test_an_output_frame_accepts_either_stream(stream: str) -> None:
    frame = DeploymentStreamFrame.model_validate({"type": "output", "line": "x", "stream": stream})

    assert frame.stream == stream


def test_a_status_frame_carries_the_lifecycle_status_and_the_resolved_sha() -> None:
    frame = DeploymentStreamFrame.model_validate(
        {
            "type": "status",
            "status": "succeeded",
            "to_sha": SHA_A,
            "line": None,
            "stream": None,
        }
    )

    assert frame.status == "succeeded"
    assert frame.to_sha == SHA_A
    assert frame.line is None
    assert frame.stream is None


@pytest.mark.parametrize("status", ["running", "succeeded", "failed"])
def test_a_status_frame_accepts_every_status_of_the_closed_set(status: str) -> None:
    assert (
        DeploymentStreamFrame.model_validate({"type": "status", "status": status}).status == status
    )


def test_a_minimal_frame_leaves_every_optional_member_null() -> None:
    frame = DeploymentStreamFrame.model_validate({"type": "status"})

    assert frame.model_dump() == {
        "type": "status",
        "line": None,
        "status": None,
        "stream": None,
        "to_sha": None,
    }


@pytest.mark.parametrize("frame_type", ["", "OUTPUT", "log", "progress", "heartbeat"])
def test_a_frame_refuses_a_type_outside_the_vocabulary(frame_type: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        DeploymentStreamFrame.model_validate({"type": frame_type})

    assert _locations(excinfo) == [("literal_error", ("type",))]


@pytest.mark.parametrize("stream", ["", "STDOUT", "both", "output"])
def test_a_frame_refuses_a_stream_outside_the_vocabulary(stream: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        DeploymentStreamFrame.model_validate({"type": "output", "stream": stream})

    assert _locations(excinfo) == [("literal_error", ("stream",))]


@pytest.mark.parametrize("status", ["", "RUNNING", "pending", "done"])
def test_a_frame_refuses_a_status_outside_the_closed_set(status: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        DeploymentStreamFrame.model_validate({"type": "status", "status": status})

    assert _locations(excinfo) == [("literal_error", ("status",))]


@pytest.mark.parametrize(
    ("frame_type", "to_sha"),
    [
        pytest.param("status", None, id="status-frame-absent"),
        pytest.param("status", SHA_A, id="status-frame-resolved"),
        pytest.param("output", None, id="output-frame-absent"),
        pytest.param("output", SHA_A, id="output-frame-resolved"),
    ],
)
def test_a_frame_accepts_a_resolved_sha_or_null(frame_type: str, to_sha: str | None) -> None:
    frame = DeploymentStreamFrame.model_validate({"type": frame_type, "to_sha": to_sha})

    assert frame.to_sha == to_sha


@pytest.mark.parametrize(
    ("frame_type", "to_sha"),
    [
        pytest.param("status", "", id="empty"),
        pytest.param("status", SHA_A.upper(), id="upper-case-hex"),
        pytest.param("status", SHA_A[:39], id="thirty-nine-characters"),
        pytest.param("status", SHA_A + "0", id="forty-one-characters"),
        pytest.param("output", "not-a-sha", id="output-frame-malformed"),
    ],
)
def test_a_frame_refuses_a_malformed_to_sha_on_either_frame_kind(
    frame_type: str, to_sha: str
) -> None:
    """``to_sha`` is validated on the field, so the rule holds on either frame kind."""
    with pytest.raises(ValidationError) as excinfo:
        DeploymentStreamFrame.model_validate({"type": frame_type, "to_sha": to_sha})

    assert _errors(excinfo) == [("value_error", ("to_sha",), f"Value error, {_SHA_RULE}")]


def test_a_frame_requires_its_type() -> None:
    with pytest.raises(ValidationError) as excinfo:
        DeploymentStreamFrame.model_validate({"status": "running"})

    assert _locations(excinfo) == [("missing", ("type",))]


def test_a_frame_line_must_be_a_string() -> None:
    with pytest.raises(ValidationError) as excinfo:
        DeploymentStreamFrame.model_validate({"type": "output", "line": 5})

    assert _locations(excinfo) == [("string_type", ("line",))]


@pytest.mark.parametrize("extra_field", ["seq", "ts", "timestamp", "deployment_id"])
def test_a_frame_refuses_a_member_it_does_not_declare(extra_field: str) -> None:
    """The frame declares no sequence or timestamp member; the stream envelope's are elsewhere."""
    with pytest.raises(ValidationError) as excinfo:
        DeploymentStreamFrame.model_validate({"type": "status", extra_field: 1})

    assert _locations(excinfo) == [("extra_forbidden", (extra_field,))]
