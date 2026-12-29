"""Unit tests for the container, lifecycle-action and image-pull contracts in
``app.schemas.containers``.

The module is the declared wire shape of the four container endpoints (plan 0.7.3):
``ContainerRead`` is one container of a host's live inventory, ``ContainerActionRequest``
is restricted to the three verbs a lifecycle action may name — ``start``, ``stop`` and
``restart`` — because creating, exec-ing into, pausing and removing a container are out
of scope (plan 0.9.2) and the agent compiles in no daemon path to them (plan 0.4.3),
``ImagePullRequest`` carries the image reference to the pull service, which is the one
gate against plan 0.4.3's grammar and records a refused reference ``denied``, and
``ContainerLogFrame`` and ``ImagePullFrame`` are the two streamed frame shapes.

Three properties are pinned here because a later change could quietly reverse them. Every
model is closed (``extra="forbid"``), so a member the contract does not declare is refused
instead of dropped. ``ContainerRead`` judges none of the daemon's own values: its id,
``state`` and ``status`` are plain strings, because Docker's state set grows with the
daemon and the allowlist's container-id check guards an id an operator *sends* — the
router applies it to the ``{cid}`` path parameter — not one a daemon answers, which
checking here would only turn into a 500. And ``ImagePullRequest`` judges neither the
reference's grammar nor its length: the refusal that must leave a ``denied`` row in
``host_actions`` belongs to ``app.services.actions.pull_image``, which a model-level
validator would pre-empt, so the rule is published as a JSON-schema annotation held equal
to the allowlist's own pattern and bound.
"""

from __future__ import annotations

import json
from types import SimpleNamespace
from typing import Any

import pytest
from pydantic import BaseModel, ValidationError

from app.schemas import containers
from app.schemas.containers import (
    ContainerActionRequest,
    ContainerActionResponse,
    ContainerLogFrame,
    ContainerPort,
    ContainerRead,
    ImagePullFrame,
    ImagePullRequest,
)
from app.security import allowlist as security_allowlist

_DIGEST = "sha256:" + "a" * 64
# Pydantic's own refusal wording, repeated often enough to name once.
_STR_TYPE = "Input should be a valid string"
_EXTRA_FORBIDDEN = "Extra inputs are not permitted"

Expected = tuple[str, tuple[Any, ...], str]


def _errors(excinfo: pytest.ExceptionInfo[ValidationError]) -> list[Expected]:
    """Return ``(type, location, message)`` for every error pydantic reported."""
    return [(error["type"], error["loc"], error["msg"]) for error in excinfo.value.errors()]


def _container_payload(**overrides: object) -> dict[str, object]:
    """A minimal valid ``ContainerRead`` payload."""
    payload: dict[str, object] = {
        "id": "3f4a1b2c3d4e",
        "name": "web-1",
        "image": "nginx:1.23",
        "state": "running",
        "status": "Up 3 hours",
    }
    payload.update(overrides)
    return payload


# --------------------------------------------------------------------------- ContainerRead


def test_container_read_round_trips_a_minimal_inventory_entry() -> None:
    payload = _container_payload()

    row = ContainerRead.model_validate(payload)

    expected = {**payload, "ports": [], "labels": {}}
    assert row.model_dump() == expected
    assert json.loads(row.model_dump_json()) == expected


def test_container_read_accepts_the_agent_empty_collections() -> None:
    """A container with none is marshalled as ``[]`` and ``{}`` by the agent."""
    row = ContainerRead.model_validate({**_container_payload(), "ports": [], "labels": {}})

    assert (row.ports, row.labels) == ([], {})


@pytest.mark.parametrize(
    "state",
    [
        "created",
        "running",
        "paused",
        "restarting",
        "removing",
        "exited",
        "dead",
        "a-state-a-newer-daemon-introduces",
    ],
)
def test_container_read_accepts_any_daemon_state_and_status(state: str) -> None:
    """``state`` stays a ``str``: a state a newer daemon introduces must still render."""
    row = ContainerRead.model_validate(_container_payload(state=state, status="Exited (0) 5m ago"))

    assert (row.state, row.status) == (state, "Exited (0) 5m ago")


@pytest.mark.parametrize(
    "container_id",
    ["3f4a1b2c3d4e", "3f4a1b2c3d4e" + "0" * 52, "web-1", "3F4A1B2C3D4E", ""],
)
def test_container_read_accepts_the_daemon_id_whatever_its_shape(container_id: str) -> None:
    """The allowlist guards an id an operator sends; the daemon's answer is never a 500."""
    row = ContainerRead.model_validate(_container_payload(id=container_id))

    assert row.id == container_id


def test_container_read_validates_ports_into_the_declared_port_shape() -> None:
    ports = [
        {"private_port": 80, "public_port": 8080, "type": "tcp", "ip": "127.0.0.1"},
        {"private_port": 443, "type": "tcp"},
    ]
    labels = {"fleetview.host": "sim-a", "com.docker.compose.project": "demo"}

    row = ContainerRead.model_validate(_container_payload(ports=ports, labels=labels))

    assert row.ports == [
        ContainerPort(private_port=80, public_port=8080, type="tcp", ip="127.0.0.1"),
        ContainerPort(private_port=443, type="tcp"),
    ]
    assert row.labels == labels
    assert json.loads(row.model_dump_json())["ports"] == [
        {"private_port": 80, "public_port": 8080, "type": "tcp", "ip": "127.0.0.1"},
        {"private_port": 443, "public_port": None, "type": "tcp", "ip": None},
    ]


def test_container_read_does_not_accept_the_go_field_names_for_a_port() -> None:
    """The agent's ``docker.Port`` marshals under these four keys and no other.

    The backend used to forward the daemon's object verbatim, so a Go field name
    reaching the wire was stored as-is and the dashboard's port list rendered
    empty; the declared shape refuses it instead.
    """
    with pytest.raises(ValidationError) as excinfo:
        ContainerRead.model_validate(
            _container_payload(
                ports=[{"PrivatePort": 80, "PublicPort": 8080, "Type": "tcp", "IP": "127.0.0.1"}]
            )
        )

    errors = {(error["type"], error["loc"]) for error in excinfo.value.errors()}
    assert ("missing", ("ports", 0, "private_port")) in errors
    assert ("missing", ("ports", 0, "type")) in errors
    assert ("extra_forbidden", ("ports", 0, "PrivatePort")) in errors


def test_container_read_default_ports_and_labels_are_not_shared_between_instances() -> None:
    first = ContainerRead.model_validate(_container_payload())
    second = ContainerRead.model_validate(_container_payload())

    first.ports.append(ContainerPort(private_port=80, type="tcp"))
    first.labels["env"] = "prod"

    assert (second.ports, second.labels) == ([], {})


def test_container_read_validates_a_daemon_object_by_attribute() -> None:
    """The service builds it from ``ContainerInfo`` or from an object of its own."""
    row = ContainerRead.model_validate(
        SimpleNamespace(**_container_payload(), command="nginx -g daemon off;")
    )

    assert row.model_dump() == {**_container_payload(), "ports": [], "labels": {}}


@pytest.mark.parametrize("field", ["id", "name", "image", "state", "status"])
def test_container_read_requires_every_scalar_field(field: str) -> None:
    payload = _container_payload()
    del payload[field]

    with pytest.raises(ValidationError) as excinfo:
        ContainerRead.model_validate(payload)

    assert _errors(excinfo) == [("missing", (field,), "Field required")]


@pytest.mark.parametrize(
    ("field", "value", "expected"),
    [
        ("id", None, ("string_type", ("id",), _STR_TYPE)),
        ("state", ["running"], ("string_type", ("state",), _STR_TYPE)),
        ("ports", None, ("list_type", ("ports",), "Input should be a valid list")),
        (
            "ports",
            [1],
            (
                "model_type",
                ("ports", 0),
                "Input should be a valid dictionary or instance of ContainerPort",
            ),
        ),
        (
            "ports",
            [{"private_port": 80}],
            ("missing", ("ports", 0, "type"), "Field required"),
        ),
        (
            "ports",
            [{"private_port": 80, "type": "tcp", "PrivatePort": 80}],
            ("extra_forbidden", ("ports", 0, "PrivatePort"), _EXTRA_FORBIDDEN),
        ),
        ("labels", ["env"], ("dict_type", ("labels",), "Input should be a valid dictionary")),
        (
            "labels",
            None,
            ("dict_type", ("labels",), "Input should be a valid dictionary"),
        ),
        ("labels", {"env": 1}, ("string_type", ("labels", "env"), _STR_TYPE)),
        ("labels", {"env": None}, ("string_type", ("labels", "env"), _STR_TYPE)),
        ("labels", {1: "x"}, ("string_type", ("labels", 1, "[key]"), _STR_TYPE)),
    ],
)
def test_container_read_refuses_a_mistyped_member(
    field: str, value: object, expected: Expected
) -> None:
    with pytest.raises(ValidationError) as excinfo:
        ContainerRead.model_validate(_container_payload(**{field: value}))

    assert _errors(excinfo) == [expected]


# ------------------------------------------------------------------------- ContainerPort


def test_container_port_serialises_the_four_documented_keys() -> None:
    port = ContainerPort.model_validate(
        {"private_port": 80, "public_port": 8080, "type": "tcp", "ip": "127.0.0.1"}
    )

    assert json.loads(port.model_dump_json()) == {
        "private_port": 80,
        "public_port": 8080,
        "type": "tcp",
        "ip": "127.0.0.1",
    }


def test_container_port_keeps_an_exposed_port_and_an_unnamed_address_at_their_defaults() -> None:
    """An unpublished port and the agent's zero values both read as "not set"."""
    port = ContainerPort.model_validate({"private_port": 443, "type": "tcp"})

    assert (port.public_port, port.ip) == (None, None)


@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        ({}, ("missing", ("private_port",), "Field required")),
        ({"private_port": 80}, ("missing", ("type",), "Field required")),
        (
            {"private_port": "eighty", "type": "tcp"},
            (
                "int_parsing",
                ("private_port",),
                "Input should be a valid integer, unable to parse string as an integer",
            ),
        ),
        ({"private_port": 80, "type": 1}, ("string_type", ("type",), _STR_TYPE)),
        ({"private_port": 80, "type": "tcp", "ip": 1}, ("string_type", ("ip",), _STR_TYPE)),
        (
            {"private_port": 80, "type": "tcp", "public_port": "x"},
            (
                "int_parsing",
                ("public_port",),
                "Input should be a valid integer, unable to parse string as an integer",
            ),
        ),
        (
            {"private_port": 80, "type": "tcp", "PublicPort": 8080},
            ("extra_forbidden", ("PublicPort",), _EXTRA_FORBIDDEN),
        ),
        (
            {"PrivatePort": 80, "Type": "tcp"},
            ("missing", ("private_port",), "Field required"),
        ),
    ],
)
def test_container_port_refuses_a_missing_or_mistyped_key(
    payload: dict[str, object], expected: Expected
) -> None:
    with pytest.raises(ValidationError) as excinfo:
        ContainerPort.model_validate(payload)

    assert expected in _errors(excinfo)


# ------------------------------------------------------------------- ContainerActionRequest


@pytest.mark.parametrize("action", ["start", "stop", "restart"])
def test_container_action_request_accepts_the_three_permitted_verbs(action: str) -> None:
    request = ContainerActionRequest(action=action)

    assert request.action == action
    assert request.model_dump() == {"action": action}


@pytest.mark.parametrize(
    "action",
    [
        "create",
        "exec",
        "pause",
        "unpause",
        "remove",
        "kill",
        "attach",
        "START",
        "Stop",
        " start",
        "restart ",
        "",
        None,
    ],
)
def test_container_action_request_refuses_every_other_verb(action: object) -> None:
    with pytest.raises(ValidationError) as excinfo:
        ContainerActionRequest.model_validate({"action": action})

    assert _errors(excinfo) == [
        ("literal_error", ("action",), "Input should be 'start', 'stop' or 'restart'")
    ]


def test_container_action_request_requires_an_action() -> None:
    with pytest.raises(ValidationError) as excinfo:
        ContainerActionRequest.model_validate({})

    assert _errors(excinfo) == [("missing", ("action",), "Field required")]


# ------------------------------------------------------------------ ContainerActionResponse


def test_container_action_response_nests_a_container_and_its_audit_id() -> None:
    response = ContainerActionResponse.model_validate(
        {"container": _container_payload(), "audit_id": 42}
    )

    assert isinstance(response.container, ContainerRead)
    assert response.audit_id == 42
    dumped = json.loads(response.model_dump_json())
    assert (dumped["audit_id"], dumped["container"]["name"]) == (42, "web-1")


def test_container_action_response_accepts_a_built_container_model() -> None:
    container = ContainerRead.model_validate(_container_payload())

    response = ContainerActionResponse(container=container, audit_id=7)

    assert response.container == container
    assert response.model_dump() == {
        "container": {**_container_payload(), "ports": [], "labels": {}},
        "audit_id": 7,
    }


@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        (
            {},
            [
                ("missing", ("container",), "Field required"),
                ("missing", ("audit_id",), "Field required"),
            ],
        ),
        (
            {"container": None, "audit_id": 1},
            [
                (
                    "model_attributes_type",
                    ("container",),
                    "Input should be a valid dictionary or object to extract fields from",
                )
            ],
        ),
        (
            {"container": _container_payload(), "audit_id": None},
            [("int_type", ("audit_id",), "Input should be a valid integer")],
        ),
        (
            {"container": _container_payload(), "audit_id": "seven"},
            [
                (
                    "int_parsing",
                    ("audit_id",),
                    "Input should be a valid integer, unable to parse string as an integer",
                )
            ],
        ),
        (
            {"container": _container_payload(), "audit_id": 1.5},
            [
                (
                    "int_from_float",
                    ("audit_id",),
                    "Input should be a valid integer, got a number with a fractional part",
                )
            ],
        ),
        (
            {"container": {**_container_payload(), "health": "healthy"}, "audit_id": 1},
            [("extra_forbidden", ("container", "health"), _EXTRA_FORBIDDEN)],
        ),
    ],
)
def test_container_action_response_refuses_a_malformed_body(
    payload: dict[str, object], expected: list[Expected]
) -> None:
    with pytest.raises(ValidationError) as excinfo:
        ContainerActionResponse.model_validate(payload)

    assert _errors(excinfo) == expected


# ----------------------------------------------------------------------- ImagePullRequest


@pytest.mark.parametrize(
    "reference",
    [
        "nginx",
        "nginx:1.23",
        "nginx:v1.0.2-rc1",
        "nginx:v1.0-RC1",
        "library/nginx",
        "docker.io/library/nginx:1.23",
        f"nginx@{_DIGEST}",
        f"nginx:1.23@{_DIGEST}",
        "my.registry/team/app:v1.0",
        "ghcr.io/owner/img",
        "localhost/app",
        "team/app.v1",
        "a" * 255,
    ],
)
def test_image_pull_request_accepts_a_well_formed_reference(reference: str) -> None:
    request = ImagePullRequest(reference=reference)

    assert request.reference == reference
    assert request.model_dump() == {"reference": reference}


@pytest.mark.parametrize(
    "reference",
    [
        "nginx;rm -rf /",
        "nginx rm",
        " nginx",
        "nginx\n",
        " ",
        "nginx$HOME",
        "nginx`id`",
        "nginx\\x",
        "nginx\x00",
        "Nginx",
        "-nginx",
        "nginx:",
        "nginx@sha256:abc",
        f"nginx@sha256:{'A' * 64}",
        "nginx@sha512:" + "a" * 64,
        "nginx:1.23/x",
        "localhost:5000/app",
        "registry.example.com:5000/app:1.0",
        "é",
        "nginx/../etc",
        "nginx/./x",
        "nginx//x",
        "nginx/",
        "nginx/..",
        "team/app/.",
        f"docker.io//library/nginx@{_DIGEST}",
        "docker.io",
        "docker.io:1.23",
        "index.docker.io",
        "registry-1.docker.io",
        "localhost",
        "localhost:5000",
        "ghcr.io",
        "my.registry:5000",
        "nginx.",
        "",
        "a" * 256,
    ],
)
def test_image_pull_request_carries_every_reference_the_grammar_refuses(reference: str) -> None:
    """No reference is judged here: the pull service refuses it and audits the refusal.

    These are the references ``app.security.allowlist.validate_image_reference`` refuses
    (``tests/unit/test_allowlist.py`` holds that list). The model passes every one of them
    through unchanged so the refusal happens where it can be recorded: a validator on this
    model would refuse them inside request validation, no audit row could be written, and
    the ``denied`` entry docs/api.md promises for a malformed reference would never exist.
    """
    request = ImagePullRequest(reference=reference)

    assert request.reference == reference
    assert request.model_dump() == {"reference": reference}


def test_the_published_reference_annotation_restates_the_allowlist_rule() -> None:
    """The JSON-schema annotation is a restatement of the allowlist's shape, not a second rule.

    The models carry the reference untouched and the pull service validates it through
    ``app.security.allowlist.validate_image_reference``, so the annotation must move with
    the allowlist or the published OpenAPI shape stops matching the rule.
    """
    published: dict[str, Any] = ImagePullRequest.model_json_schema()["properties"]["reference"]

    assert published["pattern"] == security_allowlist.IMAGE_REFERENCE_RE.pattern
    assert published["minLength"] == 1
    assert published["maxLength"] == security_allowlist.MAX_IMAGE_REFERENCE_LENGTH


@pytest.mark.parametrize("reference", [None, 123, ["nginx"]])
def test_image_pull_request_refuses_a_non_string_reference(reference: object) -> None:
    with pytest.raises(ValidationError) as excinfo:
        ImagePullRequest.model_validate({"reference": reference})

    assert _errors(excinfo) == [("string_type", ("reference",), _STR_TYPE)]


# ---------------------------------------------------------------------- ContainerLogFrame


@pytest.mark.parametrize(
    ("payload", "line", "reason"),
    [
        ({"type": "log", "line": "GET / 200"}, "GET / 200", None),
        ({"type": "log", "line": ""}, "", None),
        ({"type": "log"}, None, None),
        ({"type": "end"}, None, None),
        ({"type": "end", "line": None}, None, None),
        ({"type": "end", "reason": "container stopped"}, None, "container stopped"),
    ],
)
def test_container_log_frame_accepts_the_log_and_end_shapes(
    payload: dict[str, object], line: str | None, reason: str | None
) -> None:
    frame = ContainerLogFrame.model_validate(payload)

    assert (frame.line, frame.reason) == (line, reason)
    assert frame.model_dump() == {
        "type": payload["type"],
        "line": line,
        "dropped": None,
        "reason": reason,
    }


@pytest.mark.parametrize("dropped", [0, 3, 1_000_000, "7"])
def test_container_log_frame_accepts_a_non_negative_dropped_count(dropped: object) -> None:
    """A coalesced ``log`` frame carries the "N lines dropped" count and no line.

    Plan 0.4.5 reports an overflowing container-log queue as a notice instead of
    queuing the excess, so the frame that carries it is a ``log`` frame with
    ``dropped`` set and ``line`` absent.
    """
    frame = ContainerLogFrame.model_validate({"type": "log", "dropped": dropped})
    count = int(str(dropped))

    assert (frame.line, frame.dropped, frame.reason) == (None, count, None)
    assert frame.model_dump(mode="json", exclude_none=True) == {"type": "log", "dropped": count}


@pytest.mark.parametrize(
    ("dropped", "expected"),
    [
        (-1, ("greater_than_equal", ("dropped",), "Input should be greater than or equal to 0")),
        (
            1.5,
            (
                "int_from_float",
                ("dropped",),
                "Input should be a valid integer, got a number with a fractional part",
            ),
        ),
        (
            "many",
            (
                "int_parsing",
                ("dropped",),
                "Input should be a valid integer, unable to parse string as an integer",
            ),
        ),
    ],
)
def test_container_log_frame_refuses_a_bad_dropped_count(
    dropped: object, expected: Expected
) -> None:
    with pytest.raises(ValidationError) as excinfo:
        ContainerLogFrame.model_validate({"type": "log", "dropped": dropped})

    assert _errors(excinfo) == [expected]


def test_container_log_frame_round_trips_the_end_frame_reason() -> None:
    """The ``end`` frame's ``reason`` survives JSON as the drawer parses it."""
    frame = ContainerLogFrame(type="end", reason="container stopped")
    dumped = frame.model_dump_json()

    assert json.loads(dumped) == {
        "type": "end",
        "line": None,
        "dropped": None,
        "reason": "container stopped",
    }
    assert ContainerLogFrame.model_validate_json(dumped) == frame


@pytest.mark.parametrize("reason", [1, ["container stopped"], {"reason": "x"}, True])
def test_container_log_frame_refuses_a_non_string_reason(reason: object) -> None:
    with pytest.raises(ValidationError) as excinfo:
        ContainerLogFrame.model_validate({"type": "end", "reason": reason})

    assert _errors(excinfo) == [("string_type", ("reason",), _STR_TYPE)]


def test_container_log_frame_declares_no_cross_field_rule_on_line() -> None:
    """The docstring's ``end`` frame carrying ``line=None`` is the emitter's contract.

    Plan 0.7.3 fixes the frames the socket sends; the frame model validates no
    cross-field rule, so a line on an end frame is not refused here.
    """
    frame = ContainerLogFrame.model_validate({"type": "end", "line": "trailing output"})

    assert frame.line == "trailing output"


@pytest.mark.parametrize("frame_type", ["start", "error", "LOG", "", None])
def test_container_log_frame_refuses_an_unknown_type(frame_type: object) -> None:
    with pytest.raises(ValidationError) as excinfo:
        ContainerLogFrame.model_validate({"type": frame_type})

    assert _errors(excinfo) == [("literal_error", ("type",), "Input should be 'log' or 'end'")]


def test_container_log_frame_requires_a_type_and_refuses_a_non_string_line() -> None:
    with pytest.raises(ValidationError) as excinfo:
        ContainerLogFrame.model_validate({})
    assert _errors(excinfo) == [("missing", ("type",), "Field required")]

    with pytest.raises(ValidationError) as excinfo:
        ContainerLogFrame.model_validate({"type": "log", "line": ["GET /"]})
    assert _errors(excinfo) == [("string_type", ("line",), _STR_TYPE)]


# ------------------------------------------------------------------------- ImagePullFrame


@pytest.mark.parametrize(
    "payload",
    [
        {"type": "progress", "id": "layer-1", "status": "Downloading", "progress": "[=>  ]"},
        {"type": "progress"},
        {"type": "done", "digest": _DIGEST},
        {"type": "error", "error": "pull access denied"},
    ],
)
def test_image_pull_frame_accepts_each_declared_type(payload: dict[str, object]) -> None:
    frame = ImagePullFrame.model_validate(payload)

    assert frame.model_dump() == {
        "type": payload["type"],
        "id": payload.get("id"),
        "status": payload.get("status"),
        "progress": payload.get("progress"),
        "digest": payload.get("digest"),
        "error": payload.get("error"),
    }


def test_image_pull_frame_passes_every_field_through_whatever_the_type() -> None:
    """Per-type rules ("one ``done`` or ``error`` per stream") belong to the service."""
    payload = {
        "type": "done",
        "id": "layer-1",
        "status": "Pull complete",
        "progress": "[=====>]",
        "digest": "not-a-sha256-digest",
        "error": "beside a digest",
    }

    frame = ImagePullFrame.model_validate(payload)

    assert frame.model_dump() == payload


@pytest.mark.parametrize("frame_type", ["log", "start", "PROGRESS", "", None])
def test_image_pull_frame_refuses_an_unknown_type(frame_type: object) -> None:
    with pytest.raises(ValidationError) as excinfo:
        ImagePullFrame.model_validate({"type": frame_type})

    assert _errors(excinfo) == [
        ("literal_error", ("type",), "Input should be 'progress', 'done' or 'error'")
    ]


def test_image_pull_frame_requires_a_type() -> None:
    with pytest.raises(ValidationError) as excinfo:
        ImagePullFrame.model_validate({})

    assert _errors(excinfo) == [("missing", ("type",), "Field required")]


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("id", 1),
        ("status", 2),
        ("progress", ["50%"]),
        ("digest", {"sha256": "a" * 64}),
        ("error", 500),
    ],
)
def test_image_pull_frame_refuses_a_non_string_field(field: str, value: object) -> None:
    with pytest.raises(ValidationError) as excinfo:
        ImagePullFrame.model_validate({"type": "progress", field: value})

    assert _errors(excinfo) == [("string_type", (field,), _STR_TYPE)]


# ------------------------------------------------------------------------------ closed set


@pytest.mark.parametrize(
    ("model", "payload"),
    [
        (ContainerRead, _container_payload()),
        (ContainerPort, {"private_port": 80, "type": "tcp"}),
        (ContainerActionRequest, {"action": "restart"}),
        (ContainerActionResponse, {"container": _container_payload(), "audit_id": 1}),
        (ImagePullRequest, {"reference": "nginx"}),
        (ContainerLogFrame, {"type": "log", "line": "output"}),
        (ImagePullFrame, {"type": "progress"}),
    ],
)
def test_every_model_refuses_an_unknown_key(
    model: type[BaseModel], payload: dict[str, object]
) -> None:
    """Every model in the module is closed: an undeclared member is refused, not dropped."""
    with pytest.raises(ValidationError) as excinfo:
        model.model_validate({**payload, "undeclared": "x"})

    assert _errors(excinfo) == [("extra_forbidden", ("undeclared",), _EXTRA_FORBIDDEN)]


def test_the_module_exports_the_seven_models() -> None:
    assert containers.__all__ == [
        "ContainerActionRequest",
        "ContainerActionResponse",
        "ContainerLogFrame",
        "ContainerPort",
        "ContainerRead",
        "ImagePullFrame",
        "ImagePullRequest",
    ]
