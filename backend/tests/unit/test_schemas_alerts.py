"""Unit tests for the free-text character rules of the alert-rule request contracts.

``alert_rules.name`` and ``alert_rules.target`` are PostgreSQL ``text`` columns written
verbatim, so :class:`AlertRuleCreate` and :class:`AlertRuleUpdate` hold both members to the
characters such a column can carry (``app.schemas.common.validated_text``): no C0 control
character, DEL or unpaired surrogate. A value carrying one of them is refused at the field
the client named — ``422 validation_error`` — instead of reaching the driver and failing the
``INSERT``/``UPDATE`` as a ``500``.

The update model's ``None`` handling is pinned alongside: the character validator passes an
explicit ``null`` through so that :class:`AlertRuleUpdate` keeps refusing it with its own
"may not be null" rule, rather than the validator raising a type error in its place.
"""

from __future__ import annotations

from typing import Any

import pytest
from pydantic import ValidationError

from app.schemas.alerts import AlertRuleCreate, AlertRuleUpdate

# The rule texts the module raises for a refused name and target, asserted verbatim: a
# reworded rule is a contract change and must fail here rather than pass silently.
_NAME_TEXT_RULE = "name must not contain control characters or unpaired surrogates"
_TARGET_TEXT_RULE = "target must not contain control characters or unpaired surrogates"

_FORBIDDEN_VALUES = [
    pytest.param("a\x00b", id="nul-byte"),
    pytest.param("a\x07b", id="bell"),
    pytest.param("a\nb", id="newline"),
    pytest.param("a\x7fb", id="del"),
]

_PRINTABLE_VALUES = [
    pytest.param("café", id="accented-latin"),
    pytest.param("東京", id="cjk"),
    pytest.param("deployed 🚀", id="astral-emoji"),
]


def _errors(
    excinfo: pytest.ExceptionInfo[ValidationError],
) -> list[tuple[str, tuple[Any, ...], str]]:
    """Return ``(type, location, message)`` for every error pydantic reported."""
    return [(error["type"], error["loc"], error["msg"]) for error in excinfo.value.errors()]


def _create_body(**overrides: object) -> dict[str, object]:
    """Return a valid ``POST /alert-rules`` body carrying ``overrides``."""
    payload: dict[str, object] = {
        "name": "cpu high",
        "metric": "cpu.usage_total",
        "comparison": "gt",
        "threshold": 90,
    }
    payload.update(overrides)
    return payload


@pytest.mark.parametrize("value", _FORBIDDEN_VALUES)
def test_alert_rule_create_refuses_a_name_carrying_a_control_character(value: str) -> None:
    """``alert_rules.name`` is a ``text`` column written verbatim.

    PostgreSQL refuses a NUL byte outright, so a name carrying one reached the driver and
    failed the ``INSERT`` as an unhandled ``500``. The boundary refuses it instead, at the
    ``name`` member the body named.
    """
    with pytest.raises(ValidationError) as excinfo:
        AlertRuleCreate.model_validate(_create_body(name=value))

    assert _errors(excinfo) == [("value_error", ("name",), f"Value error, {_NAME_TEXT_RULE}")]


@pytest.mark.parametrize("value", _FORBIDDEN_VALUES)
@pytest.mark.parametrize(
    "rule_fields",
    [
        pytest.param({"comparison": "gt"}, id="metric-rule"),
        pytest.param(
            {"metric": "process.present", "comparison": "absent", "threshold": None},
            id="absent-rule",
        ),
    ],
)
def test_alert_rule_create_refuses_a_target_carrying_a_control_character(
    rule_fields: dict[str, object], value: str
) -> None:
    """``target`` is the absent rule's process or unit and a metric rule's optional text."""
    with pytest.raises(ValidationError) as excinfo:
        AlertRuleCreate.model_validate(_create_body(target=value, **rule_fields))

    assert _errors(excinfo) == [("value_error", ("target",), f"Value error, {_TARGET_TEXT_RULE}")]


@pytest.mark.parametrize("field", ["name", "target"])
def test_alert_rule_create_refuses_a_lone_surrogate_in_its_free_text_fields(field: str) -> None:
    """A lone surrogate is not UTF-8 text; pydantic's own string check refuses it first.

    Both fields declare a length bound, so pydantic validates the string itself before the
    character rule runs: the refusal still names the field the client sent.
    """
    with pytest.raises(ValidationError) as excinfo:
        AlertRuleCreate.model_validate(_create_body(**{field: "a\ud800b"}))

    assert [(error["type"], error["loc"]) for error in excinfo.value.errors()] == [
        ("string_unicode", (field,))
    ]


@pytest.mark.parametrize("value", _FORBIDDEN_VALUES)
@pytest.mark.parametrize(
    ("field", "rule"),
    [
        pytest.param("name", _NAME_TEXT_RULE, id="name"),
        pytest.param("target", _TARGET_TEXT_RULE, id="target"),
    ],
)
def test_alert_rule_update_refuses_a_control_character_in_its_free_text_fields(
    field: str, rule: str, value: str
) -> None:
    """``PATCH /alert-rules/{id}`` writes the same two text columns verbatim."""
    with pytest.raises(ValidationError) as excinfo:
        AlertRuleUpdate.model_validate({field: value})

    assert _errors(excinfo) == [("value_error", (field,), f"Value error, {rule}")]


@pytest.mark.parametrize("field", ["name", "target"])
def test_alert_rule_update_refuses_a_lone_surrogate_in_its_free_text_fields(field: str) -> None:
    """The patch model's length bounds make pydantic refuse the surrogate, naming the field."""
    with pytest.raises(ValidationError) as excinfo:
        AlertRuleUpdate.model_validate({field: "a\ud800b"})

    assert [(error["type"], error["loc"]) for error in excinfo.value.errors()] == [
        ("string_unicode", (field,))
    ]


@pytest.mark.parametrize("field", ["name", "target"])
def test_alert_rule_update_keeps_its_own_refusal_for_an_explicit_null(field: str) -> None:
    """An explicit ``null`` for a non-nullable column still gets the model's own rule.

    The character validator passes ``None`` through untouched, so the refusal stays the
    model-level "may not be null" message rather than a validator error in its place.
    """
    with pytest.raises(ValidationError) as excinfo:
        AlertRuleUpdate.model_validate({field: None})

    assert _errors(excinfo) == [
        (
            "value_error",
            (),
            f"Value error, {field} may not be null; omit it to leave the value unchanged",
        )
    ]


def test_alert_rule_update_with_no_fields_supplied_validates() -> None:
    """An empty patch supplies nothing and validates: every member defaults to ``None``."""
    patch = AlertRuleUpdate.model_validate({})

    assert patch.model_dump(exclude_unset=True) == {}


@pytest.mark.parametrize("value", _PRINTABLE_VALUES)
@pytest.mark.parametrize("field", ["name", "target"])
def test_alert_rule_models_accept_printable_text_in_name_and_target(field: str, value: str) -> None:
    """The character rule refuses controls only: a space, any script and an emoji pass."""
    created = AlertRuleCreate.model_validate(_create_body(**{field: value}))
    assert getattr(created, field) == value

    updated = AlertRuleUpdate.model_validate({field: value})
    assert getattr(updated, field) == value


@pytest.mark.parametrize("kind", ["create", "update"])
@pytest.mark.parametrize(
    ("field", "rule"),
    [
        pytest.param("name", _NAME_TEXT_RULE, id="name"),
        pytest.param("target", _TARGET_TEXT_RULE, id="target"),
    ],
)
def test_a_refused_free_text_message_never_echoes_the_rejected_value(
    kind: str, field: str, rule: str
) -> None:
    """A name or target can carry a secret-shaped string, and the message reaches the log.

    Pydantic's own ``ValidationError`` rendering repeats the input; the rule message the
    module raises — the text that reaches the response body and the log — never does.
    """
    with pytest.raises(ValidationError) as excinfo:
        if kind == "create":
            AlertRuleCreate.model_validate(_create_body(**{field: "hunter2\x00"}))
        else:
            AlertRuleUpdate.model_validate({field: "hunter2\x00"})

    messages = [error["msg"] for error in excinfo.value.errors()]
    assert messages == [f"Value error, {rule}"]
    assert all("hunter2" not in message for message in messages)
