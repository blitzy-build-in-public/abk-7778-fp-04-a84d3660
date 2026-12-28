"""Unit tests for the shared paging response models in ``app.schemas.common``.

``PageMeta`` and ``Paginated`` are the cursor-paging contracts every paged listing answers
with (plan 0.7.3: ``{items, next_cursor}``). Like ``HealthComponent`` and the error
envelope in the same module they are closed — ``extra="forbid"`` — so a body carrying a
field the contract does not declare fails validation instead of silently losing it, and a
parametrised ``Paginated[...]`` page keeps that configuration.
"""

from __future__ import annotations

import pytest
from pydantic import BaseModel, ValidationError

from app.schemas.common import HealthComponent, PageMeta, Paginated

PAGED_MODELS = [
    pytest.param(PageMeta, {"next_cursor": "cursor-1"}, id="PageMeta"),
    pytest.param(
        Paginated[dict],
        {"items": [{"id": 1}], "next_cursor": "cursor-1"},
        id="Paginated",
    ),
]


@pytest.mark.parametrize(
    ("model", "payload", "expected"),
    [
        pytest.param(PageMeta, {"next_cursor": "cursor-1"}, {"next_cursor": "cursor-1"}),
        pytest.param(
            Paginated[dict],
            {"items": [{"id": 1}], "next_cursor": "cursor-1"},
            {"items": [{"id": 1}], "next_cursor": "cursor-1"},
        ),
    ],
)
def test_paging_models_serialise_exactly_their_declared_fields(
    model: type[BaseModel], payload: dict[str, object], expected: dict[str, object]
) -> None:
    dumped = model.model_validate(payload).model_dump()

    assert dumped == expected
    assert set(dumped) == set(expected)


@pytest.mark.parametrize(("model", "payload"), PAGED_MODELS)
def test_paging_models_refuse_unknown_keys(
    model: type[BaseModel], payload: dict[str, object]
) -> None:
    with pytest.raises(ValidationError) as excinfo:
        model.model_validate({**payload, "__unexpected_key__": 1})

    assert [(error["type"], error["loc"]) for error in excinfo.value.errors()] == [
        ("extra_forbidden", ("__unexpected_key__",))
    ]


def test_page_meta_defaults_next_cursor_to_null() -> None:
    assert PageMeta().model_dump() == {"next_cursor": None}


def test_paginated_requires_items_and_defaults_next_cursor_to_null() -> None:
    page = Paginated[HealthComponent](items=[HealthComponent(ok=True)])

    assert page.model_dump() == {"items": [{"ok": True, "detail": None}], "next_cursor": None}
    with pytest.raises(ValidationError) as excinfo:
        Paginated[HealthComponent].model_validate({"next_cursor": "cursor-1"})

    assert [(error["type"], error["loc"]) for error in excinfo.value.errors()] == [
        ("missing", ("items",))
    ]


def test_a_parametrised_paginated_page_keeps_the_closed_configuration() -> None:
    model = Paginated[HealthComponent]

    assert model.model_config["extra"] == "forbid"
    with pytest.raises(ValidationError) as excinfo:
        model.model_validate({"items": [{"ok": True}], "total": 1})

    assert [(error["type"], error["loc"]) for error in excinfo.value.errors()] == [
        ("extra_forbidden", ("total",))
    ]
