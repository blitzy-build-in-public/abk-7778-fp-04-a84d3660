"""Unit tests for the user account contracts in ``app.schemas.users``.

``UserRead`` and ``UserCreate`` accept every address the seed may store — including the
reserved-domain bootstrap administrator ``admin@fleetview.local`` that ``.env.example``
ships — and echo it verbatim, while malformed addresses and the account constraints of
plan 0.4.7 and 0.7.3 still hold. The models are asserted on directly: FastAPI serialises
responses through the same pydantic validation and JSON dumping exercised here.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest
from pydantic import TypeAdapter, ValidationError

from app.schemas.users import ROLES, EmailAddress, UserCreate, UserRead, UserUpdate

NOW = datetime(2026, 3, 1, 10, 0, tzinfo=UTC)
PASSWORD = "correct-horse-battery"


def _create_payload(**overrides: object) -> dict[str, object]:
    payload: dict[str, object] = {"email": "a@b.co", "role": "viewer", "password": PASSWORD}
    payload.update(overrides)
    return payload


def _read_payload(**overrides: object) -> dict[str, object]:
    payload: dict[str, object] = {
        "id": 1,
        "email": "admin@fleetview.local",
        "role": "admin",
        "is_active": True,
        "created_at": NOW,
        "last_login_at": None,
    }
    payload.update(overrides)
    return payload


def _user_row(**overrides: object) -> SimpleNamespace:
    row: dict[str, object] = {
        **_read_payload(),
        # The real row carries the argon2id encoding; UserRead must neither declare it
        # nor serialise it.
        "password_hash": "not-a-real-hash",
    }
    row.update(overrides)
    return SimpleNamespace(**row)


@pytest.mark.parametrize(
    "address",
    ["admin@fleetview.local", "ops@fleetview.test", "root@localhost"],
)
def test_reserved_domain_addresses_are_accepted_and_echoed_verbatim(address: str) -> None:
    created = UserCreate.model_validate(_create_payload(email=address))
    assert created.email == address

    read = UserRead.model_validate(_read_payload(email=address))
    assert read.email == address


def test_email_address_is_the_exported_account_email_type() -> None:
    adapter = TypeAdapter(EmailAddress)

    assert adapter.validate_python(" admin@fleetview.local ") == "admin@fleetview.local"
    with pytest.raises(ValidationError):
        adapter.validate_python("not-an-email")


def test_user_row_with_a_reserved_domain_validates_and_dumps_without_credentials() -> None:
    user = UserRead.model_validate(_user_row())

    assert user.email == "admin@fleetview.local"

    dumped = json.loads(user.model_dump_json())
    assert dumped["email"] == "admin@fleetview.local"
    assert set(dumped) == {"id", "email", "role", "is_active", "created_at", "last_login_at"}
    assert not any(fragment in key for key in dumped for fragment in ("password", "hash", "token"))


def test_a_user_list_serialises_through_the_list_adapter() -> None:
    adapter = TypeAdapter(list[UserRead])
    users = adapter.validate_python([_user_row(), _user_row(id=2, email="ops@fleetview.test")])

    dumped = json.loads(adapter.dump_json(users))
    assert [entry["email"] for entry in dumped] == [
        "admin@fleetview.local",
        "ops@fleetview.test",
    ]
    for entry in dumped:
        assert set(entry) == {"id", "email", "role", "is_active", "created_at", "last_login_at"}


@pytest.mark.parametrize("address", ["a@b.co", "user.name+tag@example.com"])
def test_ordinary_addresses_still_validate_verbatim(address: str) -> None:
    assert UserCreate.model_validate(_create_payload(email=address)).email == address
    assert UserRead.model_validate(_read_payload(email=address)).email == address


@pytest.mark.parametrize(
    ("given", "expected"),
    [
        (" admin@example.com", "admin@example.com"),
        ("admin@example.com ", "admin@example.com"),
    ],
)
def test_surrounding_whitespace_is_stripped(given: str, expected: str) -> None:
    assert UserCreate.model_validate(_create_payload(email=given)).email == expected
    assert UserRead.model_validate(_read_payload(email=given)).email == expected


@pytest.mark.parametrize(
    "address",
    [
        "not-an-email",
        "admin@",
        "@fleetview.local",
        "admin@example..com",
        "admin@-bad.com",
        "admin@example.com.",
        "admin@[127.0.0.1]",
        "admin@127.0.0.1",
        f"{'a' * 250}@example.com",
    ],
)
def test_invalid_addresses_are_rejected(address: str) -> None:
    with pytest.raises(ValidationError):
        UserCreate.model_validate(_create_payload(email=address))
    with pytest.raises(ValidationError):
        UserRead.model_validate(_read_payload(email=address))


def test_user_create_enforces_the_password_bounds() -> None:
    assert UserCreate.model_validate(_create_payload(password="x" * 12)).password == "x" * 12
    assert UserCreate.model_validate(_create_payload(password="x" * 256)).password == "x" * 256

    with pytest.raises(ValidationError):
        UserCreate.model_validate(_create_payload(password="x" * 11))
    with pytest.raises(ValidationError):
        UserCreate.model_validate(_create_payload(password="x" * 257))


@pytest.mark.parametrize("role", ["admin", "operator", "viewer"])
def test_the_three_roles_are_accepted(role: str) -> None:
    assert UserCreate.model_validate(_create_payload(role=role)).role == role
    assert UserRead.model_validate(_read_payload(role=role)).role == role


def test_an_unknown_role_is_rejected() -> None:
    assert ROLES == ("admin", "operator", "viewer")

    with pytest.raises(ValidationError):
        UserCreate.model_validate(_create_payload(role="root"))
    with pytest.raises(ValidationError):
        UserRead.model_validate(_read_payload(role="root"))


def test_unknown_keys_are_refused() -> None:
    with pytest.raises(ValidationError):
        UserCreate.model_validate(_create_payload(unexpected="value"))
    with pytest.raises(ValidationError):
        UserRead.model_validate(_read_payload(password_hash="not-a-real-hash"))
    with pytest.raises(ValidationError):
        UserUpdate.model_validate({"nickname": "ops"})


def test_user_update_validates_a_partial_update() -> None:
    empty = UserUpdate.model_validate({})
    assert empty.model_dump(exclude_unset=True) == {}

    partial = UserUpdate.model_validate({"role": "operator"})
    assert partial.model_dump(exclude_unset=True) == {"role": "operator"}
    assert partial.is_active is None
    assert partial.password is None

    with pytest.raises(ValidationError):
        UserUpdate.model_validate({"password": "short"})
