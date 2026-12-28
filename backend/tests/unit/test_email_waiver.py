"""Unit tests for the single reserved-domain email waiver and its three call sites.

The waiver has one definition, ``app.schemas.common.validate_email_address``. ``app.settings``
applies it to ``FLEETVIEW_SMTP_FROM`` and ``FLEETVIEW_BOOTSTRAP_ADMIN_EMAIL`` at process
start, ``app.schemas.users`` to the account email, and ``app.schemas.system`` to the
envelope sender the channel status echoes. These tests pin the waiver's behaviour at each
call site — the reserved-domain addresses the local stack uses are accepted verbatim,
malformed addresses are still refused everywhere, the settings errors name their
environment variable while the schema errors keep the plain wording, and whitespace is
stripped — plus the import direction that keeps the shared home at the bottom of the
graph: the schemas reach no ``app.settings``.
"""

from __future__ import annotations

import ast
from datetime import UTC, datetime
from pathlib import Path

import pytest
from pydantic import ValidationError

from app.schemas.common import validate_email_address
from app.schemas.system import EmailChannelStatus
from app.schemas.users import UserCreate, UserRead
from app.settings import Settings

NOW = datetime(2026, 3, 1, 10, 0, tzinfo=UTC)
PASSWORD = "correct-horse-battery"
BOOTSTRAP_PASSWORD = "bootstrap-secret-1"
BACKEND_ROOT = Path(__file__).resolve().parents[2]

RESERVED_ADDRESSES = [
    "admin@fleetview.local",
    "alerts@fleetview.local",
    "ops@fleetview.test",
    "root@localhost",
]
ORDINARY_ADDRESSES = ["a@b.co", "user.name+tag@example.com"]
INVALID_ADDRESSES = [
    "not-an-email",
    "admin@",
    "@fleetview.local",
    "admin@example..com",
    "admin@-bad.com",
    "admin@example.com.",
    "admin@[127.0.0.1]",
    "admin@127.0.0.1",
    f"{'a' * 250}@example.com",
]


def _settings_kwargs(**overrides: object) -> dict[str, object]:
    """The required settings a ``Settings`` built by keyword needs, plus the overrides."""
    kwargs: dict[str, object] = {
        "jwt_secret": "j" * 40,
        "agent_token_pepper": "p" * 40,
        "database_url": "postgresql+asyncpg://fleetview:fleetview@127.0.0.1:20001/fleetview",
        "influx_url": "http://127.0.0.1:20002",
        "influx_token": "t" * 40,
        "influx_org": "fleetview",
    }
    kwargs.update(overrides)
    return kwargs


def _create_payload(address: object) -> dict[str, object]:
    return {"email": address, "role": "viewer", "password": PASSWORD}


def _read_payload(address: object) -> dict[str, object]:
    return {
        "id": 1,
        "email": address,
        "role": "admin",
        "is_active": True,
        "created_at": NOW,
        "last_login_at": None,
    }


@pytest.mark.parametrize("address", RESERVED_ADDRESSES)
def test_helper_accepts_reserved_domain_addresses_verbatim(address: str) -> None:
    assert validate_email_address(address) == address


@pytest.mark.parametrize("address", RESERVED_ADDRESSES)
def test_settings_accepts_reserved_domain_addresses_verbatim(address: str) -> None:
    settings = Settings(
        **_settings_kwargs(
            smtp_from=address,
            bootstrap_admin_email=address,
            bootstrap_admin_password=BOOTSTRAP_PASSWORD,
        )
    )

    assert settings.smtp_from == address
    assert settings.bootstrap_admin_email == address


@pytest.mark.parametrize("address", ORDINARY_ADDRESSES)
def test_ordinary_addresses_are_unchanged_at_every_call_site(address: str) -> None:
    settings = Settings(
        **_settings_kwargs(
            smtp_from=address,
            bootstrap_admin_email=address,
            bootstrap_admin_password=BOOTSTRAP_PASSWORD,
        )
    )

    assert validate_email_address(address) == address
    assert settings.smtp_from == address
    assert settings.bootstrap_admin_email == address
    assert EmailChannelStatus(enabled=True, from_=address).from_ == address
    assert UserCreate.model_validate(_create_payload(address)).email == address
    assert UserRead.model_validate(_read_payload(address)).email == address


def test_schemas_accept_the_reserved_domain_addresses_the_stack_uses() -> None:
    relay = EmailChannelStatus(enabled=True, from_="alerts@fleetview.local")
    assert relay.from_ == "alerts@fleetview.local"
    assert relay.model_dump(by_alias=True) == {
        "enabled": True,
        "from": "alerts@fleetview.local",
    }

    created = UserCreate.model_validate(_create_payload("admin@fleetview.local"))
    assert created.email == "admin@fleetview.local"
    read = UserRead.model_validate(_read_payload("admin@fleetview.local"))
    assert read.email == "admin@fleetview.local"


@pytest.mark.parametrize("address", INVALID_ADDRESSES)
def test_helper_rejects_invalid_addresses(address: str) -> None:
    with pytest.raises(ValueError, match=r"^not a valid email address:"):
        validate_email_address(address)


@pytest.mark.parametrize("address", INVALID_ADDRESSES)
def test_settings_rejects_invalid_addresses(address: str) -> None:
    with pytest.raises(ValidationError, match="FLEETVIEW_SMTP_FROM"):
        Settings(**_settings_kwargs(smtp_from=address))

    with pytest.raises(ValidationError, match="FLEETVIEW_BOOTSTRAP_ADMIN_EMAIL"):
        Settings(
            **_settings_kwargs(
                bootstrap_admin_email=address,
                bootstrap_admin_password=BOOTSTRAP_PASSWORD,
            )
        )


@pytest.mark.parametrize("address", INVALID_ADDRESSES)
def test_schemas_reject_invalid_addresses(address: str) -> None:
    with pytest.raises(ValidationError, match=r"not a valid email address:"):
        EmailChannelStatus(enabled=True, from_=address)
    with pytest.raises(ValidationError):
        UserCreate.model_validate(_create_payload(address))
    with pytest.raises(ValidationError):
        UserRead.model_validate(_read_payload(address))


def test_helper_names_the_variable_only_when_env_key_is_given() -> None:
    with pytest.raises(ValueError, match=r"^FLEETVIEW_SMTP_FROM must be a valid email address:"):
        validate_email_address("not-an-email", env_key="FLEETVIEW_SMTP_FROM")
    with pytest.raises(ValueError, match=r"^not a valid email address:"):
        validate_email_address("not-an-email")


def test_settings_errors_name_their_environment_variable() -> None:
    with pytest.raises(ValidationError) as smtp_error:
        Settings(**_settings_kwargs(smtp_from="not-an-email"))
    assert "FLEETVIEW_SMTP_FROM must be a valid email address:" in str(smtp_error.value)

    with pytest.raises(ValidationError) as admin_error:
        Settings(
            **_settings_kwargs(
                bootstrap_admin_email="not-an-email",
                bootstrap_admin_password=BOOTSTRAP_PASSWORD,
            )
        )
    assert "FLEETVIEW_BOOTSTRAP_ADMIN_EMAIL must be a valid email address:" in str(
        admin_error.value
    )


def test_schema_errors_keep_the_plain_wording_without_an_environment_variable() -> None:
    with pytest.raises(ValidationError) as relay_error:
        EmailChannelStatus(enabled=True, from_="not-an-email")
    assert "not a valid email address:" in str(relay_error.value)
    assert "FLEETVIEW_" not in str(relay_error.value)

    with pytest.raises(ValidationError) as user_error:
        UserCreate.model_validate(_create_payload("not-an-email"))
    assert "not a valid email address:" in str(user_error.value)
    assert "FLEETVIEW_" not in str(user_error.value)


@pytest.mark.parametrize(
    ("given", "expected"),
    [
        (" admin@fleetview.local ", "admin@fleetview.local"),
        ("alerts@fleetview.local ", "alerts@fleetview.local"),
        ("\tadmin@example.com\n", "admin@example.com"),
    ],
)
def test_surrounding_whitespace_is_stripped_at_every_call_site(given: str, expected: str) -> None:
    assert validate_email_address(given) == expected
    assert EmailChannelStatus(enabled=True, from_=given).from_ == expected
    assert UserCreate.model_validate(_create_payload(given)).email == expected
    assert UserRead.model_validate(_read_payload(given)).email == expected

    settings = Settings(
        **_settings_kwargs(
            smtp_from=given,
            bootstrap_admin_email=given,
            bootstrap_admin_password=BOOTSTRAP_PASSWORD,
        )
    )
    assert settings.smtp_from == expected
    assert settings.bootstrap_admin_email == expected


def _app_imports(path: Path) -> set[str]:
    """The ``app`` modules a file imports, read from its syntax tree."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    imported: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module is not None:
            if node.module == "app" or node.module.startswith("app."):
                imported.add(node.module)
        elif isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == "app" or alias.name.startswith("app."):
                    imported.add(alias.name)
    return imported


def test_the_shared_home_sits_below_app_settings_in_the_import_graph() -> None:
    """Schemas import the shared home, never ``app.settings``, which imports them."""
    schemas = BACKEND_ROOT / "app" / "schemas"

    assert _app_imports(schemas / "common.py") == set()
    for name in ("users.py", "system.py"):
        assert _app_imports(schemas / name) <= {"app.schemas.common"}
