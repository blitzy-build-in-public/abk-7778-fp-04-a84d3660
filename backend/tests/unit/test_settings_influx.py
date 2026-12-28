"""Unit tests for the InfluxDB name validation in ``app.settings``.

Plan 0.4.7 gives the three bucket names the startup validation "Non-empty; created if
absent" and requires a malformed variable to fail at process start naming the variable, and
plan 0.4.4 renders the bucket names and the organisation into Flux queries and rollup task
bodies. Flux has no bind parameters, so each name becomes text inside a double-quoted
string literal: a configured value holding a quote, a backslash or whitespace would render
a malformed query whose only symptom is an opaque ``storage_unavailable``. The rule
therefore refuses it at process start, naming the variable and never echoing the value —
the same shape as the CORS origin and URL rules, for ``FLEETVIEW_INFLUX_BUCKET_*`` and
``FLEETVIEW_INFLUX_ORG`` alike.
"""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from app.settings import Settings, validate_influx_bucket_name, validate_influx_org_name

# Assembled from parts so no long credential-shaped literal sits in the file; the values
# only need to clear the 32-character floor the model enforces.
_JWT_SECRET = "bucket-unit" + "-secret" * 4
_AGENT_TOKEN_PEPPER = "bucket-unit" + "-pepper" * 4
_INFLUX_TOKEN = "bucket-unit" + "-token" * 4

# Each bucket field with the environment key that configures it.
_BUCKET_FIELDS = [
    pytest.param("influx_bucket_raw", "FLEETVIEW_INFLUX_BUCKET_RAW", id="raw"),
    pytest.param("influx_bucket_5m", "FLEETVIEW_INFLUX_BUCKET_5M", id="five-minutes"),
    pytest.param("influx_bucket_1h", "FLEETVIEW_INFLUX_BUCKET_1H", id="one-hour"),
]

# Names Flux cannot carry: each would be interpolated into a string literal as it stands.
_UNRENDERABLE_NAMES = [
    pytest.param('site"raw', id="double-quote"),
    pytest.param("site\\raw", id="backslash"),
    pytest.param("site raw", id="space"),
    pytest.param("site\nraw", id="newline"),
    pytest.param("s" * 65, id="65-characters"),
]

# Names the character class admits, at both ends of the length range.
_RENDERABLE_BUCKET_NAMES = [
    pytest.param("fleetview_raw", id="letters-and-underscore"),
    pytest.param("site-5m.v2", id="dash-and-dot"),
    pytest.param("Site_5M.2026-03", id="digits-and-mixed-case"),
    pytest.param("0", id="one-digit"),
    pytest.param("b" * 64, id="64-characters"),
]

# Organisation names the same character class admits, at both ends of the length range.
_RENDERABLE_ORG_NAMES = [
    pytest.param("fleetview", id="letters"),
    pytest.param("site-5m.v2", id="dash-and-dot"),
    pytest.param("Site_5M.2026-03", id="digits-and-mixed-case"),
    pytest.param("o" * 64, id="64-characters"),
]


def _settings(**overrides: str) -> Settings:
    """Build a valid ``Settings`` from fixed keywords, independent of the process env."""
    values: dict[str, str] = {
        "jwt_secret": _JWT_SECRET,
        "agent_token_pepper": _AGENT_TOKEN_PEPPER,
        "database_url": "postgresql+asyncpg://fleetview@127.0.0.1:20001/fleetview",
        "influx_url": "http://127.0.0.1:20002",
        "influx_token": _INFLUX_TOKEN,
        "influx_org": "fleetview",
    }
    values.update(overrides)
    return Settings(**values)


def test_the_default_bucket_names_validate_and_map_by_resolution() -> None:
    """Plan 0.4.4's bucket names are the defaults, and ``influx_buckets`` keys them."""
    settings = _settings()

    assert settings.influx_buckets == {
        "raw": "fleetview_raw",
        "5m": "fleetview_5m",
        "1h": "fleetview_1h",
    }


@pytest.mark.parametrize("name", _RENDERABLE_BUCKET_NAMES)
def test_a_renderable_bucket_name_is_accepted_verbatim(name: str) -> None:
    """Letters, digits, '_', '-' and '.' are stored unchanged, and mapped by resolution."""
    settings = _settings(
        influx_bucket_raw=name,
        influx_bucket_5m=name,
        influx_bucket_1h=name,
    )

    assert settings.influx_buckets == {"raw": name, "5m": name, "1h": name}


@pytest.mark.parametrize(("field", "env_key"), _BUCKET_FIELDS)
@pytest.mark.parametrize("name", _UNRENDERABLE_NAMES)
def test_an_unrenderable_bucket_name_is_refused_naming_the_key(
    field: str, env_key: str, name: str
) -> None:
    """A name Flux cannot carry fails at construction, naming the key, never echoing it."""
    with pytest.raises(ValidationError) as excinfo:
        _settings(**{field: name})

    message = str(excinfo.value)
    assert env_key in message
    assert name not in message


def test_the_public_rule_returns_the_name_it_accepts() -> None:
    """The one definition of the rule is exported, and returns an accepted name as-is."""
    assert (
        validate_influx_bucket_name("fleetview_raw", "FLEETVIEW_INFLUX_BUCKET_RAW")
        == "fleetview_raw"
    )


@pytest.mark.parametrize("name", _UNRENDERABLE_NAMES)
def test_the_public_rule_raises_a_value_error_naming_the_key(name: str) -> None:
    """``app.influx.queries`` converts this ``ValueError``; it names the key, not the value."""
    with pytest.raises(ValueError) as excinfo:
        validate_influx_bucket_name(name, "FLEETVIEW_INFLUX_BUCKET_5M")

    message = str(excinfo.value)
    assert "FLEETVIEW_INFLUX_BUCKET_5M" in message
    assert "letters, digits" in message
    assert name not in message


@pytest.mark.parametrize("name", _RENDERABLE_ORG_NAMES)
def test_a_renderable_org_name_is_accepted_verbatim(name: str) -> None:
    """Letters, digits, '_', '-' and '.' are stored unchanged as the organisation."""
    assert _settings(influx_org=name).influx_org == name


@pytest.mark.parametrize("name", _UNRENDERABLE_NAMES)
def test_an_unrenderable_org_name_is_refused_naming_the_key(name: str) -> None:
    """An organisation Flux cannot carry fails at construction, naming the key, never echoing it."""
    with pytest.raises(ValidationError) as excinfo:
        _settings(influx_org=name)

    message = str(excinfo.value)
    assert "FLEETVIEW_INFLUX_ORG" in message
    assert name not in message


def test_the_public_org_rule_returns_the_name_it_accepts() -> None:
    """The organisation rule is exported and returns an accepted name as-is."""
    assert validate_influx_org_name("fleetview", "FLEETVIEW_INFLUX_ORG") == "fleetview"


@pytest.mark.parametrize("name", _UNRENDERABLE_NAMES)
def test_the_public_org_rule_raises_a_value_error_naming_the_key(name: str) -> None:
    """``app.influx.tasks`` converts this ``ValueError``; it names the key, not the value."""
    with pytest.raises(ValueError) as excinfo:
        validate_influx_org_name(name, "FLEETVIEW_INFLUX_ORG")

    message = str(excinfo.value)
    assert "FLEETVIEW_INFLUX_ORG" in message
    assert "letters, digits" in message
    assert name not in message
