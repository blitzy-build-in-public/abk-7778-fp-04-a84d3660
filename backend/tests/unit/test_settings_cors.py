"""Unit tests for the ``FLEETVIEW_CORS_ORIGINS`` validation in ``app.settings``.

Plan 0.4.7 gives the setting the startup validation "URL parses": a malformed
entry must fail at process start naming the variable, and an accepted origin is
stored in the canonical form a browser sends in its ``Origin`` header — lower-case
scheme and host, an explicit port kept, an IPv6 literal bracketed and no trailing
slash — because the application compares the stored origin with that header.
"""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from app.settings import Settings

# Assembled from parts so no long credential-shaped literal sits in the file;
# the values only need to clear the 32-character floor the model enforces.
_JWT_SECRET = "cors-unit" + "-secret" * 4
_AGENT_TOKEN_PEPPER = "cors-unit" + "-pepper" * 4
_INFLUX_TOKEN = "cors-unit" + "-token" * 4

_MALFORMED_ORIGINS = [
    "not a url",
    "http://",
    "ftp://example.com",
    "http://localhost:8000/path",
    "http://localhost:8000/?a=1",
    "http://localhost:8000/#frag",
    "http://user:pw@localhost:8000",
    "http://localhost:abc",
    "http://localhost:99999",
    "http://local host",
    "*",
    "null",
    "localhost:8000",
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


@pytest.mark.parametrize("raw", ["", "   ", ",", " , , "])
def test_blank_value_yields_no_origins(raw: str) -> None:
    settings = _settings(cors_origins=raw)
    assert settings.cors_origins == ""
    assert settings.cors_origin_list == []


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("http://localhost:8000", "http://localhost:8000"),
        ("http://localhost:8000/", "http://localhost:8000"),
        ("HTTP://LocalHost:8000", "http://localhost:8000"),
        ("https://EXAMPLE.com:443/", "https://example.com:443"),
        ("http://[::1]:9000/", "http://[::1]:9000"),
        ("https://app.example.com", "https://app.example.com"),
        (
            "  https://app.example.com , http://localhost:5173/ ",
            "https://app.example.com,http://localhost:5173",
        ),
    ],
)
def test_origin_canonicalised_for_browser_origin_header(raw: str, expected: str) -> None:
    settings = _settings(cors_origins=raw)
    assert settings.cors_origins == expected
    assert settings.cors_origin_list == expected.split(",")


@pytest.mark.parametrize("entry", _MALFORMED_ORIGINS)
def test_malformed_origin_rejected_without_echo(entry: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        _settings(cors_origins=entry)
    message = str(excinfo.value)
    assert "FLEETVIEW_CORS_ORIGINS" in message
    assert entry not in message


def test_mixed_valid_and_malformed_value_rejected() -> None:
    with pytest.raises(ValidationError) as excinfo:
        _settings(cors_origins="not a url,  ,, http://ok:1")
    assert "FLEETVIEW_CORS_ORIGINS" in str(excinfo.value)
