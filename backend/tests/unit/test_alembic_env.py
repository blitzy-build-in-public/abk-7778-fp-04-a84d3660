"""Unit tests for ``backend/alembic/env.py``: the migration runner's DSN-only path.

``alembic -c alembic.ini upgrade head`` is the first step of the backend container's
entrypoint (plan 0.4.1) and the one-off a restore runs before the new database is
usable. The runner resolves its URL from ``FLEETVIEW_DATABASE_URL`` alone through
:func:`app.settings.database_url_from_env`, so a PostgreSQL-only migration no longer
demands the JWT secret, the agent-token pepper and the InfluxDB coordinates a
migration never reads (plan 0.4.7), and every failure — a missing variable as much
as a refused connection — leaves through the one redacted
``database migration failed: ...`` line:

* **The helper the runtime shares.** ``database_url_from_env`` returns the DSN when
  it is the asyncpg URL the engine is built from, and raises ``ValueError`` naming
  ``FLEETVIEW_DATABASE_URL`` for a blank or non-``postgresql+asyncpg://`` value
  without echoing the value, whose userinfo holds the database password. The
  ``Settings`` validator raises the byte-identical message, because both call the
  one ``_require_async_dsn`` rule.
* **Offline SQL needs the DSN and nothing else.** ``alembic upgrade head --sql``
  exits 0 with only ``FLEETVIEW_DATABASE_URL`` in the child's environment and emits
  the DDL of every revision from ``0001`` to head, and the DSN password appears
  in neither stream.
* **The guarded failure line.** With no DSN the command exits non-zero on
  ``database migration failed: FLEETVIEW_DATABASE_URL is not set``, not on a pydantic
  ``ValidationError`` naming the unrelated settings; with a non-PostgreSQL DSN it
  exits non-zero on the shared scheme rule, again with the password absent.

Every command runs in a subprocess so the parent suite's ``sys.modules`` and
``os.environ`` are untouched; the child carries only ``PATH`` plus the one variable
the case needs.
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest
from pydantic import ValidationError

from app.settings import Settings, database_url_from_env

# The checkout's backend root, used as the working directory of every alembic run: the
# committed alembic.ini resolves script_location and prepend_sys_path from its own path.
_BACKEND_ROOT = Path(__file__).resolve().parents[2]

# Credential-shaped values are assembled at run time so no literal secret sits in the file.
_DB_PASSWORD = "unit-" + "alembic-" + "pw"
_USER = "fleetview"
_DSN = f"postgresql+asyncpg://{_USER}:{_DB_PASSWORD}@127.0.0.1:5432/fleetview"
_PLAIN_DSN = f"postgresql://{_USER}:{_DB_PASSWORD}@127.0.0.1:5432/fleetview"
_MYSQL_DSN = f"mysql://{_USER}:{_DB_PASSWORD}@127.0.0.1:3306/fleetview"

# The two refusal lines ``database_url_from_env`` raises, verbatim.
_NOT_SET_ERROR = "FLEETVIEW_DATABASE_URL is not set"
_SCHEME_ERROR = (
    "FLEETVIEW_DATABASE_URL must start with 'postgresql+asyncpg://'; "
    "the async engine is created from it"
)

# Values long enough to clear the 32-character floors ``Settings`` enforces on the
# variables a migration must not demand.
_JWT_SECRET = "alembic-unit" + "-secret" * 4
_AGENT_TOKEN_PEPPER = "alembic-unit" + "-pepper" * 4
_INFLUX_TOKEN = "alembic-unit" + "-token" * 4


@pytest.fixture(autouse=True)
def _isolated_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """No ``FLEETVIEW_*`` variable from the host environment reaches a test."""
    for key in list(os.environ):
        if key.startswith("FLEETVIEW_"):
            monkeypatch.delenv(key, raising=False)


def _environment(**variables: str) -> dict[str, str]:
    """Return the minimal child environment: ``PATH`` plus the variables a case needs.

    Nothing else is inherited, so a passing run proves the command needed no other
    ``FLEETVIEW_*`` value — and no ``.env`` lookup that a host variable could hide.
    """
    return {"PATH": os.environ.get("PATH", ""), **variables}


def _run_alembic(arguments: list[str], *, env: dict[str, str]) -> subprocess.CompletedProcess[str]:
    """Run ``python -m alembic`` from ``backend/`` and capture its output."""
    return subprocess.run(  # noqa: S603 - fixed argv against this interpreter, no shell
        [sys.executable, "-m", "alembic", "-c", "alembic.ini", *arguments],
        cwd=_BACKEND_ROOT,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )


def _settings(**overrides: str) -> Settings:
    """Build a valid ``Settings`` from fixed keywords, independent of the process env."""
    values: dict[str, str] = {
        "jwt_secret": _JWT_SECRET,
        "agent_token_pepper": _AGENT_TOKEN_PEPPER,
        "database_url": _DSN,
        "influx_url": "http://127.0.0.1:8086",
        "influx_token": _INFLUX_TOKEN,
        "influx_org": "fleetview",
    }
    values.update(overrides)
    return Settings(**values)


# --- The helper shared with the runtime ------------------------------------------


def test_database_url_from_env_reads_only_the_database_variable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The DSN arrives stripped, with no other ``FLEETVIEW_*`` value set."""
    monkeypatch.setenv("FLEETVIEW_DATABASE_URL", f"  {_DSN}\n")
    assert database_url_from_env() == _DSN


@pytest.mark.parametrize(
    ("value", "expected_message"),
    [
        pytest.param(None, _NOT_SET_ERROR, id="unset"),
        pytest.param("", _NOT_SET_ERROR, id="empty"),
        pytest.param("   \n", _NOT_SET_ERROR, id="blank"),
        pytest.param(_PLAIN_DSN, _SCHEME_ERROR, id="postgres-scheme-without-asyncpg"),
        pytest.param(_MYSQL_DSN, _SCHEME_ERROR, id="another-store"),
    ],
)
def test_database_url_from_env_refuses_naming_the_variable_and_never_the_value(
    monkeypatch: pytest.MonkeyPatch, value: str | None, expected_message: str
) -> None:
    if value is not None:
        monkeypatch.setenv("FLEETVIEW_DATABASE_URL", value)
    with pytest.raises(ValueError) as raised:
        database_url_from_env()

    message = str(raised.value)
    assert message == expected_message
    assert _DB_PASSWORD not in message


@pytest.mark.parametrize(
    "value",
    [
        pytest.param(_PLAIN_DSN, id="postgres-scheme-without-asyncpg"),
        pytest.param(_MYSQL_DSN, id="another-store"),
    ],
)
def test_settings_applies_the_same_dsn_rule_message(value: str) -> None:
    """``Settings`` keeps the exact refusal text now that the rule is a shared helper."""
    with pytest.raises(ValidationError) as raised:
        _settings(database_url=value)

    message = str(raised.value)
    assert _SCHEME_ERROR in message
    assert _DB_PASSWORD not in message


# --- The guarded command line path ------------------------------------------------


def test_upgrade_head_sql_needs_only_the_database_url_and_keeps_the_password_out() -> None:
    """``upgrade head --sql`` exits 0 with just the DSN and emits every revision to head."""
    result = _run_alembic(
        ["upgrade", "head", "--sql"],
        env=_environment(FLEETVIEW_DATABASE_URL=_DSN),
    )

    assert result.returncode == 0, result.stderr
    output = result.stdout + result.stderr
    assert "CREATE TABLE hosts (" in result.stdout
    assert "CREATE INDEX ix_log_entries_ts_search" in result.stdout
    assert "CREATE UNIQUE INDEX uq_alert_instances_open" in result.stdout
    assert "CREATE INDEX ix_hosts_last_report_at" in result.stdout
    assert "CREATE INDEX ix_services_health_events_service_created" in result.stdout
    assert "CREATE INDEX ix_deployments_started" in result.stdout
    assert "CONSTRAINT ck_hosts_id_ulid CHECK" in result.stdout
    assert "CREATE INDEX ix_log_entries_ts_id" in result.stdout
    assert "CREATE INDEX ix_host_status_events_started" in result.stdout
    assert "CREATE INDEX ix_alert_instances_started" in result.stdout
    assert "CREATE INDEX ix_alert_instances_host_started" in result.stdout
    assert "CREATE INDEX ix_alert_instances_resolved_at" in result.stdout
    assert "CREATE INDEX ix_notification_deliveries_sent_at" in result.stdout
    assert "CREATE INDEX ix_notification_state_last_sent_at" in result.stdout
    assert "CREATE INDEX ix_services_health_events_created_at" in result.stdout
    assert "CREATE INDEX ix_job_runs_started_at" in result.stdout
    assert "CREATE INDEX ix_host_status_events_ended_at" in result.stdout
    assert "CREATE INDEX ix_alert_events_instance_id" in result.stdout
    assert "CREATE INDEX ix_alert_events_event_type" in result.stdout
    assert "CREATE INDEX ix_notification_deliveries_instance_id" in result.stdout
    assert "ALTER TABLE hosts ALTER COLUMN agent_version TYPE VARCHAR(64)" in result.stdout
    assert "ALTER TABLE alert_rules DROP CONSTRAINT ck_alert_rules_metric_allowed" in result.stdout
    assert "version_num='0005'" in result.stdout
    assert "version_num='0007'" in result.stdout
    assert "version_num='0009'" in result.stdout
    assert "version_num='0010'" in result.stdout
    assert "version_num='0011'" in result.stdout
    assert _DB_PASSWORD not in output


def test_upgrade_head_sql_without_the_database_url_reports_only_the_settings_guard() -> None:
    """A missing DSN fails on the redacted line, not on a pydantic ``ValidationError``."""
    result = _run_alembic(["upgrade", "head", "--sql"], env=_environment())

    assert result.returncode != 0
    assert f"database migration failed: {_NOT_SET_ERROR}" in result.stderr
    assert "ValidationError" not in result.stderr
    assert "FLEETVIEW_JWT_SECRET" not in result.stderr
    assert "FLEETVIEW_INFLUX" not in result.stderr


def test_upgrade_head_sql_with_a_non_postgresql_dsn_reports_the_redacted_rule() -> None:
    """A malformed DSN fails on the shared scheme rule with the password absent."""
    result = _run_alembic(
        ["upgrade", "head", "--sql"],
        env=_environment(FLEETVIEW_DATABASE_URL=_MYSQL_DSN),
    )

    assert result.returncode != 0
    assert f"database migration failed: {_SCHEME_ERROR}" in result.stderr
    assert _DB_PASSWORD not in result.stdout + result.stderr
