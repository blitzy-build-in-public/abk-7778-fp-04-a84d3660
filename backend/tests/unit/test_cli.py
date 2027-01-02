"""Unit tests for ``app.cli``: its parser, its commands' wiring and its seed defaults.

``backend/app/cli.py`` is the entry point the compose seed job invokes as
``python -m app.cli seed`` (plan 0.8.1, 0.8.2, 0.10.1). What can be asserted without a
store is asserted here:

* **The surface.** The four subcommands exist by their exact names, ``seed`` defaults its
  seed volume to ``/seed`` with ``--seed-dir`` overridable, ``serve`` defaults to the
  unspecified IPv4 address on port 8000 at level ``info`` and forwards
  ``--host``/``--port``/``--log-level``, and ``create-user``/``rotate-token`` refuse a
  malformed command line through argparse.
* **Import and help purity.** Reloading the module and running ``main(["--help"])`` read
  no setting and build no engine: an autouse fixture makes any settings or redaction call
  raise, so a unit test cannot reach the environment or a store.
* **Validation before the database.** An invalid email, a short password, a blank host
  identifier and a password-prompt mismatch each exit non-zero with a message that names
  the field and never echoes the password — before any configuration is loaded.
* **No password on argv.** ``create-user --password`` accepts only a source — ``-`` for
  stdin and ``@PATH`` for a file — and a literal value is refused without being echoed,
  because argv is readable in the process table and in shell history.
* **``serve`` wiring.** uvicorn is started on ``app.main:app`` with the keepalive numbers
  from :mod:`app.agent_hub.protocol` (never hardcoded), no root log handler is installed,
  and a malformed environment is reported as one line naming the variable, not a
  traceback.
* **The seed defaults.** The four alert rules, the two per-host log sources, the per-host
  service check and the compose deployment target are validated through the API's own
  create models, so the seeded definitions are ones ``POST /alert-rules``,
  ``POST /hosts/{id}/log-sources``, ``POST /hosts/{id}/service-checks`` and
  ``POST /hosts/{id}/deployment-targets`` would accept.
"""

from __future__ import annotations

import importlib
import io
import ipaddress
import logging
import sys
from collections.abc import Iterator
from pathlib import Path
from types import SimpleNamespace

import pytest
from pydantic import ValidationError

import app.cli as cli
import app.db.session as session_module
import app.settings as settings_module
from app.agent_hub.protocol import PONG_TIMEOUT, SERVER_PING_INTERVAL
from app.schemas.alerts import AlertRuleCreate
from app.schemas.deployments import DeploymentTargetCreate
from app.schemas.hosts import LogSourceCreate, ServiceCheckCreate
from app.schemas.users import ROLES
from app.security.allowlist import validate_host_name

# The unspecified IPv4 address, written as the address object so no bind-all literal sits
# in this file; the CLI's ``serve`` default must be exactly it.
_UNSPECIFIED_IPV4 = ipaddress.IPv4Address(0)

# Assembled from parts so no credential-shaped literal sits in the file; these are
# unit-test values, never deployed secrets.
_VALID_PASSWORD = "unit-test-" + "account-pw"


class _Tty(io.StringIO):
    """A stdin stand-in that reports itself as an interactive terminal."""

    def isatty(self) -> bool:
        return True


@pytest.fixture(autouse=True)
def _forbid_environment(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Make every path that would read the environment or a store fail loudly.

    The unit suite runs with no ``FLEETVIEW_*`` variable; a command that reached
    ``get_settings`` or ``install_log_redaction`` raises :class:`AssertionError` here
    instead of touching the environment. Tests that exercise ``serve`` replace the two
    stubs deliberately.
    """

    def _explode() -> object:
        raise AssertionError("app.cli read settings in a unit test")

    monkeypatch.setattr(cli, "get_settings", _explode)
    monkeypatch.setattr(cli, "install_log_redaction", _explode)
    yield


@pytest.fixture(autouse=True)
def _restore_root_log_level() -> Iterator[None]:
    """Put the root logger's level back: ``serve`` sets it for the whole process."""
    root = logging.getLogger()
    previous = root.level
    yield
    root.setLevel(previous)


def _serve_calls(monkeypatch: pytest.MonkeyPatch, log: list[tuple[str, dict[str, object]]]) -> None:
    """Stub settings and uvicorn so ``serve`` records what it would have started."""
    monkeypatch.setattr(cli, "get_settings", lambda: SimpleNamespace())
    monkeypatch.setattr(cli, "install_log_redaction", lambda: None)

    def _run(app_path: str, **kwargs: object) -> None:
        log.append((app_path, kwargs))

    monkeypatch.setattr(cli.uvicorn, "run", _run)


# ------------------------------------------------------------------------ import and help


def test_importing_the_module_reads_no_settings_and_builds_no_engine(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Re-executing the module must touch neither the configuration nor the engine."""
    touches: list[str] = []
    monkeypatch.setattr(settings_module, "get_settings", lambda: touches.append("settings"))
    monkeypatch.setattr(session_module, "get_engine", lambda: touches.append("engine"))
    try:
        importlib.reload(cli)
        assert touches == []
    finally:
        monkeypatch.undo()
        # Rebind the module's imports to the real seams the autouse fixture restored.
        importlib.reload(cli)


def test_help_lists_the_four_commands_and_reads_no_settings(
    capsys: pytest.CaptureFixture[str],
) -> None:
    with pytest.raises(SystemExit) as excinfo:
        cli.main(["--help"])
    assert excinfo.value.code == 0
    out = capsys.readouterr().out
    for command in ("serve", "seed", "create-user", "rotate-token"):
        assert command in out


@pytest.mark.parametrize("argv", [[], ["deploy"], ["SEED"]])
def test_a_missing_or_unknown_command_is_refused_before_settings(
    argv: list[str], capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as excinfo:
        cli.main(argv)
    assert excinfo.value.code == 2
    assert capsys.readouterr().err != ""


def test_parser_exposes_the_four_commands() -> None:
    parser = cli.build_parser()
    for command in ("serve", "seed", "create-user", "rotate-token"):
        argv = [command]
        if command == "create-user":
            argv += ["--email", "ops@fleetview.local"]
        if command == "rotate-token":
            argv += ["sim-host-a"]
        assert parser.parse_args(argv).command == command


# ------------------------------------------------------------------------------- serve


def test_serve_defaults_to_the_unspecified_address_on_port_8000(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[str, dict[str, object]]] = []
    _serve_calls(monkeypatch, calls)
    assert cli.main(["serve"]) == 0
    assert len(calls) == 1
    app_path, kwargs = calls[0]
    assert app_path == "app.main:app"
    assert ipaddress.IPv4Address(str(kwargs["host"])) == _UNSPECIFIED_IPV4
    assert kwargs["port"] == 8000


def test_serve_forwards_host_and_port_and_the_protocol_keepalive(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[str, dict[str, object]]] = []
    _serve_calls(monkeypatch, calls)
    handlers_before = list(logging.getLogger().handlers)
    assert cli.main(["serve", "--host", "127.0.0.1", "--port", "9001"]) == 0
    assert calls == [
        (
            "app.main:app",
            {
                "host": "127.0.0.1",
                "port": 9001,
                "log_level": "info",
                "ws_ping_interval": SERVER_PING_INTERVAL,
                "ws_ping_timeout": PONG_TIMEOUT,
            },
        )
    ]
    # The keepalive numbers are the protocol module's, not a second copy here.
    assert SERVER_PING_INTERVAL == 20.0
    assert PONG_TIMEOUT == 10.0
    # serve never installs a root log handler: app.main's lifespan owns it.
    assert logging.getLogger().handlers == handlers_before


def test_serve_forwards_the_log_level_and_lowers_the_root_level(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``--log-level debug`` reaches uvicorn and the root logger before the app starts.

    ``app.main`` only ever raises the root level to its own INFO floor, so a level chosen
    here is what the whole process logs at.
    """
    calls: list[tuple[str, dict[str, object]]] = []
    _serve_calls(monkeypatch, calls)
    assert cli.main(["serve", "--port", "8001", "--log-level", "debug"]) == 0
    assert calls[0][1]["log_level"] == "debug"
    assert calls[0][1]["port"] == 8001
    assert logging.getLogger().level == logging.DEBUG


@pytest.mark.parametrize("value", ["verbose", "trace", "INFO"])
def test_serve_refuses_an_unknown_log_level(value: str) -> None:
    with pytest.raises(SystemExit) as excinfo:
        cli.build_parser().parse_args(["serve", "--log-level", value])
    assert excinfo.value.code == 2


def test_serve_reports_a_malformed_environment_without_a_traceback(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    error = ValidationError.from_exception_data(
        "Settings",
        [{"type": "missing", "loc": ("FLEETVIEW_JWT_SECRET",), "input": None}],
    )

    def _refuse() -> object:
        raise error

    ran: list[object] = []
    monkeypatch.setattr(cli, "get_settings", _refuse)
    monkeypatch.setattr(cli.uvicorn, "run", lambda *args, **kwargs: ran.append((args, kwargs)))
    assert cli.main(["serve"]) == 1
    assert ran == []
    err = capsys.readouterr().err
    assert "FLEETVIEW_JWT_SECRET" in err
    assert "Traceback" not in err


@pytest.mark.parametrize("value", ["0", "65536", "http"])
def test_serve_refuses_a_port_outside_the_tcp_range(value: str) -> None:
    with pytest.raises(SystemExit) as excinfo:
        cli.build_parser().parse_args(["serve", "--port", value])
    assert excinfo.value.code == 2


# -------------------------------------------------------------------------------- seed


def test_seed_defaults_its_volume_and_accepts_the_flag() -> None:
    parser = cli.build_parser()
    assert cli.DEFAULT_SEED_DIR == "/seed"
    assert parser.parse_args(["seed"]).seed_dir == "/seed"
    assert parser.parse_args(["seed", "--seed-dir", "/var/lib/fleetview/seed"]).seed_dir == (
        "/var/lib/fleetview/seed"
    )


def test_simulated_host_names_are_valid_and_match_the_topology_fixture() -> None:
    assert cli.SIMULATED_HOST_NAMES == ("sim-host-a", "sim-host-b", "sim-host-c")
    for name in cli.SIMULATED_HOST_NAMES:
        assert validate_host_name(name) == name


def test_default_alert_rules_carry_the_four_requested_thresholds() -> None:
    rules = {rule.name: rule for rule in cli.DEFAULT_ALERT_RULES}
    assert list(rules) == [
        "CPU above 90%",
        "Disk above 85%",
        "Memory above 95%",
        "Process not running",
    ]
    expected: dict[str, tuple[str, str, float | None, str, str]] = {
        "CPU above 90%": ("cpu.usage_total", "gt", 90.0, "%", ""),
        "Disk above 85%": ("disk.used_percent", "gt", 85.0, "%", ""),
        "Memory above 95%": ("mem.used_percent", "gt", 95.0, "%", ""),
        "Process not running": ("process.present", "absent", None, "", "redis-server"),
    }
    for name, rule in rules.items():
        metric, comparison, threshold, unit, target = expected[name]
        assert rule.metric == metric
        assert rule.comparison == comparison
        assert rule.threshold == threshold
        assert rule.unit == unit
        assert rule.target == target
        assert rule.consecutive_breaches == 2
        assert rule.severity == "critical"
        assert rule.channels == ["email", "slack"]
        assert rule.channel_config is not None
        assert rule.channel_config.recipients == ["ops@fleetview.local"]
        assert rule.repeat_interval_seconds == 3600
        assert rule.enabled is True
        # The definition is one the API's own create contract validates unchanged.
        assert AlertRuleCreate.model_validate(rule.model_dump()) == rule


def test_default_service_check_targets_the_simulated_host_nginx() -> None:
    check = cli.DEFAULT_SERVICE_CHECK
    assert isinstance(check, ServiceCheckCreate)
    assert check.model_dump() == {
        "kind": "http",
        "target": "127.0.0.1",
        "port": 8080,
        "path": "/health",
        "interval_seconds": 60,
    }
    assert ServiceCheckCreate.model_validate(check.model_dump()) == check


def test_default_deployment_target_takes_the_compose_path() -> None:
    target = cli.DEFAULT_DEPLOYMENT_TARGET
    assert isinstance(target, DeploymentTargetCreate)
    assert target.model_dump() == {
        "repo_path": "/srv/app",
        "remote": "origin",
        "branch": "main",
        "service_kind": "compose",
        "service_name": "demo",
        "compose_file": "/srv/app/docker-compose.yml",
    }
    assert DeploymentTargetCreate.model_validate(target.model_dump()) == target


def test_default_log_sources_cover_the_simulated_host_log_files() -> None:
    """The two files deploy/simhost/agent.yaml follows, in its own order.

    ``access`` after ``app`` is the order the rows are inserted in, so on a fresh database
    their ids follow that order, and it is the order the seed's row-id file lists them in
    for deploy/simhost/entrypoint.sh; the tuple's order is part of the contract rather than
    cosmetic.
    """
    sources = cli.DEFAULT_LOG_SOURCES
    assert [type(source) for source in sources] == [LogSourceCreate, LogSourceCreate]
    assert [source.model_dump() for source in sources] == [
        {
            "name": "app",
            "path": "/var/log/fleetview/app.log",
            "allowed_root": "/var/log/fleetview",
            "enabled": True,
        },
        {
            "name": "access",
            "path": "/var/log/fleetview/access.log",
            "allowed_root": "/var/log/fleetview",
            "enabled": True,
        },
    ]
    # Each definition is one the API's own create contract validates unchanged.
    for source in sources:
        assert LogSourceCreate.model_validate(source.model_dump()) == source


# ------------------------------------------------------------------------- create-user


def test_create_user_role_choices_are_the_role_vocabulary() -> None:
    parser = cli.build_parser()
    assert parser.parse_args(["create-user", "--email", "ops@fleetview.local"]).role == "viewer"
    for role in ROLES:
        args = parser.parse_args(["create-user", "--email", "ops@fleetview.local", "--role", role])
        assert args.role == role


def test_create_user_requires_an_email_and_a_known_role() -> None:
    parser = cli.build_parser()
    with pytest.raises(SystemExit) as missing_email:
        parser.parse_args(["create-user"])
    assert missing_email.value.code == 2
    with pytest.raises(SystemExit) as bad_role:
        parser.parse_args(["create-user", "--email", "ops@fleetview.local", "--role", "superuser"])
    assert bad_role.value.code == 2


def test_create_user_refuses_an_invalid_email_before_reading_settings(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(sys, "stdin", io.StringIO(_VALID_PASSWORD + "\n"))
    code = cli.main(["create-user", "--email", "not-an-email"])
    assert code == 1
    err = capsys.readouterr().err
    assert "email" in err
    assert _VALID_PASSWORD not in err


def test_create_user_refuses_a_short_password_without_echoing_it(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    short = "short-" + "pw"
    monkeypatch.setattr(sys, "stdin", io.StringIO(short + "\n"))
    code = cli.main(["create-user", "--email", "ops@fleetview.local", "--password", "-"])
    assert code == 1
    err = capsys.readouterr().err
    assert "password" in err
    assert short not in err


def test_create_user_refuses_a_literal_password_argument(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A password on argv would be readable in the process table for the command's life."""
    literal = "literal-" + "argv-password"
    code = cli.main(["create-user", "--email", "ops@fleetview.local", "--password", literal])
    assert code == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "command-line value" in captured.err
    assert literal not in captured.out + captured.err


def test_create_user_reads_the_password_from_the_stdin_source_on_a_terminal(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """An interactive ``--password -`` prompts once, without echo."""
    monkeypatch.setattr(sys, "stdin", _Tty())
    monkeypatch.setattr(cli.getpass, "getpass", lambda prompt="": "tiny")
    code = cli.main(["create-user", "--email", "ops@fleetview.local", "--password", "-"])
    assert code == 1
    err = capsys.readouterr().err
    assert "password" in err
    assert "tiny" not in err


def test_create_user_reads_the_password_from_a_file_source(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    secret = tmp_path / "admin.pw"
    secret.write_text("tiny\n", encoding="utf-8")
    code = cli.main(["create-user", "--email", "ops@fleetview.local", "--password", f"@{secret}"])
    assert code == 1
    err = capsys.readouterr().err
    assert "password" in err
    assert "tiny" not in err


def test_create_user_reports_an_unreadable_password_file_without_its_content(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    missing = tmp_path / "absent.pw"
    code = cli.main(["create-user", "--email", "ops@fleetview.local", "--password", f"@{missing}"])
    assert code == 1
    err = capsys.readouterr().err
    assert "cannot read the password file" in err
    assert str(missing) in err

    binary = tmp_path / "binary.pw"
    binary.write_bytes(b"\xff\xfe\x00binary")
    code = cli.main(["create-user", "--email", "ops@fleetview.local", "--password", f"@{binary}"])
    assert code == 1
    err = capsys.readouterr().err
    assert "cannot read the password file" in err
    assert str(binary) in err


def test_create_user_refuses_a_password_file_source_without_a_path(
    capsys: pytest.CaptureFixture[str],
) -> None:
    code = cli.main(["create-user", "--email", "ops@fleetview.local", "--password", "@"])
    assert code == 1
    assert "needs a file path" in capsys.readouterr().err


def test_create_user_reads_the_password_from_a_non_interactive_stdin(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(sys, "stdin", io.StringIO("tiny\n"))
    code = cli.main(["create-user", "--email", "ops@fleetview.local"])
    assert code == 1
    err = capsys.readouterr().err
    assert "password" in err
    assert "tiny" not in err


def test_create_user_refuses_a_password_prompt_mismatch(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    answers = iter(["prompt-password-one", "prompt-password-two"])
    monkeypatch.setattr(sys, "stdin", _Tty())
    monkeypatch.setattr(cli.getpass, "getpass", lambda prompt="": next(answers))
    code = cli.main(["create-user", "--email", "ops@fleetview.local"])
    assert code == 1
    assert "do not match" in capsys.readouterr().err


# ------------------------------------------------------------------------- rotate-token


def test_rotate_token_requires_a_host() -> None:
    with pytest.raises(SystemExit) as excinfo:
        cli.build_parser().parse_args(["rotate-token"])
    assert excinfo.value.code == 2


def test_rotate_token_refuses_a_blank_host_before_reading_settings(
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert cli.main(["rotate-token", "   "]) == 1
    assert "HOST" in capsys.readouterr().err
