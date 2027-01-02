"""Unit tests for ``backend/alembic/script.py.mako``: Alembic's revision template.

``alembic revision`` renders the script directory's ``script.py.mako`` into a new
file under ``versions/``, so a script directory without one answers every later schema
change — which AAP 0.1.3 says ships as an Alembic migration — with ``FileNotFoundError``
from Mako and exit code 1. This suite pins the template and the script settings that
drive it without writing a byte into the checkout:

* **A real ``alembic revision`` run against a copy.** The script directory, the
  template and the twelve committed revisions are copied to ``tmp_path`` beside an
  ``alembic.ini`` whose ``script_location`` points at the copy, so the command is the
  real one: Alembic's ``generate_revision``, Mako rendering, the ``file_template``
  filename and the ``down_revision`` resolution against head. The child process
  carries only ``PATH`` — no ``FLEETVIEW_*`` variable at all — because authoring a
  revision reads no application setting (AAP 0.4.7 keeps those values environment
  only).
* **The rendered source is this repository's Python.** It opens with
  ``from __future__ import annotations``, annotates the revision identifiers with PEP
  604 unions over ``collections.abc.Sequence``, spells every identifier as a
  double-quoted literal, and imports ``sqlalchemy`` and ``alembic.op`` only when a body
  uses ``op.``, so the file ``alembic revision`` writes passes ``ruff check`` and
  ``ruff format --check`` (AAP 0.14.2; ``backend/pyproject.toml`` reviews Alembic
  revisions with the rest of ``backend/`` rather than excluding them).
* **The committed chain is unmoved.** ``backend/alembic/versions`` still holds exactly
  the revisions the chain ships today — ``0001``-``0003`` from AAP 0.4.4, then the
  additive ``0004_query_indexes`` and ``0005_hosts_ulid_check``, then
  ``0006_fleet_read_indexes`` and ``0007_agent_version_width``, then
  ``0008_retention_and_alert_indexes`` and ``0009_host_alive_metric``, then
  ``0010_host_status_events_ended_at``, ``0011_alert_event_and_delivery_indexes`` and
  ``0012_log_level_index`` — and ``alembic -c alembic.ini history`` from the real
  checkout still reports ``0012`` as head with no ``FLEETVIEW_*`` variable set.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

# The revisions the chain ships today: 0001-0003 from AAP 0.4.4, 0004 for the query
# indexes, 0005 for the hosts ULID check, 0006 for the fleet-wide read indexes, 0007 for
# the hosts.agent_version width, 0008 for the retention and alert-list indexes, 0009 for
# the host.alive metric in the alert-rule check, 0010 for the host_status_events ended_at
# retention index, 0011 for the alert_events and notification_deliveries instance indexes
# and 0012 for the log_entries level search index. Nothing this suite runs may add another
# file to the checkout's own versions directory.
_COMMITTED_REVISIONS = (
    "0001_initial.py",
    "0002_log_partitions.py",
    "0003_indexes.py",
    "0004_query_indexes.py",
    "0005_hosts_ulid_check.py",
    "0006_fleet_read_indexes.py",
    "0007_agent_version_width.py",
    "0008_retention_and_alert_indexes.py",
    "0009_host_alive_metric.py",
    "0010_host_status_events_ended_at.py",
    "0011_alert_event_and_delivery_indexes.py",
    "0012_log_level_index.py",
)

_BACKEND_ROOT = Path(__file__).resolve().parents[2]
_SCRIPT_DIR = _BACKEND_ROOT / "alembic"
_VERSIONS_DIR = _SCRIPT_DIR / "versions"


def _environment_without_settings() -> dict[str, str]:
    """Return the parent environment with every ``FLEETVIEW_*`` variable removed."""
    return {key: value for key, value in os.environ.items() if not key.startswith("FLEETVIEW_")}


def _run_alembic(
    arguments: list[str], *, cwd: Path, env: dict[str, str]
) -> subprocess.CompletedProcess[str]:
    """Run ``python -m alembic`` with ``arguments`` from ``cwd`` and capture its output."""
    return subprocess.run(  # noqa: S603 - fixed argv against this interpreter, no shell
        [sys.executable, "-m", "alembic", *arguments],
        cwd=cwd,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )


def _scratch_script_copy(tmp_path: Path) -> tuple[Path, Path]:
    """Copy ``backend/alembic`` into ``tmp_path`` and point a scratch ini at the copy.

    ``prepend_sys_path`` carries the real backend root, so ``alembic/env.py`` resolves
    ``app.*`` exactly as it does from ``backend/alembic.ini``. The ini carries only the
    four keys the revision command reads: the template is what these tests judge, and
    the committed file's logging block would configure loggers inside the child.
    """
    script_dir = tmp_path / "alembic"
    shutil.copytree(_SCRIPT_DIR, script_dir, ignore=shutil.ignore_patterns("__pycache__"))
    ini = tmp_path / "alembic.ini"
    # Written verbatim: configparser turns each doubled percent sign into one, which is how
    # backend/alembic.ini spells the same file_template.
    ini.write_text(
        "[alembic]\n"
        f"script_location = {script_dir}\n"
        f"prepend_sys_path = {_BACKEND_ROOT}\n"
        "path_separator = os\n"
        "file_template = %%(rev)s_%%(slug)s\n",
        encoding="utf-8",
    )
    return tmp_path, ini


@pytest.mark.parametrize(
    ("extra_arguments", "expected_identifier_lines"),
    [
        pytest.param(
            [],
            [
                'revision: str = "0013"',
                'down_revision: str | Sequence[str] | None = "0012"',
                "branch_labels: str | Sequence[str] | None = None",
                "depends_on: str | Sequence[str] | None = None",
            ],
            id="plain-revision",
        ),
        pytest.param(
            ["--branch-label", "alpha", "--depends-on", "0001", "--depends-on", "0002"],
            [
                'revision: str = "0013"',
                'down_revision: str | Sequence[str] | None = "0012"',
                'branch_labels: str | Sequence[str] | None = ("alpha",)',
                'depends_on: str | Sequence[str] | None = ("0001", "0002")',
            ],
            id="branch-label-and-depends-on-tuples",
        ),
    ],
)
def test_revision_renders_an_empty_revision_outside_the_checkout(
    tmp_path: Path, extra_arguments: list[str], expected_identifier_lines: list[str]
) -> None:
    """``alembic revision`` exits 0 with only ``PATH`` set and renders valid Python."""
    work_dir, ini = _scratch_script_copy(tmp_path)
    result = _run_alembic(
        ["-c", str(ini), "revision", "-m", "probe", "--rev-id", "0013", *extra_arguments],
        cwd=work_dir,
        env={"PATH": os.environ.get("PATH", "")},
    )

    assert result.returncode == 0, result.stderr
    generated = work_dir / "alembic" / "versions" / "0013_probe.py"
    assert generated.is_file(), sorted(path.name for path in generated.parent.iterdir())
    text = generated.read_text(encoding="utf-8")

    assert text.startswith('"""probe\n')
    assert "from __future__ import annotations\n" in text
    assert "from collections.abc import Sequence\n" in text
    for line in expected_identifier_lines:
        assert line in text
    # An empty revision uses neither `sa.` nor `op.`, so the template's conditional block
    # leaves both imports out: an import nothing uses is a ruff F401 failure.
    assert "import sqlalchemy as sa" not in text
    assert "from alembic import op" not in text
    assert 'def upgrade() -> None:\n    """Upgrade schema."""\n    pass\n' in text
    assert 'def downgrade() -> None:\n    """Downgrade schema."""\n    pass\n' in text
    assert compile(text, str(generated), "exec") is not None

    # The run wrote into the copy alone: no 0013 leaked into the checkout.
    assert not (_VERSIONS_DIR / "0013_probe.py").exists()


def test_the_checkout_versions_directory_holds_only_the_committed_revisions() -> None:
    """``backend/alembic/versions`` is exactly 0001-0012 after any run."""
    assert sorted(path.name for path in _VERSIONS_DIR.glob("*.py")) == list(_COMMITTED_REVISIONS)


def test_history_reports_0012_as_head_without_any_environment() -> None:
    """``alembic -c alembic.ini history`` answers from the real checkout with no settings."""
    result = _run_alembic(
        ["-c", "alembic.ini", "history"],
        cwd=_BACKEND_ROOT,
        env=_environment_without_settings(),
    )

    assert result.returncode == 0, result.stderr
    output = result.stdout + result.stderr
    assert "0011 -> 0012 (head)" in output
    assert "0010 -> 0011" in output
    assert "0009 -> 0010" in output
    assert "0008 -> 0009" in output
    assert "0007 -> 0008" in output
    assert "0006 -> 0007" in output
    assert "0005 -> 0006" in output
    assert "0004 -> 0005" in output
    assert "0003 -> 0004" in output
    assert "0002 -> 0003" in output
    assert "0001 -> 0002" in output
    assert "<base> -> 0001" in output
