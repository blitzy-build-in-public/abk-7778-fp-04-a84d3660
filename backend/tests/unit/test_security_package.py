"""Unit tests for the ``app.security`` package marker.

``app.security`` was the only backend subpackage without an ``__init__.py``: the other
eight carry a marker with a docstring and an empty ``__all__``, while this one resolved as
a PEP 420 namespace package, with ``__file__`` ``None`` and no docstring, and any packaging
step enumerating packages (``find_packages()``) would have omitted every security module.
The marker is also import-free — it reads no environment and pulls no sibling module — so
``import app.security`` cannot put an import cycle in front of ``app.main``.
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import app.security


def test_security_is_a_regular_package_with_a_marker_module() -> None:
    assert app.security.__file__ is not None
    assert app.security.__file__.endswith(os.path.join("security", "__init__.py"))


def test_marker_documents_the_package() -> None:
    assert app.security.__doc__ is not None
    assert app.security.__doc__.strip()


def test_marker_exports_nothing() -> None:
    assert app.security.__all__ == []


def test_import_builds_nothing_and_pulls_in_no_sibling_module() -> None:
    backend_root = Path(__file__).resolve().parents[2]
    environment = {
        key: value for key, value in os.environ.items() if not key.startswith("FLEETVIEW_")
    }
    script = (
        "import sys\n"
        "import app.security\n"
        "pulled = sorted(name for name in sys.modules if name.startswith('app.security.'))\n"
        "assert pulled == [], pulled\n"
        "assert 'app.settings' not in sys.modules, 'imported app.settings'\n"
        "assert app.security.__all__ == [], app.security.__all__\n"
        "print('ok')\n"
    )
    result = subprocess.run(  # noqa: S603 - fixed argv against this interpreter, no shell
        [sys.executable, "-c", script],
        cwd=backend_root,
        env=environment,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "ok"
