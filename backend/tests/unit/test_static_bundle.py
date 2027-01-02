"""Unit tests for ``app.static_bundle``: the probe every SPA caller resolves the bundle with.

The module decides which directory the dashboard is served from, and both the SPA catch-all
in ``app.main`` and the health report in ``app.api.routes_system`` call it, so its rules are
pinned here: candidates are searched in order, the returned path is always resolved, and a
missing path, a regular file or a dangling symlink is not a bundle.
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from app import static_bundle


def test_checkout_static_dir_is_the_repositorys_frontend_dist() -> None:
    """The checkout candidate is derived from this package's own location, not the cwd."""
    repository = Path(static_bundle.__file__).absolute().parents[2]

    assert static_bundle.checkout_static_dir() == repository / "frontend" / "dist"


def test_checkout_static_dir_names_the_path_without_touching_the_disk(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Naming the checkout candidate is safe on the event loop.

    ``app.main`` and ``app.api.routes_system`` build the candidate list on the event loop
    before handing it to a worker thread (plan 0.14.1), so this must not resolve the path:
    a ``resolve()`` here would issue ``lstat``/``readlink`` syscalls on the loop for every
    ``GET /api/v1/system/health``.
    """
    expected = static_bundle.checkout_static_dir()

    def refuse(*_args: object, **_kwargs: object) -> object:
        raise AssertionError("checkout_static_dir touched the filesystem")

    monkeypatch.setattr(Path, "resolve", refuse)
    monkeypatch.setattr(Path, "stat", refuse)
    monkeypatch.setattr(Path, "is_dir", refuse)
    monkeypatch.setattr(os, "lstat", refuse)
    monkeypatch.setattr(os, "readlink", refuse)

    assert static_bundle.checkout_static_dir() == expected


def test_find_bundle_root_returns_the_first_candidate_it_finds(tmp_path: Path) -> None:
    """The search order decides which bundle wins when both directories exist."""
    runtime = tmp_path / "runtime"
    checkout = tmp_path / "checkout"
    runtime.mkdir()
    checkout.mkdir()

    assert static_bundle.find_bundle_root((runtime, checkout)) == runtime.resolve()
    assert static_bundle.find_bundle_root((checkout, runtime)) == checkout.resolve()


def test_find_bundle_root_skips_a_missing_candidate_and_returns_the_next(tmp_path: Path) -> None:
    """A native run finds the checkout build when the runtime image's path is absent."""
    checkout = tmp_path / "checkout"
    checkout.mkdir()

    root = static_bundle.find_bundle_root((tmp_path / "runtime-absent", checkout))

    assert root == checkout.resolve()


def test_find_bundle_root_answers_none_when_no_candidate_holds_a_bundle(tmp_path: Path) -> None:
    """No directory at all is reported as no bundle, which is what the health report reads."""
    candidates = (tmp_path / "runtime-absent", tmp_path / "checkout-absent")

    assert static_bundle.find_bundle_root(candidates) is None


@pytest.mark.parametrize(
    "kind",
    [
        pytest.param("missing", id="missing-path"),
        pytest.param("file", id="regular-file"),
        pytest.param("dangling-symlink", id="dangling-symlink"),
    ],
)
def test_resolve_static_dir_rejects_anything_but_an_existing_directory(
    tmp_path: Path, kind: str
) -> None:
    """A file or a broken link at the bundle path is not a bundle."""
    path = tmp_path / "bundle"
    if kind == "file":
        path.write_text("not a bundle", encoding="utf-8")
    elif kind == "dangling-symlink":
        path.symlink_to(tmp_path / "missing-target")

    assert static_bundle.resolve_static_dir(path) is None


def test_resolve_static_dir_returns_a_directory_resolved(tmp_path: Path) -> None:
    """A symlink to the bundle directory answers with the directory it points at."""
    real = tmp_path / "real"
    real.mkdir()
    link = tmp_path / "link"
    link.symlink_to(real, target_is_directory=True)

    assert static_bundle.resolve_static_dir(link) == real.resolve()


def test_find_bundle_root_skips_a_candidate_that_is_a_regular_file(tmp_path: Path) -> None:
    """A regular file at the runtime path does not stop the search reaching the checkout."""
    runtime = tmp_path / "runtime"
    runtime.write_text("not a bundle", encoding="utf-8")
    checkout = tmp_path / "checkout"
    checkout.mkdir()

    assert static_bundle.find_bundle_root((runtime, checkout)) == checkout.resolve()
