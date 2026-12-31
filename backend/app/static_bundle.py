"""Where the built dashboard bundle is found: the one probe every SPA caller shares.

The dashboard is a Vite build that the backend serves as static files, and it lives in one
of two places depending on how the process was started:

* **``/app/static`` — the runtime image.** ``backend/Dockerfile`` builds ``frontend/`` in
  its node stage and copies ``frontend/dist`` to ``./static`` in the runtime stage, so that
  directory holds the bundle inside the composed stack.
* **The checkout's ``frontend/dist`` — a native run.** A backend started straight from the
  repository (``uvicorn app.main:app`` or ``python -m app.cli serve`` from ``backend/``)
  has no ``/app/static``; it serves the same build from the sibling ``frontend/dist`` that
  ``npm run build`` writes. The path is derived from this module's own location rather than
  from the working directory, so it names the same directory whichever one the process was
  started in.

The search order is fixed in code and not configurable: plan 0.4.7 enumerates every
environment variable this process reads and adds none for the bundle, so the runtime
image's copy is always preferred and the checkout build is the fallback.
:mod:`app.services.health` resolves the bundle through :func:`find_bundle_root` once per
application for both health surfaces and ``app.main`` reuses that cached answer for the SPA
catch-all, so ``GET /healthz``, ``GET /api/v1/system/health`` and the SPA catch-all always
agree on whether a bundle exists.

:func:`resolve_static_dir` and :func:`find_bundle_root` touch the filesystem, so a caller runs
them in a worker thread (plan 0.14.1 has no blocking call on the event loop).
:func:`checkout_static_dir` only names a path — it takes this module's own location and walks
two parents up with pure string work — so evaluating the candidate list costs the event loop
no syscall and a caller may do it inline before handing the list to the worker thread. The
path is computed per call rather than at import because ``app.main`` promises that importing
it reads no setting and no data file.
"""

from __future__ import annotations

from collections.abc import Iterable
from pathlib import Path
from typing import Final

__all__ = [
    "RUNTIME_STATIC_DIR",
    "checkout_static_dir",
    "find_bundle_root",
    "resolve_static_dir",
]

#: Where the built dashboard lives inside the runtime image. A fixed path and not a
#: setting: plan 0.4.7 enumerates every environment variable this process reads and adds
#: none for the bundle, so the Dockerfile copies the SPA build here.
RUNTIME_STATIC_DIR: Final[Path] = Path("/app/static")

#: The bundle's path below the repository root: the directory ``npm run build`` writes in
#: ``frontend/``, which sits beside ``backend/`` in the checkout.
_CHECKOUT_BUNDLE_PARTS: Final[tuple[str, str]] = ("frontend", "dist")


def checkout_static_dir() -> Path:
    """Return the checkout's dashboard build directory, ``<repo>/frontend/dist``.

    Computed per call rather than held in a module constant, so importing ``app.main``
    touches nothing. :meth:`Path.absolute` returns an already-absolute ``__file__`` as it is
    — the usual case for an imported module — so this names the path with no ``lstat`` or
    ``readlink`` syscall and is safe to call on the event loop; resolving symlinks is
    :func:`resolve_static_dir`'s job, in the worker thread. The repository root is this
    module's own grandparent — ``<repo>/backend/app/static_bundle.py`` — so the answer does
    not depend on the working directory a process started in.
    """
    repo_root = Path(__file__).absolute().parents[2]
    return repo_root.joinpath(*_CHECKOUT_BUNDLE_PARTS)


def resolve_static_dir(directory: Path) -> Path | None:
    """Return ``directory`` resolved, or ``None`` when there is no bundle there.

    Resolution is strict, so a missing path or a dangling symlink answers ``None`` rather
    than a path, and the result must be a directory: a regular file at the bundle path is
    not a bundle either.
    """
    try:
        resolved = directory.resolve(strict=True)
    except (OSError, RuntimeError, ValueError):
        return None
    return resolved if resolved.is_dir() else None


def find_bundle_root(candidates: Iterable[Path]) -> Path | None:
    """Return the first candidate that holds a bundle, resolved, or ``None``.

    The order of ``candidates`` is the search order: the first directory that exists wins,
    and a candidate that is missing, unresolvable or a regular file is skipped.
    """
    for candidate in candidates:
        resolved = resolve_static_dir(candidate)
        if resolved is not None:
            return resolved
    return None
