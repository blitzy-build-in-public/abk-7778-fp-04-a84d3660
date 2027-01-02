"""Unit tests for the backend fixture layer's DSN resolution in ``tests/conftest.py``.

CI and the documented local run export only ``FLEETVIEW_DATABASE_URL``, pointing at a
PostgreSQL whose database is ``fleetview``, so the fixtures have to resolve that DSN when
neither test-only variable is set. Otherwise the first test that requests ``db_session``
falls through to the built-in ``fleetview_test`` DSN, which neither CI's service container
nor the documented local run creates, and ``_probe_database`` raises ``RuntimeError``.

These cases pin the precedence order the module's comment, tuple and docstrings state —
``FLEETVIEW_TEST_DATABASE_URL``, then ``TEST_DATABASE_URL``, then
``FLEETVIEW_DATABASE_URL``, then the built-in default — together with the blank-value
handling around it, and that a run exporting nothing reports no configured DSN at all, so
the integration modules keep skipping themselves as README.md and the Makefile state.

The ``base_env`` cases drive the session fixture itself, because it is what publishes the
resolved DSN into the environment the integration modules read: a run that exported
nothing must leave ``FLEETVIEW_DATABASE_URL`` empty there, or those modules connect to the
built-in test database instead of skipping and a unit-only run fails without PostgreSQL.
"""

from __future__ import annotations

import os
from collections.abc import Iterator
from contextlib import contextmanager

import pytest

from tests.conftest import (
    _DATABASE_URL_VARIABLES,
    _DEFAULT_TEST_DSN,
    _configured_database_url,
    _resolve_test_database_url,
    base_env,
)

# Assembled at run time so no credential-shaped literal sits in the file; these are DSNs
# for servers the unit suite never contacts.
_PASSWORD = "unit-" + "conftest-" + "pw"

# The test-only names and the product's own DSN, as the documented run exports them.
_DATABASE_VARIABLES = (
    "FLEETVIEW_TEST_DATABASE_URL",
    "TEST_DATABASE_URL",
    "FLEETVIEW_DATABASE_URL",
)

_DEDICATED = f"postgresql+asyncpg://fleetview:{_PASSWORD}@127.0.0.1:5432/fleetview_test"
_CI = f"postgresql+asyncpg://fleetview:{_PASSWORD}@127.0.0.1:5432/fleetview"
_LOCAL = f"postgresql+asyncpg://fleetview:{_PASSWORD}@localhost:5433/fleetview"


@pytest.fixture(autouse=True)
def _clear_database_variables(monkeypatch: pytest.MonkeyPatch) -> None:
    """Start every case from no database variable at all.

    ``base_env`` is session-scoped and autouse, so ``FLEETVIEW_DATABASE_URL`` is already
    pinned by the time a case runs; the resolver reads the process environment, so each
    case clears all three names first.
    """
    for variable in _DATABASE_VARIABLES:
        monkeypatch.delenv(variable, raising=False)


def test_database_variables_are_listed_in_the_documented_precedence_order() -> None:
    """The tuple the resolver loops over names all three variables, most specific first."""
    assert _DATABASE_URL_VARIABLES == _DATABASE_VARIABLES


@pytest.mark.parametrize(
    ("exported", "expected"),
    [
        pytest.param(
            {
                "FLEETVIEW_TEST_DATABASE_URL": _DEDICATED,
                "TEST_DATABASE_URL": _LOCAL,
                "FLEETVIEW_DATABASE_URL": _CI,
            },
            _DEDICATED,
            id="test-only-variable-wins-over-both",
        ),
        pytest.param(
            {"TEST_DATABASE_URL": _LOCAL, "FLEETVIEW_DATABASE_URL": _CI},
            _LOCAL,
            id="test-database-url-wins-over-the-product-dsn",
        ),
        pytest.param(
            {"FLEETVIEW_DATABASE_URL": _CI},
            _CI,
            id="ci-and-documented-run-dsn-is-consulted",
        ),
        pytest.param({}, _DEFAULT_TEST_DSN, id="nothing-exported-uses-the-built-in-test-dsn"),
    ],
)
def test_resolver_consults_variables_in_precedence_order(
    monkeypatch: pytest.MonkeyPatch,
    exported: dict[str, str],
    expected: str,
) -> None:
    """The first non-blank variable in the tuple wins; an empty environment uses the default."""
    for variable, value in exported.items():
        monkeypatch.setenv(variable, value)
    assert _resolve_test_database_url() == expected


def test_configured_database_url_reports_none_when_nothing_is_exported() -> None:
    """The integration modules' skip rests on this: a run that exported nothing has no DSN."""
    assert _configured_database_url() is None


def test_configured_database_url_returns_the_first_exported_variable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Only what the run exported counts; the built-in default never stands in for it."""
    monkeypatch.setenv("TEST_DATABASE_URL", f"  {_LOCAL}\n")
    monkeypatch.setenv("FLEETVIEW_DATABASE_URL", _CI)
    assert _configured_database_url() == _LOCAL


def test_resolver_ignores_blank_values_and_strips_the_winner(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A whitespace-only variable counts as unset and the selected DSN arrives stripped."""
    monkeypatch.setenv("FLEETVIEW_TEST_DATABASE_URL", "   ")
    monkeypatch.setenv("TEST_DATABASE_URL", "\n")
    monkeypatch.setenv("FLEETVIEW_DATABASE_URL", f"  {_CI}\n")
    assert _resolve_test_database_url() == _CI


@contextmanager
def _base_env_session() -> Iterator[None]:
    """Enter the session-scoped ``base_env`` fixture and leave through its own teardown.

    ``base_env`` is autouse and session-scoped, so requesting it by name yields the value
    the fixture produced long before any case runs. Calling the function behind the fixture
    is what lets a case observe its setup, and closing the generator runs the ``finally``
    block that puts the environment back as it found it.
    """
    session = base_env._get_wrapped_function()()
    next(session)
    try:
        yield
    finally:
        session.close()


@pytest.mark.parametrize(
    ("exported", "expected"),
    [
        pytest.param({}, None, id="nothing-exported"),
        pytest.param({"FLEETVIEW_DATABASE_URL": "   "}, "   ", id="blank-value"),
    ],
)
def test_base_env_invents_no_database_url_for_the_session(
    monkeypatch: pytest.MonkeyPatch, exported: dict[str, str], expected: str | None
) -> None:
    """The integration modules skip on an empty value: the fixture must not fill one in.

    A value the fixture manufactured here would also be the built-in ``fleetview_test`` DSN,
    which no run that exported nothing has started a PostgreSQL for.
    """
    for variable, value in exported.items():
        monkeypatch.setenv(variable, value)
    with _base_env_session():
        assert os.environ.get("FLEETVIEW_DATABASE_URL") == expected


@pytest.mark.parametrize(
    ("variable", "exported"),
    [
        pytest.param("FLEETVIEW_TEST_DATABASE_URL", _DEDICATED, id="test-only-variable"),
        pytest.param("TEST_DATABASE_URL", _LOCAL, id="test-database-url"),
    ],
)
def test_base_env_publishes_an_exported_test_database_url(
    monkeypatch: pytest.MonkeyPatch, variable: str, exported: str
) -> None:
    """An exported test DSN is what the integration modules read, and teardown removes it."""
    monkeypatch.setenv(variable, exported)
    with _base_env_session():
        assert os.environ["FLEETVIEW_DATABASE_URL"] == exported
    assert os.environ.get("FLEETVIEW_DATABASE_URL") is None


def test_base_env_keeps_the_database_url_the_operator_exported(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An exported product DSN stands: neither a test-only variable nor the default wins."""
    monkeypatch.setenv("FLEETVIEW_DATABASE_URL", _CI)
    monkeypatch.setenv("FLEETVIEW_TEST_DATABASE_URL", _DEDICATED)
    with _base_env_session():
        assert os.environ["FLEETVIEW_DATABASE_URL"] == _CI
