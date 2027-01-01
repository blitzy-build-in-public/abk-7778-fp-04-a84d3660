"""Unit tests for the host-action audit trail in ``app.services.audit``.

``app.services.audit`` is the single writer of ``host_actions`` rows (plan 0.7.2) and the
reader behind ``GET /host-actions`` (plan 0.7.3), and plan 0.4.3 fixes what such a row may
carry: the actor, the host, the verb, a digest of the arguments, the outcome and the duration —
never the request payload that produced it. The module's own docstrings are the specification
this suite pins, without a database, a network or an event loop beyond the one pytest-asyncio
provides:

* the exported surface, the closed verb vocabulary of ``KNOWN_ACTIONS`` and the three-value
  outcome vocabulary are asserted directly, and every refusal ``record`` makes is an
  ``AppError(validation_error)`` raised before a row reaches the caller's session;
* ``args_digest`` is the SHA-256 of the canonical JSON of the arguments, equal across
  processes so two executions of one action correlate, and different when a value differs;
* ``args_summary`` is a bounded, credential-masked rendering: keys sorted, credential-shaped
  keys masked without inspecting their value, each value capped at 64 characters and the whole
  rendering capped at 200 with an ellipsis that counts inside the bound;
* ``record`` adds one row and flushes it inside the caller's unit of work — it never commits
  and never opens a session — storing the digest, the summary, the redacted error text and the
  caller's duration, and logging identifiers only;
* ``list_actions`` builds one statement over the outer-joined ``hosts`` and ``users`` tables
  with a half-open ``[start, stop)`` window, a page size it refuses rather than clamps and
  the keyset cursor on ``(started_at, id)``, and projects every row through the read
  contract.

The session is a fake that records the rows and statements it is given: the persistence itself
belongs to the integration suite, which owns a real PostgreSQL instance.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import subprocess
import sys
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta, timezone, tzinfo
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from sqlalchemy.dialects import postgresql

from app.db.models import ActionResult, Host, HostAction, User
from app.schemas.audit import HostActionRead
from app.schemas.common import AppError, ErrorCode
from app.security.allowlist import encode_cursor, validate_cursor
from app.services import audit
from app.services.audit import (
    KNOWN_ACTIONS,
    args_digest,
    args_summary,
    list_actions,
    record,
    record_denied,
)

# The checkout's backend root, used as the working directory of the subprocess that proves the
# argument digest is not salted or hash-randomised.
BACKEND_ROOT = Path(__file__).resolve().parents[2]

HOST_ID = "01ARZ3NDEKTSV4RRFFQ69G5FAV"
NOW = datetime(2026, 3, 1, 10, 0, tzinfo=UTC)
NAIVE_NOW = datetime(2026, 3, 1, 10, 0)
PLUS_TWO = timezone(timedelta(hours=2))

# The nine verbs the agent's allowlist exposes (plan 0.4.3): the closed set an audit row can
# name.
EXPECTED_ACTIONS = [
    "container.logs",
    "container.restart",
    "container.start",
    "container.stop",
    "deploy.rollback",
    "deploy.run",
    "image.pull",
    "logs.read",
    "terminal.session",
]

# Rule statements the service raises with. They name the rule rather than the offending value,
# so a secret-shaped argument cannot travel into the response or the log.
_ACTION_RULE = "action must be one of the audited verbs in KNOWN_ACTIONS"
_RESULT_RULE = "result must be one of 'ok', 'error' or 'denied'"
_ACTOR_RULE = "actor must be a user id, a flushed User row or None"
_HOST_RULE = "host must be a host id or a Host row with an identifier"
_MAX_LENGTH_RULE = "max_length must be at least 1"

# The twelve columns the list statement projects, and therefore the whole field set of a row it
# returns: no field of the read contract can carry the raw arguments.
PAGE_FIELDS = (
    "id",
    "host_id",
    "host_name",
    "user_id",
    "user_email",
    "action",
    "args_summary",
    "args_digest",
    "result",
    "error",
    "started_at",
    "duration_ms",
)

# Credential-shaped values are assembled at run time so no literal secret sits in this file.
# None of them is a real credential.
_DSN_PASSWORD = "unit-" + "dsn-" + "password"
_DSN = "postgresql+asyncpg://fleetview:" + _DSN_PASSWORD + "@db:5432/fleetview"
_BEARER_VALUE = "Bearer " + "unit" + "-bearer-" + "value"
_STUB_WEBHOOK = "https://hooks.slack" + ".com/services/" + "T00000000" + "/B00000000/" + "X" * 24


class _NoOffset(tzinfo):
    """A ``tzinfo`` that reports no UTC offset, which Python's ``datetime`` treats as naive."""

    def utcoffset(self, dt: datetime | None) -> None:
        return None

    def dst(self, dt: datetime | None) -> None:
        return None

    def tzname(self, dt: datetime | None) -> str:
        return "NOOFFSET"


class _FakeResult:
    """The ``.all()`` surface ``list_actions`` reads off a statement's result."""

    def __init__(self, rows: Sequence[SimpleNamespace]) -> None:
        self._rows = list(rows)

    def all(self) -> list[SimpleNamespace]:
        return list(self._rows)


class _FakeSession:
    """A stand-in for ``AsyncSession`` that records what the service hands it.

    It offers exactly the three calls the module makes — ``add``, ``flush`` and ``execute`` —
    and deliberately no ``commit``, so a service that committed would raise here rather than
    pass silently. ``flush`` gives each new row an id, as the identity column does after a real
    INSERT, which is what ``record`` returns.
    """

    def __init__(self, rows: Sequence[SimpleNamespace] = ()) -> None:
        self.added: list[HostAction] = []
        self.statements: list[Any] = []
        self.flushes = 0
        self._rows = list(rows)
        self._next_id = 1

    def add(self, row: HostAction) -> None:
        self.added.append(row)

    async def flush(self) -> None:
        self.flushes += 1
        for row in self.added:
            if row.id is None:
                row.id = self._next_id
                self._next_id += 1

    async def execute(self, statement: Any) -> _FakeResult:
        self.statements.append(statement)
        return _FakeResult(self._rows)


def _record_kwargs(**overrides: object) -> dict[str, Any]:
    """The keyword arguments of one valid ``record`` call, with ``overrides`` applied."""
    kwargs: dict[str, Any] = {
        "actor": 7,
        "host": HOST_ID,
        "action": "container.restart",
        "args": {"container": "web-1"},
        "result": "ok",
        "error": None,
        "now": NOW,
    }
    kwargs.update(overrides)
    return kwargs


def _page_row(**overrides: object) -> SimpleNamespace:
    """One joined row of the list statement: the projection's twelve labelled columns."""
    columns: dict[str, object] = {
        "id": 9,
        "host_id": HOST_ID,
        "host_name": "sim-a",
        "user_id": 7,
        "user_email": "ops@fleetview.test",
        "action": "container.restart",
        "args_summary": "container=web-1",
        "args_digest": args_digest({"container": "web-1"}),
        "result": "ok",
        "error": None,
        "started_at": NOW,
        "duration_ms": 1_250,
    }
    columns.update(overrides)
    return SimpleNamespace(**columns)


def _literal_sql(session: _FakeSession) -> str:
    """The one statement the service executed, as a single line of literal SQL.

    ``literal_binds`` renders the bound parameters where they are used, so the assertions read
    the filter values and the page size exactly as PostgreSQL would receive them.
    """
    assert len(session.statements) == 1
    statement = session.statements[0]
    compiled = statement.compile(
        dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}
    )
    return " ".join(str(compiled).split())


# --------------------------------------------------------------------- exported surface


def test_the_module_exports_the_audit_surface() -> None:
    assert audit.__all__ == [
        "KNOWN_ACTIONS",
        "args_digest",
        "args_summary",
        "list_actions",
        "record",
        "record_denied",
    ]
    for name in audit.__all__:
        assert getattr(audit, name) is not None


def test_known_actions_is_the_closed_verb_vocabulary() -> None:
    assert KNOWN_ACTIONS is audit.KNOWN_ACTIONS
    assert isinstance(KNOWN_ACTIONS, frozenset)
    assert sorted(KNOWN_ACTIONS) == EXPECTED_ACTIONS


# ----------------------------------------------------------------------- args_digest


def test_args_digest_is_the_sha256_of_the_canonical_json() -> None:
    args = {"host": HOST_ID, "count": 2, "at": "2026-03-01T10:00:00Z"}
    canonical = '{"at":"2026-03-01T10:00:00Z","count":2,"host":"01ARZ3NDEKTSV4RRFFQ69G5FAV"}'

    digest = args_digest(args)

    assert digest == hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    assert len(digest) == 64
    assert digest == digest.lower()
    assert args_digest({}) == hashlib.sha256(b"{}").hexdigest()


def test_args_digest_ignores_key_order_and_changes_with_a_value() -> None:
    one = args_digest({"container": "web-1", "force": True})
    reordered = args_digest({"force": True, "container": "web-1"})
    changed = args_digest({"container": "web-2", "force": True})

    assert one == reordered
    assert one != changed


def test_args_digest_renders_a_non_json_value_through_str() -> None:
    moment = datetime(2026, 3, 1, 10, 0, tzinfo=UTC)
    canonical = json.dumps({"when": str(moment)}, sort_keys=True, separators=(",", ":"))

    assert args_digest({"when": moment}) == hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    assert canonical == '{"when":"2026-03-01 10:00:00+00:00"}'


@pytest.mark.parametrize("hash_seed", ["0", "12345", "4294967295"])
def test_args_digest_is_identical_in_a_fresh_interpreter(hash_seed: str) -> None:
    args = {"host": HOST_ID, "revision": "9f1c2ab"}
    script = (
        "import json, sys\n"
        "from app.services.audit import args_digest\n"
        "print(args_digest(json.loads(sys.argv[1])))\n"
    )
    environment = {
        key: value for key, value in os.environ.items() if not key.startswith("FLEETVIEW_")
    }
    environment["PYTHONHASHSEED"] = hash_seed

    result = subprocess.run(  # noqa: S603 - fixed argv against this interpreter, no shell
        [sys.executable, "-c", script, json.dumps(args)],
        cwd=BACKEND_ROOT,
        env=environment,
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == args_digest(args)


# ---------------------------------------------------------------------- args_summary


def test_args_summary_of_no_arguments_is_empty() -> None:
    assert args_summary({}) == ""


@pytest.mark.parametrize(
    ("args", "expected"),
    [
        pytest.param({"b": 2, "a": 1}, "a=1, b=2", id="keys-sorted"),
        pytest.param({"count": 2, "flag": True, "absent": None}, "absent=None, count=2, flag=True"),
        pytest.param({"container": "web-1"}, "container=web-1", id="string-value"),
        pytest.param({1: "one", "b": "two"}, "1=one, b=two", id="key-stringified"),
    ],
)
def test_args_summary_renders_sorted_key_value_pairs(args: dict[Any, Any], expected: str) -> None:
    assert args_summary(args) == expected


@pytest.mark.parametrize(
    "key",
    [
        "token",
        "api_token",
        "PASSWORD",
        "client_secret",
        "webhook_url",
        "Authorization",
        "Cookie",
        "session_cookie",
    ],
)
def test_args_summary_masks_a_credential_key_without_inspecting_its_value(key: str) -> None:
    assert args_summary({key: "plain-looking-value"}) == f"{key}=***"


def test_args_summary_masks_a_credential_shaped_value_under_a_plain_key() -> None:
    assert args_summary({"url": _STUB_WEBHOOK}) == "url=***"
    assert args_summary({"header": _BEARER_VALUE}) == "header=***"
    assert args_summary({"dsn": _DSN}) == "dsn=postgresql+asyncpg://fleetview:***@db:5432/fleetview"


def test_args_summary_caps_a_value_at_64_characters() -> None:
    assert args_summary({"k": "x" * 64}) == "k=" + "x" * 64

    capped = args_summary({"k": "x" * 500})

    assert capped == "k=" + "x" * 63 + "…"
    assert len(capped) == len("k=") + 64


def test_args_summary_caps_the_whole_rendering_at_200_characters() -> None:
    args = {f"key{index:02d}": "v" * 10 for index in range(40)}
    rendering = ", ".join(f"key{index:02d}={'v' * 10}" for index in range(40))

    summary = args_summary(args)

    # The ellipsis counts inside the bound: 199 characters of the rendering plus it.
    assert summary == rendering[:199] + "…"
    assert len(summary) == 200


def test_args_summary_leaves_a_rendering_of_exactly_200_characters_intact() -> None:
    args = {"a": "x" * 64, "b": "y" * 64, "c": "z" * 62}
    rendering = "a=" + "x" * 64 + ", b=" + "y" * 64 + ", c=" + "z" * 62
    assert len(rendering) == 200

    assert args_summary(args) == rendering


@pytest.mark.parametrize(
    ("max_length", "expected"),
    [
        pytest.param(1, "…", id="single-character-bound"),
        pytest.param(5, "a=1,…", id="short-bound"),
        pytest.param(6, "a=1, …", id="bound-cuts-a-pair"),
        pytest.param(10, "a=1, b=2,…", id="bound-cuts-a-part"),
        pytest.param(14, "a=1, b=2, c=3", id="bound-is-exact"),
        pytest.param(20, "a=1, b=2, c=3", id="bound-is-slack"),
    ],
)
def test_args_summary_truncates_the_rendering_to_max_length(max_length: int, expected: str) -> None:
    summary = args_summary({"a": 1, "b": 2, "c": 3}, max_length=max_length)

    assert summary == expected
    assert len(summary) <= max_length


@pytest.mark.parametrize("max_length", [0, -1, -200])
def test_args_summary_refuses_a_max_length_below_one(max_length: int) -> None:
    with pytest.raises(AppError) as excinfo:
        args_summary({"a": 1}, max_length=max_length)

    assert excinfo.value.code is ErrorCode.validation_error
    assert excinfo.value.status_code == 400
    assert excinfo.value.message == _MAX_LENGTH_RULE
    assert excinfo.value.details == {}


def test_args_summary_replaces_a_character_postgresql_cannot_store() -> None:
    summary = args_summary({"name": "bad\udcffname"})

    assert summary == "name=bad?name"
    assert summary.encode("utf-8").decode("utf-8") == summary


# ------------------------------------------------------------------ record: vocabulary


@pytest.mark.parametrize("verb", sorted(EXPECTED_ACTIONS))
async def test_record_accepts_every_known_action(verb: str) -> None:
    session = _FakeSession()

    await record(session, **_record_kwargs(action=verb))

    assert len(session.added) == 1
    assert session.added[0].action == verb


@pytest.mark.parametrize("result", sorted(member.value for member in ActionResult))
async def test_record_accepts_every_outcome_the_column_allows(result: str) -> None:
    session = _FakeSession()

    await record(session, **_record_kwargs(result=result))

    assert len(session.added) == 1
    assert session.added[0].result == result


def test_the_outcome_vocabulary_is_the_three_column_values() -> None:
    assert sorted(member.value for member in ActionResult) == ["denied", "error", "ok"]


async def test_record_refuses_an_unknown_action_and_lists_the_allowed_verbs() -> None:
    session = _FakeSession()

    with pytest.raises(AppError) as excinfo:
        await record(session, **_record_kwargs(action="container.explode"))

    assert excinfo.value.code is ErrorCode.validation_error
    assert excinfo.value.message == _ACTION_RULE
    assert excinfo.value.details == {"allowed": EXPECTED_ACTIONS}
    assert session.added == []
    assert session.flushes == 0


async def test_record_refuses_an_unknown_result_and_lists_the_allowed_outcomes() -> None:
    session = _FakeSession()

    with pytest.raises(AppError) as excinfo:
        await record(session, **_record_kwargs(result="failed"))

    assert excinfo.value.code is ErrorCode.validation_error
    assert excinfo.value.message == _RESULT_RULE
    assert excinfo.value.details == {"allowed": ["denied", "error", "ok"]}
    assert session.added == []
    assert session.flushes == 0


# ----------------------------------------------------------------- record: bad arguments


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        pytest.param({"now": NAIVE_NOW}, "now must be a timezone-aware datetime", id="naive-now"),
        pytest.param(
            {"now": datetime(2026, 3, 1, 10, 0, tzinfo=_NoOffset())},
            "now must be a timezone-aware datetime",
            id="now-without-offset",
        ),
        pytest.param(
            {"started_at": NAIVE_NOW},
            "started_at must be a timezone-aware datetime",
            id="naive-started-at",
        ),
        pytest.param(
            {"started_at": datetime(2026, 3, 1, 10, 0, tzinfo=_NoOffset())},
            "started_at must be a timezone-aware datetime",
            id="started-at-without-offset",
        ),
        pytest.param({"actor": True}, _ACTOR_RULE, id="actor-true"),
        pytest.param({"actor": False}, _ACTOR_RULE, id="actor-false"),
        pytest.param({"actor": 0}, _ACTOR_RULE, id="actor-zero"),
        pytest.param({"actor": -3}, _ACTOR_RULE, id="actor-negative"),
        pytest.param({"actor": "7"}, _ACTOR_RULE, id="actor-string"),
        pytest.param({"actor": 7.0}, _ACTOR_RULE, id="actor-float"),
        pytest.param({"actor": User(email="ops@fleetview.test")}, _ACTOR_RULE, id="unflushed-user"),
        pytest.param({"host": ""}, _HOST_RULE, id="host-empty"),
        pytest.param({"host": "   "}, _HOST_RULE, id="host-blank"),
        pytest.param({"host": None}, _HOST_RULE, id="host-none"),
        pytest.param({"host": 123}, _HOST_RULE, id="host-not-a-string"),
        pytest.param({"host": Host(name="sim-a")}, _HOST_RULE, id="unflushed-host"),
    ],
)
async def test_record_refuses_an_unusable_argument_without_writing_a_row(
    overrides: dict[str, object], message: str
) -> None:
    session = _FakeSession()

    with pytest.raises(AppError) as excinfo:
        await record(session, **_record_kwargs(**overrides))

    assert excinfo.value.code is ErrorCode.validation_error
    assert excinfo.value.status_code == 400
    assert excinfo.value.message == message
    assert excinfo.value.details == {}
    assert session.added == []
    assert session.flushes == 0
    assert session.statements == []


# ---------------------------------------------------------------------- record: the row


async def test_record_adds_one_flushed_row_carrying_the_audit_fields() -> None:
    session = _FakeSession()
    host = Host(id=HOST_ID, name="sim-a")
    actor = User(id=7, email="ops@fleetview.test")
    started_at = datetime(2026, 3, 1, 11, 59, 58, tzinfo=PLUS_TWO)
    args = {"container": "web-1", "api_token": "s3cr3t-" + "value"}

    action_id = await record(
        session,
        actor=actor,
        host=host,
        action="container.restart",
        args=args,
        result="ok",
        error=None,
        started_at=started_at,
        duration_ms=1_250,
        now=NOW,
    )

    assert action_id == 1
    assert session.flushes == 1
    assert len(session.added) == 1
    row = session.added[0]
    assert isinstance(row, HostAction)
    assert row.host_id == HOST_ID
    assert row.user_id == 7
    assert row.action == "container.restart"
    assert row.args_digest == args_digest(args)
    assert row.args_summary == "api_token=***, container=web-1"
    assert row.result == "ok"
    assert row.error is None
    assert row.started_at == datetime(2026, 3, 1, 9, 59, 58, tzinfo=UTC)
    assert row.duration_ms == 1_250
    # The row has no column and no attribute for the payload it describes.
    assert not hasattr(row, "args")


async def test_record_accepts_a_platform_originated_action_with_no_actor() -> None:
    session = _FakeSession()

    await record(session, **_record_kwargs(actor=None, action="deploy.run"))

    assert session.added[0].user_id is None


async def test_record_defaults_started_at_to_now_and_keeps_the_callers_duration() -> None:
    """``duration_ms`` is the caller's number: the default 0 is not derived from the window.

    The service promises a caller-supplied millisecond count floored at zero, with ``None`` for
    an action that has not finished — not a difference between ``started_at`` and ``now`` — so
    an action that started five seconds ago still records 0 when the caller measured nothing.
    """
    defaulted = _FakeSession()
    await record(defaulted, **_record_kwargs(now=NOW))
    assert defaulted.added[0].started_at == NOW
    assert defaulted.added[0].duration_ms == 0

    elapsed = _FakeSession()
    await record(elapsed, **_record_kwargs(started_at=NOW - timedelta(seconds=5), now=NOW))
    assert elapsed.added[0].started_at == NOW - timedelta(seconds=5)
    assert elapsed.added[0].duration_ms == 0


async def test_record_uses_the_current_utc_time_when_the_caller_gives_no_clock() -> None:
    session = _FakeSession()
    before = datetime.now(UTC)

    await record(session, **_record_kwargs(now=None))

    after = datetime.now(UTC)
    row = session.added[0]
    assert row.started_at.tzinfo is not None
    assert row.started_at.utcoffset() == timedelta(0)
    assert before <= row.started_at <= after


async def test_record_stores_both_timestamps_as_the_utc_instant_meant() -> None:
    session = _FakeSession()
    now = datetime(2026, 3, 1, 12, 0, 5, tzinfo=PLUS_TWO)
    started_at = datetime(2026, 3, 1, 11, 59, 58, tzinfo=PLUS_TWO)

    await record(session, **_record_kwargs(started_at=started_at, now=now))

    row = session.added[0]
    assert row.started_at == datetime(2026, 3, 1, 9, 59, 58, tzinfo=UTC)
    assert row.started_at.utcoffset() == timedelta(0)


async def test_record_records_an_unfinished_action_with_a_null_duration() -> None:
    session = _FakeSession()

    await record(session, **_record_kwargs(action="terminal.session", duration_ms=None))

    assert session.added[0].duration_ms is None


@pytest.mark.parametrize(
    ("duration_ms", "expected"),
    [
        pytest.param(0, 0, id="zero"),
        pytest.param(1_250, 1_250, id="positive"),
        pytest.param(-1, 0, id="negative-one"),
        pytest.param(-90_000, 0, id="negative-large"),
    ],
)
async def test_record_floors_the_duration_at_zero(duration_ms: int, expected: int) -> None:
    session = _FakeSession()

    await record(session, **_record_kwargs(duration_ms=duration_ms))

    assert session.added[0].duration_ms == expected


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        pytest.param(
            f"dial failed for {_DSN}",
            "dial failed for postgresql+asyncpg://fleetview:***@db:5432/fleetview",
            id="dsn-password",
        ),
        pytest.param(
            "agent refused: Authorization: " + _BEARER_VALUE,
            "agent refused: Authorization: ***",
            id="bearer-header",
        ),
        pytest.param(
            f"webhook {_STUB_WEBHOOK} answered 500",
            "webhook *** answered 500",
            id="webhook-url",
        ),
    ],
)
async def test_record_redacts_the_error_text_before_storing_it(error: str, expected: str) -> None:
    session = _FakeSession()

    await record(session, **_record_kwargs(result="error", error=error))

    stored = session.added[0].error
    assert stored == expected
    assert "***" in stored
    assert _DSN_PASSWORD not in stored
    assert _STUB_WEBHOOK not in stored


async def test_record_stores_an_error_text_it_can_encode() -> None:
    session = _FakeSession()

    await record(session, **_record_kwargs(result="error", error="refused: bad\udcffname"))

    stored = session.added[0].error
    assert stored == "refused: bad?name"
    assert stored.encode("utf-8").decode("utf-8") == stored


async def test_record_logs_identifiers_only_and_never_the_arguments(
    caplog: pytest.LogCaptureFixture,
) -> None:
    session = _FakeSession()
    secret = "s3cr3t-" + "argument-" + "value"
    caplog.set_level(logging.DEBUG, logger="app.services.audit")

    await record(
        session,
        **_record_kwargs(args={"container": "web-1", "api_token": secret}, duration_ms=1_250),
    )

    messages = [entry.getMessage() for entry in caplog.records]
    assert len(messages) == 1
    line = messages[0]
    assert "action=container.restart" in line
    assert f"host_id={HOST_ID}" in line
    assert "user_id=7" in line
    assert "result=ok" in line
    assert "duration_ms=1250" in line
    assert secret not in line
    assert "web-1" not in line
    assert caplog.records[0].host_id == HOST_ID
    assert caplog.records[0].action == "container.restart"


# ------------------------------------------------------------------------ record_denied


@pytest.mark.parametrize(
    ("actor", "expected_user_id"),
    [
        pytest.param(None, None, id="platform-originated"),
        pytest.param(4, 4, id="named-user"),
    ],
)
async def test_record_denied_stores_a_zero_duration_refusal(
    actor: int | None, expected_user_id: int | None
) -> None:
    session = _FakeSession()

    action_id = await record_denied(
        session,
        actor=actor,
        host=HOST_ID,
        action="image.pull",
        args={"image": "nginx:1.27"},
        reason="image reference refused by the agent allowlist",
        now=NOW,
    )

    assert action_id == 1
    assert session.flushes == 1
    row = session.added[0]
    assert row.result == "denied"
    assert row.duration_ms == 0
    assert row.user_id == expected_user_id
    assert row.action == "image.pull"
    assert row.host_id == HOST_ID
    assert row.started_at == NOW
    assert row.args_summary == "image=nginx:1.27"
    assert row.args_digest == args_digest({"image": "nginx:1.27"})
    assert row.error == "image reference refused by the agent allowlist"


async def test_record_denied_redacts_a_reason_that_carries_a_credential() -> None:
    session = _FakeSession()

    await record_denied(
        session,
        actor=4,
        host=HOST_ID,
        action="logs.read",
        args={"path": "/var/log/nginx/access.log"},
        reason="backfill refused: " + _BEARER_VALUE,
    )

    stored = session.added[0].error
    assert stored == "backfill refused: ***"
    assert _BEARER_VALUE not in stored


async def test_record_denied_refuses_an_action_outside_the_vocabulary() -> None:
    session = _FakeSession()

    with pytest.raises(AppError) as excinfo:
        await record_denied(
            session,
            actor=None,
            host=HOST_ID,
            action="host.reboot",
            args={},
            reason="refused",
        )

    assert excinfo.value.code is ErrorCode.validation_error
    assert excinfo.value.details == {"allowed": EXPECTED_ACTIONS}
    assert session.added == []


# ------------------------------------------------------------------------ list_actions


async def test_list_actions_selects_the_joined_projection_without_a_filter() -> None:
    session = _FakeSession()

    items, next_cursor = await list_actions(session)

    assert items == []
    assert next_cursor is None
    sql = _literal_sql(session)
    assert " WHERE " not in sql
    assert "INNER JOIN" not in sql
    assert (
        "FROM host_actions LEFT OUTER JOIN hosts ON hosts.id = host_actions.host_id "
        "LEFT OUTER JOIN users ON users.id = host_actions.user_id" in sql
    )
    assert sql.endswith("ORDER BY host_actions.started_at DESC, host_actions.id DESC LIMIT 200")
    assert "hosts.name AS host_name" in sql
    assert "users.email AS user_email" in sql


async def test_list_actions_applies_every_filter_it_is_given() -> None:
    session = _FakeSession()
    start = datetime(2026, 3, 1, 12, 0, tzinfo=PLUS_TWO)
    stop = datetime(2026, 3, 1, 13, 0, tzinfo=PLUS_TWO)
    cursor = encode_cursor(NOW, 9)

    await list_actions(
        session,
        host_id=HOST_ID,
        user_id=7,
        action="deploy.run",
        start=start,
        stop=stop,
        limit=3,
        cursor=cursor,
    )

    sql = _literal_sql(session)
    assert (
        "WHERE host_actions.host_id = '01ARZ3NDEKTSV4RRFFQ69G5FAV' "
        "AND host_actions.user_id = 7 "
        "AND host_actions.action = 'deploy.run' "
        "AND host_actions.started_at >= '2026-03-01 10:00:00+00:00' "
        "AND host_actions.started_at < '2026-03-01 11:00:00+00:00' "
        "AND (host_actions.started_at, host_actions.id) < ('2026-03-01 10:00:00+00:00', 9)" in sql
    )
    assert sql.endswith("ORDER BY host_actions.started_at DESC, host_actions.id DESC LIMIT 3")


@pytest.mark.parametrize(
    ("limit", "expected"),
    [
        pytest.param(1, 1, id="at-minimum"),
        pytest.param(200, 200, id="default"),
        pytest.param(500, 500, id="at-maximum"),
    ],
)
async def test_list_actions_uses_a_page_size_inside_its_bound(limit: int, expected: int) -> None:
    session = _FakeSession()

    await list_actions(session, limit=limit)

    assert _literal_sql(session).endswith(f"LIMIT {expected}")


@pytest.mark.parametrize(
    ("limit", "message"),
    [
        pytest.param(0, "limit must be between 1 and 500", id="below-minimum"),
        pytest.param(-10, "limit must be between 1 and 500", id="negative"),
        pytest.param(501, "limit must be between 1 and 500", id="above-maximum"),
        pytest.param(100_000, "limit must be between 1 and 500", id="far-above-maximum"),
        pytest.param(True, "limit must be an integer", id="bool"),
        pytest.param("10", "limit must be an integer", id="non-integer"),
    ],
)
async def test_list_actions_refuses_a_page_size_outside_its_bound(limit: Any, message: str) -> None:
    """The page bound is a refusal: an out-of-range size is never silently resized."""
    session = _FakeSession()

    with pytest.raises(AppError) as excinfo:
        await list_actions(session, limit=limit)

    assert excinfo.value.code is ErrorCode.validation_error
    assert excinfo.value.message == message
    assert session.statements == []


async def test_list_actions_returns_a_cursor_only_for_a_full_page() -> None:
    full = _FakeSession(rows=[_page_row(id=9, started_at=NOW)])
    short = _FakeSession(rows=[_page_row(id=9, started_at=NOW)])

    _, next_cursor = await list_actions(full, limit=1)
    _, last_cursor = await list_actions(short, limit=2)

    assert next_cursor is not None
    assert validate_cursor(next_cursor) == (NOW, 9)
    assert last_cursor is None


async def test_list_actions_cursors_on_the_last_row_of_the_page() -> None:
    first = _page_row(id=11, started_at=NOW)
    second = _page_row(id=10, started_at=NOW - timedelta(seconds=1))
    session = _FakeSession(rows=[first, second])

    items, next_cursor = await list_actions(session, limit=2)

    assert [item.id for item in items] == [11, 10]
    assert next_cursor is not None
    assert validate_cursor(next_cursor) == (NOW - timedelta(seconds=1), 10)


async def test_list_actions_projects_each_row_through_the_read_contract() -> None:
    session = _FakeSession(rows=[_page_row(), _page_row(id=8, host_name=None, user_email=None)])

    items, _ = await list_actions(session)

    assert all(isinstance(item, HostActionRead) for item in items)
    # The projection carries the joined display fields and no field that could hold a payload.
    assert tuple(items[0].model_dump()) == PAGE_FIELDS
    assert items[0].host_name == "sim-a"
    assert items[0].user_email == "ops@fleetview.test"
    assert items[0].args_summary == "container=web-1"
    assert items[0].result == "ok"
    assert items[0].duration_ms == 1_250
    assert items[1].host_name is None
    assert items[1].user_email is None


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        pytest.param(
            {"start": NAIVE_NOW},
            "start must be a timezone-aware datetime",
            id="naive-start",
        ),
        pytest.param(
            {"stop": NAIVE_NOW}, "stop must be a timezone-aware datetime", id="naive-stop"
        ),
        pytest.param(
            {"start": datetime(2026, 3, 1, 10, 0, tzinfo=_NoOffset())},
            "start must be a timezone-aware datetime",
            id="start-without-offset",
        ),
    ],
)
async def test_list_actions_refuses_a_window_bound_that_is_not_timezone_aware(
    overrides: dict[str, object], message: str
) -> None:
    session = _FakeSession(rows=[_page_row()])

    with pytest.raises(AppError) as excinfo:
        await list_actions(session, **overrides)

    assert excinfo.value.code is ErrorCode.validation_error
    assert excinfo.value.message == message
    assert session.statements == []


async def test_list_actions_refuses_a_cursor_it_did_not_issue() -> None:
    session = _FakeSession(rows=[_page_row()])

    with pytest.raises(AppError) as excinfo:
        await list_actions(session, cursor="not-a-cursor-this-api-issued")

    assert excinfo.value.code is ErrorCode.invalid_cursor
    assert session.statements == []
