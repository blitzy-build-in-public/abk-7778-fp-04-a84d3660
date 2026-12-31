"""Unit tests for ``app.services.presence``: the agent registry's presence seam.

``app.agent_hub.registry`` emits ``on_connected`` when an agent's control socket is
registered and ``on_disconnected(host_id, reason)`` when it is removed, and ``app.main``
installs the one implementation — :class:`app.services.presence.UptimePresenceListener`
— on that seam during startup. What is asserted here is the contract of those two
transitions (plan 0.3.2 step 2 and plan 0.4.6): a connect marks the host up; a disconnect
marks it down only when its reports are already at least three report intervals old, so
a control channel that drops while ingest keeps flowing never opens a ``down`` interval;
the disconnect decision is taken on the host row re-read under a ``FOR UPDATE`` lock
(``populate_existing`` included) so a report committing in between is seen rather than
overtaken, while the connect read stays plain because ingest already takes the row lock;
the synthetic ``host_down`` alert follows the interval — a connect resolves an open
instance before ``mark_up`` writes the host row (ingest's lock order) and a disconnect
that opens a ``down`` interval opens the alert at the same instant; a host that never
reported has no availability to close; a host in an admin-owned status
— ``disabled`` or ``auth_failed`` — is left as the administrator or the verifier set it,
so neither transition moves it: a connect opens no interval and a disconnect opens no
``down`` interval even past the silence threshold; a listener failure is logged as a
WARNING naming the host id with the message redacted and is never raised into the
registry; and the lifespan installs the listener on the process-wide registry and
detaches it on shutdown.

The database session and the uptime transitions are stubbed at the module boundary, so
nothing here touches PostgreSQL or InfluxDB.
"""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from _pytest.logging import LogCaptureFixture

from app.agent_hub import registry as hub_registry
from app.db import session as db_session
from app.db.models import Host
from app.influx import client as influx_client
from app.main import create_app
from app.services import alerting, notifications, presence, uptime
from app.services import health as health_module
from app.settings import Settings
from app.workers import scheduler as scheduler_module

# Assembled from parts so no credential-shaped literal sits in this file; these are
# unit-test values, never deployed secrets.
_JWT_PADDING = "-unit-test-padding" * 2
_PEPPER_PADDING = "-unit-test-pepper" * 2

_HOST_ID = "01ARZ3NDEKTSV4RRFFQ69G5FAV"
_NOW = datetime(2026, 1, 15, 12, 0, 0, tzinfo=UTC)
_PRESENCE_LOGGER = "app.services.presence"


# ------------------------------------------------------------------------------- helpers


def _settings(**overrides: object) -> Settings:
    """Build a complete configuration from explicit keywords, never from the environment."""
    values: dict[str, object] = {
        "jwt_secret": "unit-test-jwt-secret" + _JWT_PADDING,
        "agent_token_pepper": "unit-test-pepper" + _PEPPER_PADDING,
        "database_url": "postgresql+asyncpg://fleetview:fleetview@127.0.0.1:5432/fleetview",
        "influx_url": "http://127.0.0.1:8086",
        "influx_token": "unit-test-influx-token",
        "influx_org": "fleetview",
        "public_url": "http://127.0.0.1:8000",
        "cors_origins": "",
    }
    values.update(overrides)
    return Settings(**values)  # type: ignore[arg-type]


def _host(
    *,
    last_report_at: datetime | None,
    report_interval_seconds: int = 30,
    status: str = "up",
) -> Host:
    """Build the host row the listener loads, transient so no session is involved."""
    return Host(
        id=_HOST_ID,
        name="web-1",
        status=status,
        last_report_at=last_report_at,
        report_interval_seconds=report_interval_seconds,
    )


def _listener(now: datetime = _NOW) -> presence.UptimePresenceListener:
    """Build the listener under test stamped with a fixed UTC clock."""
    return presence.UptimePresenceListener(clock=lambda: now)


def _presence_records(caplog: LogCaptureFixture, level: int) -> list[logging.LogRecord]:
    """Return the records this module logged at ``level``, in order."""
    return [
        record
        for record in caplog.records
        if record.name == _PRESENCE_LOGGER and record.levelno == level
    ]


def _only_presence_record(caplog: LogCaptureFixture, level: int) -> logging.LogRecord:
    """Return the single record this module logged at ``level``."""
    records = _presence_records(caplog, level)
    assert len(records) == 1
    return records[0]


class _FakeSession:
    """The slice of ``AsyncSession`` the listener uses: a primary-key read of one host.

    ``get_options`` records the keyword options of each read so a test can assert that
    the disconnect decision is taken under a ``FOR UPDATE`` lock while the connect read
    stays plain.
    """

    def __init__(self, host: Host | None) -> None:
        self.host = host
        self.get_calls: list[tuple[type[Host], str]] = []
        self.get_options: list[dict[str, object]] = []

    async def get(self, model: type[Host], key: str, **options: object) -> Host | None:
        self.get_calls.append((model, key))
        self.get_options.append(options)
        return self.host


class _RefreshingSession(_FakeSession):
    """A fake whose locked re-read refreshes the row the way ``populate_existing`` does.

    The plain read returns the identity-mapped row as it was; a read asking for
    ``populate_existing`` overwrites ``last_report_at`` with the value that committed
    after that snapshot was taken.
    """

    def __init__(self, host: Host, refreshed_last_report_at: datetime) -> None:
        super().__init__(host)
        self.refreshed_last_report_at = refreshed_last_report_at

    async def get(self, model: type[Host], key: str, **options: object) -> Host | None:
        host = await super().get(model, key, **options)
        if host is not None and options.get("populate_existing"):
            host.last_report_at = self.refreshed_last_report_at
        return host


def _install_fake_session(monkeypatch: pytest.MonkeyPatch, session: _FakeSession) -> _FakeSession:
    """Point ``app.services.presence.db_session.session_scope`` at ``session``."""

    @asynccontextmanager
    async def scope() -> AsyncIterator[_FakeSession]:
        yield session

    monkeypatch.setattr(presence.db_session, "session_scope", scope)
    return session


def _install_session(monkeypatch: pytest.MonkeyPatch, host: Host | None) -> _FakeSession:
    """Point ``app.services.presence.db_session.session_scope`` at a fake holding ``host``."""
    return _install_fake_session(monkeypatch, _FakeSession(host))


class _FailingScope:
    """An async context manager whose entry fails the way an unreachable database does."""

    def __init__(self, error: Exception) -> None:
        self.error = error

    async def __aenter__(self) -> object:
        raise self.error

    async def __aexit__(self, *_exc: object) -> bool:
        return False


class _UptimeRecorder:
    """Stub for ``uptime.mark_up`` and ``uptime.mark_down`` recording every call."""

    def __init__(self, order: list[str], *, opens_interval: bool = True) -> None:
        self.order = order
        self.opens_interval = opens_interval
        self.mark_up_calls: list[tuple[object, Host, datetime]] = []
        self.mark_down_calls: list[tuple[object, Host, str, datetime]] = []

    async def mark_up(self, session: object, host: Host, *, now: datetime) -> object | None:
        self.order.append("mark_up")
        self.mark_up_calls.append((session, host, now))
        return self._outcome()

    async def mark_down(
        self, session: object, host: Host, reason: str, *, now: datetime
    ) -> object | None:
        self.order.append("mark_down")
        self.mark_down_calls.append((session, host, reason, now))
        return self._outcome()

    def _outcome(self) -> object | None:
        """Return an opened interval when the stub says one was written, else ``None``."""
        return object() if self.opens_interval else None


class _AlertingRecorder:
    """Stub for ``alerting.host_up`` and ``alerting.host_down`` recording every call."""

    def __init__(self, order: list[str]) -> None:
        self.order = order
        self.host_up_calls: list[tuple[object, Host, datetime | None]] = []
        self.host_down_calls: list[tuple[object, Host, datetime, datetime | None]] = []

    async def host_up(
        self, session: object, host: Host, *, now: datetime | None = None
    ) -> object | None:
        self.order.append("host_up")
        self.host_up_calls.append((session, host, now))
        return None

    async def host_down(
        self,
        session: object,
        host: Host,
        *,
        opened_at: datetime,
        now: datetime | None = None,
    ) -> object | None:
        self.order.append("host_down")
        self.host_down_calls.append((session, host, opened_at, now))
        return None


class _FakeInfluxStore:
    """The slice of ``InfluxStore`` the lifespan uses."""

    def __init__(self) -> None:
        self.close_calls = 0

    async def ping(self) -> bool:
        return True

    async def ensure_buckets(self) -> bool:
        return True

    async def ensure_tasks(self) -> bool:
        return True

    async def close(self) -> None:
        self.close_calls += 1


@pytest.fixture(autouse=True)
def _detach_listener() -> Iterator[None]:
    """Keep a presence listener from leaking out of this module into another test."""
    hub_registry.set_presence_listener(None)
    yield
    hub_registry.set_presence_listener(None)


@pytest.fixture(autouse=True)
def _restore_logging() -> Iterator[None]:
    """Undo the root handler and record factory the lifespan installs.

    :func:`app.main.lifespan` calls ``configure_logging`` and
    ``install_log_redaction``, which change process-wide logging state; this module
    puts both back so no other test module inherits them.
    """
    root = logging.getLogger()
    handlers = list(root.handlers)
    level = root.level
    factory = logging.getLogRecordFactory()
    try:
        yield
    finally:
        logging.setLogRecordFactory(factory)
        for handler in list(root.handlers):
            if handler not in handlers:
                root.removeHandler(handler)
        root.setLevel(level)


@pytest.fixture
def call_order() -> list[str]:
    """The order the listener's two stubbed services were called in."""
    return []


@pytest.fixture
def uptime_stub(monkeypatch: pytest.MonkeyPatch, call_order: list[str]) -> _UptimeRecorder:
    """Replace ``uptime.mark_up`` and ``uptime.mark_down`` with recorders."""
    recorder = _UptimeRecorder(call_order)
    monkeypatch.setattr(uptime, "mark_up", recorder.mark_up)
    monkeypatch.setattr(uptime, "mark_down", recorder.mark_down)
    return recorder


@pytest.fixture(autouse=True)
def alerting_stub(monkeypatch: pytest.MonkeyPatch, call_order: list[str]) -> _AlertingRecorder:
    """Replace ``alerting.host_up`` and ``alerting.host_down`` with recorders."""
    recorder = _AlertingRecorder(call_order)
    monkeypatch.setattr(alerting, "host_up", recorder.host_up)
    monkeypatch.setattr(alerting, "host_down", recorder.host_down)
    return recorder


# ------------------------------------------------------------------------- on_connected


async def test_on_connected_marks_a_known_host_up(
    monkeypatch: pytest.MonkeyPatch,
    uptime_stub: _UptimeRecorder,
    alerting_stub: _AlertingRecorder,
    call_order: list[str],
    caplog: LogCaptureFixture,
) -> None:
    host = _host(last_report_at=_NOW - timedelta(seconds=10))
    session = _install_session(monkeypatch, host)

    with caplog.at_level(logging.INFO, logger=_PRESENCE_LOGGER):
        await _listener().on_connected(host.id)

    assert session.get_calls == [(Host, host.id)]
    # The connect read stays plain: ingest already takes the host row lock before writing.
    assert session.get_options == [{}]
    assert len(uptime_stub.mark_up_calls) == 1
    called_session, called_host, called_now = uptime_stub.mark_up_calls[0]
    assert called_session is session
    assert called_host is host
    assert called_now == _NOW
    assert uptime_stub.mark_down_calls == []
    # The connect resolves the open synthetic host_down alert, if any, before mark_up
    # writes the host row: the alert instance row lock is taken first, ingest's order.
    assert len(alerting_stub.host_up_calls) == 1
    assert alerting_stub.host_up_calls[0] == (session, host, _NOW)
    assert alerting_stub.host_down_calls == []
    assert call_order == ["host_up", "mark_up"]
    record = _only_presence_record(caplog, logging.INFO)
    assert record.host_id == host.id


async def test_on_connected_stays_quiet_when_the_host_was_already_up(
    monkeypatch: pytest.MonkeyPatch,
    uptime_stub: _UptimeRecorder,
    alerting_stub: _AlertingRecorder,
    caplog: LogCaptureFixture,
) -> None:
    host = _host(last_report_at=_NOW - timedelta(seconds=10))
    _install_session(monkeypatch, host)
    uptime_stub.opens_interval = False

    with caplog.at_level(logging.INFO, logger=_PRESENCE_LOGGER):
        await _listener().on_connected(host.id)

    assert len(uptime_stub.mark_up_calls) == 1
    assert len(alerting_stub.host_up_calls) == 1
    assert _presence_records(caplog, logging.INFO) == []


async def test_on_connected_ignores_an_unknown_host(
    monkeypatch: pytest.MonkeyPatch,
    uptime_stub: _UptimeRecorder,
    alerting_stub: _AlertingRecorder,
    caplog: LogCaptureFixture,
) -> None:
    session = _install_session(monkeypatch, None)

    with caplog.at_level(logging.INFO, logger=_PRESENCE_LOGGER):
        await _listener().on_connected(_HOST_ID)

    assert session.get_calls == [(Host, _HOST_ID)]
    assert uptime_stub.mark_up_calls == []
    assert uptime_stub.mark_down_calls == []
    assert alerting_stub.host_up_calls == []
    assert alerting_stub.host_down_calls == []
    record = _only_presence_record(caplog, logging.INFO)
    assert record.host_id == _HOST_ID


@pytest.mark.parametrize(
    "status",
    ["disabled", "auth_failed"],
    ids=["disabled", "auth_failed"],
)
async def test_on_connected_leaves_an_admin_owned_host_to_the_administrator(
    monkeypatch: pytest.MonkeyPatch,
    uptime_stub: _UptimeRecorder,
    alerting_stub: _AlertingRecorder,
    caplog: LogCaptureFixture,
    status: str,
) -> None:
    host = _host(last_report_at=_NOW - timedelta(seconds=10), status=status)
    session = _install_session(monkeypatch, host)

    with caplog.at_level(logging.INFO, logger=_PRESENCE_LOGGER):
        await _listener().on_connected(host.id)

    assert session.get_calls == [(Host, host.id)]
    assert host.status == status
    assert uptime_stub.mark_up_calls == []
    assert uptime_stub.mark_down_calls == []
    assert alerting_stub.host_up_calls == []
    assert alerting_stub.host_down_calls == []
    assert _presence_records(caplog, logging.WARNING) == []
    record = _only_presence_record(caplog, logging.INFO)
    assert record.host_id == host.id
    assert record.status == status


# ---------------------------------------------------------------------- on_disconnected


async def test_on_disconnected_leaves_a_host_whose_reports_are_current(
    monkeypatch: pytest.MonkeyPatch,
    uptime_stub: _UptimeRecorder,
    alerting_stub: _AlertingRecorder,
    caplog: LogCaptureFixture,
) -> None:
    host = _host(last_report_at=_NOW - timedelta(seconds=10))
    session = _install_session(monkeypatch, host)

    with caplog.at_level(logging.INFO, logger=_PRESENCE_LOGGER):
        await _listener().on_disconnected(host.id, "connection_error")

    assert session.get_calls == [(Host, host.id)]
    # The silence decision is taken on the row re-read under a FOR UPDATE lock.
    assert session.get_options == [{"with_for_update": True, "populate_existing": True}]
    assert uptime_stub.mark_down_calls == []
    assert uptime_stub.mark_up_calls == []
    assert alerting_stub.host_down_calls == []
    record = _only_presence_record(caplog, logging.INFO)
    assert record.host_id == host.id
    assert record.reason == "connection_error"


@pytest.mark.parametrize(
    ("report_interval_seconds", "age_seconds", "expects_down"),
    [
        (30, 10, False),
        (30, 89, False),
        (30, 90, True),
        (30, 91, True),
        (45, 134, False),
        (45, 135, True),
        (45, 136, True),
    ],
)
async def test_on_disconnected_marks_down_only_at_or_past_three_report_intervals(
    monkeypatch: pytest.MonkeyPatch,
    uptime_stub: _UptimeRecorder,
    alerting_stub: _AlertingRecorder,
    call_order: list[str],
    caplog: LogCaptureFixture,
    report_interval_seconds: int,
    age_seconds: int,
    expects_down: bool,
) -> None:
    host = _host(
        last_report_at=_NOW - timedelta(seconds=age_seconds),
        report_interval_seconds=report_interval_seconds,
    )
    session = _install_session(monkeypatch, host)

    with caplog.at_level(logging.INFO, logger=_PRESENCE_LOGGER):
        await _listener().on_disconnected(host.id, "connection_error")

    assert session.get_options == [{"with_for_update": True, "populate_existing": True}]
    if not expects_down:
        assert uptime_stub.mark_down_calls == []
        assert alerting_stub.host_down_calls == []
        assert (
            _only_presence_record(caplog, logging.INFO)
            .getMessage()
            .endswith("the liveness sweep owns the down transition")
        )
        return
    assert len(uptime_stub.mark_down_calls) == 1
    called_session, called_host, called_reason, called_now = uptime_stub.mark_down_calls[0]
    assert called_session is session
    assert called_host is host
    assert called_reason == presence.AGENT_DISCONNECTED_REASON == "agent_disconnected"
    assert called_now == _NOW
    # The synthetic host_down alert follows the down interval the same transaction
    # opened, at the same instant: the sweep never returns to a host marked down here.
    assert alerting_stub.host_down_calls == [(session, host, _NOW, _NOW)]
    assert call_order == ["mark_down", "host_down"]


async def test_on_disconnected_decides_on_the_row_refreshed_under_the_lock(
    monkeypatch: pytest.MonkeyPatch,
    uptime_stub: _UptimeRecorder,
    alerting_stub: _AlertingRecorder,
    caplog: LogCaptureFixture,
) -> None:
    """A report committed before the locked re-read lifts the stale snapshot.

    The row held in the identity map is stale — 90 s old, past the threshold — while
    the locked read refreshes it to the report that committed in between, so the host
    is left alone and no ``down`` interval or ``host_down`` alert opens.
    """
    host = _host(last_report_at=_NOW - timedelta(seconds=90))
    refreshed = _NOW - timedelta(seconds=5)
    session = _install_fake_session(monkeypatch, _RefreshingSession(host, refreshed))

    with caplog.at_level(logging.INFO, logger=_PRESENCE_LOGGER):
        await _listener().on_disconnected(host.id, "connection_error")

    assert session.get_options == [{"with_for_update": True, "populate_existing": True}]
    assert host.last_report_at == refreshed
    assert uptime_stub.mark_down_calls == []
    assert alerting_stub.host_down_calls == []
    assert (
        _only_presence_record(caplog, logging.INFO)
        .getMessage()
        .endswith("the liveness sweep owns the down transition")
    )


async def test_on_disconnected_never_marks_down_a_host_that_has_not_reported(
    monkeypatch: pytest.MonkeyPatch,
    uptime_stub: _UptimeRecorder,
    alerting_stub: _AlertingRecorder,
    caplog: LogCaptureFixture,
) -> None:
    host = _host(last_report_at=None)
    _install_session(monkeypatch, host)

    with caplog.at_level(logging.INFO, logger=_PRESENCE_LOGGER):
        await _listener().on_disconnected(host.id, "agent_restarted")

    assert uptime_stub.mark_down_calls == []
    assert alerting_stub.host_down_calls == []
    record = _only_presence_record(caplog, logging.INFO)
    assert record.host_id == host.id
    assert record.reason == "agent_restarted"


async def test_a_naive_last_report_at_is_read_as_utc(
    monkeypatch: pytest.MonkeyPatch,
    uptime_stub: _UptimeRecorder,
    alerting_stub: _AlertingRecorder,
) -> None:
    naive = (_NOW - timedelta(seconds=90)).replace(tzinfo=None)
    host = _host(last_report_at=naive)
    _install_session(monkeypatch, host)

    await _listener().on_disconnected(host.id, "backend_restart")

    assert len(uptime_stub.mark_down_calls) == 1
    assert uptime_stub.mark_down_calls[0][3] == _NOW
    assert len(alerting_stub.host_down_calls) == 1


async def test_on_disconnected_ignores_an_unknown_host(
    monkeypatch: pytest.MonkeyPatch,
    uptime_stub: _UptimeRecorder,
    alerting_stub: _AlertingRecorder,
    caplog: LogCaptureFixture,
) -> None:
    _install_session(monkeypatch, None)

    with caplog.at_level(logging.INFO, logger=_PRESENCE_LOGGER):
        await _listener().on_disconnected(_HOST_ID, "connection_error")

    assert uptime_stub.mark_down_calls == []
    assert alerting_stub.host_down_calls == []
    record = _only_presence_record(caplog, logging.INFO)
    assert record.host_id == _HOST_ID
    assert record.reason == "connection_error"


@pytest.mark.parametrize(
    ("report_interval_seconds", "age_seconds"),
    [
        (30, 10),
        (30, 89),
        (30, 90),
        (30, 91),
    ],
)
@pytest.mark.parametrize(
    "status",
    ["disabled", "auth_failed"],
    ids=["disabled", "auth_failed"],
)
async def test_on_disconnected_never_marks_an_admin_owned_host_down(
    monkeypatch: pytest.MonkeyPatch,
    uptime_stub: _UptimeRecorder,
    alerting_stub: _AlertingRecorder,
    caplog: LogCaptureFixture,
    report_interval_seconds: int,
    age_seconds: int,
    status: str,
) -> None:
    host = _host(
        last_report_at=_NOW - timedelta(seconds=age_seconds),
        report_interval_seconds=report_interval_seconds,
        status=status,
    )
    session = _install_session(monkeypatch, host)

    with caplog.at_level(logging.INFO, logger=_PRESENCE_LOGGER):
        await _listener().on_disconnected(host.id, "connection_error")

    assert session.get_calls == [(Host, host.id)]
    assert host.status == status
    assert uptime_stub.mark_down_calls == []
    assert uptime_stub.mark_up_calls == []
    assert alerting_stub.host_down_calls == []
    assert alerting_stub.host_up_calls == []
    assert _presence_records(caplog, logging.WARNING) == []
    record = _only_presence_record(caplog, logging.INFO)
    assert record.host_id == host.id
    assert record.reason == "connection_error"
    assert record.status == status


# ----------------------------------------------------------------------- failure paths


@pytest.mark.parametrize(
    ("method", "args"),
    [
        ("on_connected", ()),
        ("on_disconnected", ("connection_error",)),
    ],
)
async def test_a_session_failure_is_logged_as_a_warning_and_not_raised(
    monkeypatch: pytest.MonkeyPatch,
    uptime_stub: _UptimeRecorder,
    alerting_stub: _AlertingRecorder,
    caplog: LogCaptureFixture,
    method: str,
    args: tuple[str, ...],
) -> None:
    password = "unit" + "-test-password"
    error = RuntimeError(
        f"could not connect to postgresql://fleetview:{password}@db:5432/fleetview"
    )
    monkeypatch.setattr(presence.db_session, "session_scope", lambda: _FailingScope(error))
    listener = _listener()

    with caplog.at_level(logging.WARNING, logger=_PRESENCE_LOGGER):
        await getattr(listener, method)(_HOST_ID, *args)

    assert uptime_stub.mark_up_calls == []
    assert uptime_stub.mark_down_calls == []
    assert alerting_stub.host_up_calls == []
    assert alerting_stub.host_down_calls == []
    record = _only_presence_record(caplog, logging.WARNING)
    assert record.host_id == _HOST_ID
    assert _HOST_ID in record.getMessage()
    assert password not in record.getMessage()
    assert "***" in record.getMessage()


# ------------------------------------------------------------------------------ wiring


async def test_the_lifespan_installs_the_listener_before_the_scheduler_and_detaches_it(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    store = _FakeInfluxStore()
    events: list[str] = []

    async def reachable() -> bool:
        return True

    async def bootstrap_influx(_store: object) -> bool:
        events.append("bootstrap-influx")
        return True

    async def start_scheduler() -> None:
        events.append("scheduler-start")

    async def stop_scheduler(budget_seconds: float = 0.0) -> None:
        events.append("scheduler-stop")

    async def start_notifications() -> None:
        events.append("notifications-start")

    async def stop_notifications() -> None:
        events.append("notifications-stop")

    async def reconcile(_session: object) -> int:
        events.append("reconcile-uptime")
        return 0

    @asynccontextmanager
    async def session_scope() -> AsyncIterator[object]:
        yield object()

    monkeypatch.setattr(db_session, "check_database", reachable)
    monkeypatch.setattr(db_session, "session_scope", session_scope)
    monkeypatch.setattr(influx_client, "get_influx", lambda: store)
    monkeypatch.setattr(scheduler_module, "bootstrap_influx", bootstrap_influx)
    monkeypatch.setattr(scheduler_module, "start", start_scheduler)
    monkeypatch.setattr(scheduler_module, "stop", stop_scheduler)
    monkeypatch.setattr(notifications, "start", start_notifications)
    monkeypatch.setattr(notifications, "stop", stop_notifications)
    monkeypatch.setattr(uptime, "reconcile_open_intervals", reconcile)
    monkeypatch.setattr(health_module, "bundle_candidates", lambda: (tmp_path / "absent",))

    install = hub_registry.set_presence_listener

    def recording_install(listener: object | None) -> None:
        events.append("presence-clear" if listener is None else "presence-install")
        install(listener)

    monkeypatch.setattr(hub_registry, "set_presence_listener", recording_install)

    app = create_app(_settings())
    async with app.router.lifespan_context(app):
        installed = hub_registry.registry._presence
        assert isinstance(installed, presence.UptimePresenceListener)
        assert events.index("reconcile-uptime") < events.index("presence-install")
        assert events.index("presence-install") < events.index("scheduler-start")

    assert hub_registry.registry._presence is None
    assert events.index("scheduler-stop") < events.index("presence-clear")
    assert store.close_calls == 1
