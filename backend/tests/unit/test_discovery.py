"""Unit tests for ``app.services.discovery``: the catalogue, matching, health and apply.

Scope (plan 0.4.8 feature 5, plan 0.4.4, plan 0.10.1): the signature catalogue is
code rather than rows, a report's systemd units, process table and listening
sockets become detections, the agent's own ``services[]`` signals merge into those
detections, health is the worst of the probes plus whether the inventory still
shows the service, and a second identical report writes no health event. A host
without systemd — every simulated host — yields detections whose ``unit`` is
``None``, which the services table's ``UNIQUE NULLS NOT DISTINCT (host_id,
signature, unit)`` keeps to one row per service.

Nothing here opens a database, a network connection or reads the wall clock. The
only collaborators replaced sit at the module's boundary: ``app.services.realtime.publish``
is a recorder, and the session is a minimal fake holding ``services`` and
``services_health_events`` rows in memory and evaluating the predicates
``apply_inventory`` builds. The catalogue, ``match_signature``, ``health_status``,
``apply_inventory``, ``list_services`` and ``forget_host`` run as they ship. The
proof that the same behaviour holds against PostgreSQL — the NULLS NOT DISTINCT
upsert, the distinct-on latest-event read, ``health_history`` and the caller's
savepoint — lives in ``tests/integration/test_discovery.py``.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest
from sqlalchemy.sql import operators
from sqlalchemy.sql.dml import Insert
from sqlalchemy.sql.elements import BooleanClauseList

from app.db.models import Service, ServiceHealthEvent
from app.schemas.agent import (
    InventoryBlock,
    ListeningPort,
    ProcessInfo,
    ServiceCheckResult,
    ServiceSignalIn,
    SystemdUnit,
)
from app.schemas.services import ServiceStatus
from app.services import discovery, realtime
from app.services.discovery import (
    GENERIC,
    SIGNATURES,
    DetectedService,
    Transition,
    apply_inventory,
    health_status,
    list_services,
    match_signature,
)

# Two 26-character ULID-shaped host ids and fixed instants, so every assertion counts
# from the same values instead of from the clock.
HOST_ID = "01HZX5K7Q9V4T3W2Y1Z0A8B7C6"
OTHER_HOST_ID = "01HZX5K7Q9V4T3W2Y1Z0A8B7C5"
NOW = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
LATER = NOW + timedelta(seconds=30)
LATER_STILL = NOW + timedelta(seconds=60)
HOST_TOPIC = f"host:{HOST_ID}"


# --------------------------------------------------------------------------- builders


def _unit(name: str = "nginx.service", active_state: str = "active") -> SystemdUnit:
    return SystemdUnit(name=name, active_state=active_state)


def _process(name: str, pid: int = 100) -> ProcessInfo:
    return ProcessInfo(pid=pid, name=name)


def _port(
    port: int,
    process: str | None = None,
    protocol: str = "tcp",
    address: str = "127.0.0.1",
) -> ListeningPort:
    return ListeningPort(protocol=protocol, address=address, port=port, process=process)


def _check(
    name: str = "http",
    status: str = "ok",
    latency_ms: int | None = None,
    detail: str | None = None,
) -> ServiceCheckResult:
    return ServiceCheckResult(name=name, status=status, latency_ms=latency_ms, detail=detail)


def _signal(
    signature: str,
    *,
    unit: str | None = None,
    state: str = "",
    ports: tuple[int, ...] = (),
    checks: tuple[ServiceCheckResult, ...] = (),
) -> ServiceSignalIn:
    return ServiceSignalIn(
        signature=signature,
        unit=unit,
        state=state,
        ports=list(ports),
        checks=list(checks),
    )


def _detected(
    signature: str = "redis",
    *,
    display_name: str = "Redis",
    unit: str | None = None,
    ports: tuple[int, ...] = (6379,),
    process_name: str | None = "redis-server",
) -> DetectedService:
    return DetectedService(
        signature=signature,
        display_name=display_name,
        unit=unit,
        ports=ports,
        process_name=process_name,
    )


def _by_signature(detections: list[DetectedService]) -> dict[str, DetectedService]:
    return {detected.signature: detected for detected in detections}


def _listener(port: int, process: str | None) -> dict[str, Any]:
    """One listening socket in the mapping shape ``make_inventory`` takes."""
    return {"protocol": "tcp", "address": "127.0.0.1", "port": port, "process": process}


def _sim_inventory(
    make_inventory: Callable[..., InventoryBlock],
    *,
    redis: bool = True,
) -> InventoryBlock:
    """The simulated host's shape (plan 0.10.1): nginx on 80, optionally redis on 6379."""
    processes: list[dict[str, Any]] = [{"pid": 21, "name": "nginx"}]
    ports: list[dict[str, Any]] = [_listener(80, "nginx")]
    if redis:
        processes.append({"pid": 55, "name": "redis-server"})
        ports.append(_listener(6379, "redis-server"))
    return make_inventory(systemd=False, processes=processes, listening_ports=ports)


# --------------------------------------------------------------------------- fakes


def _clause_predicate(clause: Any) -> Callable[[Any], bool]:
    """Turn one comparison of a discovery SELECT into a predicate over a fake row."""
    column: str | None = None
    literal: Any = None
    for side in (clause.left, clause.right):
        if hasattr(side, "table"):
            column = side.name
        else:
            literal = getattr(side, "value", None)
    assert column is not None
    operator_ = clause.operator
    if operator_ is operators.eq or operator_ is operators.is_not_distinct_from:
        # ``None == None`` is true in Python, which is IS NOT DISTINCT FROM's rule and
        # the reason a systemd-less host's NULL unit matches its own row.
        return lambda row: getattr(row, column) == literal
    if operator_ is operators.in_op:
        allowed = set(literal)
        return lambda row: getattr(row, column) in allowed
    if operator_ is operators.not_in_op:
        banned = set(literal)
        return lambda row: getattr(row, column) not in banned
    raise AssertionError(f"discovery issued a comparison the fake cannot evaluate: {operator_!r}")


def _predicates(statement: Any) -> list[Callable[[Any], bool]]:
    """Return one predicate per WHERE clause of a SELECT the fake has to answer."""
    where = statement.whereclause
    if where is None:
        return []
    clauses = list(where.clauses) if isinstance(where, BooleanClauseList) else [where]
    return [_clause_predicate(clause) for clause in clauses]


class _Row:
    """One row the fake session holds, recording every attribute written after insert."""

    def __init__(self, **fields: Any) -> None:
        object.__setattr__(self, "_written", [])
        for name, value in fields.items():
            object.__setattr__(self, name, value)

    def __setattr__(self, name: str, value: Any) -> None:
        object.__getattribute__(self, "_written").append(name)
        object.__setattr__(self, name, value)

    @property
    def written(self) -> tuple[str, ...]:
        """The attributes the upsert wrote after the row was inserted, in order."""
        return tuple(object.__getattribute__(self, "_written"))


class _Result:
    """The slice of SQLAlchemy's result API that ``apply_inventory`` calls."""

    def __init__(self, rows: list[Any], scalar: Any = None) -> None:
        self._rows = rows
        self._scalar = scalar

    def scalar_one_or_none(self) -> Any:
        assert len(self._rows) <= 1, f"expected at most one row, got {self._rows!r}"
        return self._rows[0] if self._rows else None

    def scalar_one(self) -> Any:
        if self._scalar is not None:
            return self._scalar
        assert len(self._rows) == 1, f"expected one row, got {self._rows!r}"
        return self._rows[0]

    def scalars(self) -> _Result:
        return self

    def all(self) -> list[Any]:
        return list(self._rows)


def _conflict_columns(conflict: Any) -> tuple[str, ...]:
    """Return the columns an ``ON CONFLICT`` target names: a constraint or a column list."""
    if conflict.constraint_target is not None:
        named = {
            constraint.name: tuple(column.name for column in constraint.columns)
            for constraint in Service.__table__.constraints
            if constraint.name is not None
        }
        return named[conflict.constraint_target]
    return tuple(column.name for column in conflict.inferred_target_elements)


class _FakeSession:
    """An in-memory stand-in for the two tables discovery reads and writes."""

    def __init__(self, *, failure: BaseException | None = None) -> None:
        self.services: list[_Row] = []
        self.events: list[_Row] = []
        self.statements: list[Any] = []
        self.failure = failure
        self.host_names: dict[str, str] = {HOST_ID: "web-1"}
        # ``hosts.last_report_at`` per host, which ingest stamps with the receipt moment
        # of each accepted report in the transaction it runs discovery in. Discovery
        # never writes the host row, so a test sets it to the instant the report that
        # last re-checked the host's services arrived at.
        self.host_last_report_at: dict[str, datetime] = {}
        self._next_service_id = 1
        self._next_event_id = 1

    async def execute(self, statement: Any) -> _Result:
        self.statements.append(statement)
        if self.failure is not None:
            raise self.failure
        if isinstance(statement, Insert):
            return self._insert(statement)
        return self._select(statement)

    def _insert(self, statement: Any) -> _Result:
        values = {
            column.name: getattr(bind, "value", bind) for column, bind in statement._values.items()
        }
        table = statement.table.name
        if table == "services":
            return self._upsert_service(statement, values)
        if table == "services_health_events":
            row = _Row(id=self._next_event_id, **values)
            self._next_event_id += 1
            self.events.append(row)
            return _Result(rows=[row])
        raise AssertionError(f"discovery inserted into an unexpected table: {table}")

    def _upsert_service(self, statement: Any, values: dict[str, Any]) -> _Result:
        """Apply one ``INSERT ... ON CONFLICT ... DO UPDATE`` the way PostgreSQL 17 does.

        The conflict target is the table's ``UNIQUE NULLS NOT DISTINCT (host_id,
        signature, unit)`` identity, so a ``None`` unit equals another ``None``. The
        update writes only the attributes the statement's ``set_`` names, in its order,
        which is what ``_Row.written`` records; a row the insert created takes the insert
        values and records no write.
        """
        conflict = statement._post_values_clause
        assert conflict is not None, "discovery inserted a services row without ON CONFLICT"
        assert _conflict_columns(conflict) == ("host_id", "signature", "unit")
        identity = tuple(values[name] for name in ("host_id", "signature", "unit"))
        existing = next(
            (row for row in self.services if (row.host_id, row.signature, row.unit) == identity),
            None,
        )
        if existing is None:
            row = _Row(id=self._next_service_id, **values)
            self._next_service_id += 1
            self.services.append(row)
            return _Result(rows=[row], scalar=row.id)
        for name, bind in conflict.update_values_to_set.items():
            setattr(existing, name, getattr(bind, "value", bind))
        return _Result(rows=[existing], scalar=existing.id)

    def _select(self, statement: Any) -> _Result:
        descriptions = statement.column_descriptions
        entity = descriptions[0]["entity"]
        filters = _predicates(statement)
        if entity is Service:
            rows = sorted(
                (row for row in self.services if all(holds(row) for holds in filters)),
                key=lambda row: row.id,
            )
            if len(descriptions) > 1:
                # ``list_services`` joins the host name and its latest receipt instant
                # in: one tuple per row.
                return _Result(
                    rows=[
                        (
                            row,
                            self.host_names.get(row.host_id, ""),
                            self.host_last_report_at.get(row.host_id),
                        )
                        for row in rows
                    ],
                )
            return _Result(rows=rows)
        if entity is ServiceHealthEvent:
            return _Result(rows=self._latest_per_service(filters))
        raise AssertionError(f"discovery selected an unexpected entity: {entity!r}")

    def _latest_per_service(self, filters: Sequence[Callable[[Any], bool]]) -> list[_Row]:
        """Reproduce ``DISTINCT ON (service_id)`` newest-first within each service."""
        matched = [row for row in self.events if all(holds(row) for holds in filters)]
        matched.sort(key=lambda row: (row.created_at, row.id), reverse=True)
        latest: dict[int, _Row] = {}
        for event in matched:
            latest.setdefault(event.service_id, event)
        return [latest[key] for key in sorted(latest)]


def _identities(rows: Sequence[_Row]) -> list[tuple[str, str | None]]:
    """The ``(signature, unit)`` identity the services table's unique key uses."""
    return [(row.signature, row.unit) for row in rows]


def _host(host_id: str = HOST_ID) -> Any:
    """A host row stand-in: ``apply_inventory`` reads ``host.id`` and nothing else."""
    return SimpleNamespace(id=host_id)


@pytest.fixture(autouse=True)
def _forget_remembered_detections() -> Iterator[None]:
    """Keep the module-global detection cache one test writes out of the next one."""
    for host_id in (HOST_ID, OTHER_HOST_ID):
        discovery.forget_host(host_id)
    yield
    for host_id in (HOST_ID, OTHER_HOST_ID):
        discovery.forget_host(host_id)


@pytest.fixture
def fake_session() -> _FakeSession:
    return _FakeSession()


@pytest.fixture
def host() -> Any:
    return _host()


@pytest.fixture
def published(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, str, dict[str, Any]]]:
    """Record every push discovery makes instead of driving the real dashboard hub."""
    calls: list[tuple[str, str, dict[str, Any]]] = []

    def record(
        topic: str,
        type_: str,
        data: Mapping[str, Any],
        *,
        now: datetime | None = None,
    ) -> int:
        calls.append((topic, type_, dict(data)))
        return 0

    monkeypatch.setattr(realtime, "publish", record)
    return calls


# --------------------------------------------------------------------------- surface


def test_the_module_exports_the_documented_surface() -> None:
    assert set(discovery.__all__) == {
        "GENERIC",
        "HEALTH_HISTORY_DEFAULT_LIMIT",
        "MAX_LIST_LIMIT",
        "MAX_TRACKED_HOSTS",
        "SIGNATURES",
        "DetectedService",
        "Signature",
        "Transition",
        "apply_inventory",
        "forget_host",
        "health_history",
        "health_status",
        "list_services",
        "match_signature",
        "reset_discovery_state",
    }
    for name in discovery.__all__:
        assert hasattr(discovery, name)


def test_the_catalogue_is_the_documented_five_signatures_plus_the_fallback() -> None:
    assert [signature.name for signature in SIGNATURES] == [
        "nginx",
        "postgres",
        "redis",
        "mysql",
        "docker",
    ]
    catalogue = {signature.name: signature for signature in SIGNATURES}

    assert catalogue["nginx"].units == ("nginx.service",)
    assert catalogue["nginx"].processes == ("nginx",)
    assert catalogue["nginx"].ports == (80, 443, 8080)
    assert catalogue["nginx"].default_check == "http"

    assert catalogue["postgres"].units == ("postgresql.service", "postgresql@*.service")
    assert catalogue["postgres"].processes == ("postgres",)
    assert catalogue["postgres"].ports == (5432,)
    assert catalogue["postgres"].default_check == "tcp"

    assert catalogue["redis"].units == ("redis.service", "redis-server.service")
    assert catalogue["redis"].processes == ("redis-server", "redis")
    assert catalogue["redis"].ports == (6379,)
    assert catalogue["redis"].default_check == "tcp"

    assert catalogue["mysql"].units == ("mysql.service", "mariadb.service")
    assert catalogue["mysql"].processes == ("mysqld", "mariadbd")
    assert catalogue["mysql"].ports == (3306,)
    assert catalogue["mysql"].default_check == "tcp"

    assert catalogue["docker"].units == ("docker.service",)
    assert catalogue["docker"].processes == ("dockerd",)
    assert catalogue["docker"].ports == (2375, 2376)
    assert catalogue["docker"].default_check == "process"

    # The fallback is not part of SIGNATURES: it is what an unmatched listener
    # becomes, never something the catalogue matches.
    assert GENERIC.name == "generic"
    assert GENERIC.display_name == "Service"
    assert GENERIC.units == ()
    assert GENERIC.processes == ()
    assert GENERIC.ports == ()
    assert GENERIC.default_check == "tcp"


def test_every_catalogue_signature_names_a_unit_a_process_and_a_port() -> None:
    """Plan 0.4.8 feature 5: a signature is identifiable from each of the three sources."""
    for signature in SIGNATURES:
        assert signature.units, signature.name
        assert signature.processes, signature.name
        assert signature.ports, signature.name
        assert signature.default_check in {"http", "tcp", "process"}, signature.name
        assert all(port > 0 for port in signature.ports), signature.name


def test_the_catalogue_carries_no_host_specific_or_free_text_value() -> None:
    """A signature names a fixed service; it never carries a host, a path or a prefix."""
    identifiers = [
        value for signature in SIGNATURES for value in (*signature.units, *signature.processes)
    ]

    assert identifiers
    for identifier in identifiers:
        assert identifier == identifier.strip()
        assert " " not in identifier and "/" not in identifier
        assert identifier.isascii() and identifier == identifier.lower()
    assert not {"web-1", "db-1"} & set(identifiers)


def test_the_catalogue_is_module_data_not_a_table() -> None:
    """Plan 0.4.4: importing the module yields the signatures with no session in sight."""
    assert isinstance(SIGNATURES, tuple)
    assert SIGNATURES is discovery.SIGNATURES
    assert len(SIGNATURES) == 5
    assert {signature.name for signature in SIGNATURES}.isdisjoint({GENERIC.name})
    with pytest.raises(AttributeError):
        SIGNATURES[0].name = "renamed"  # type: ignore[misc]


def test_transitions_and_detections_are_frozen_records() -> None:
    detected = _detected()
    with pytest.raises(AttributeError):
        detected.unit = "redis.service"  # type: ignore[misc]

    transition = Transition(
        service_id=4,
        signature="redis",
        from_status="unknown",
        to_status="ok",
        occurred_at=NOW,
    )
    assert transition.to_status == "ok"


# --------------------------------------------------------------------------- unit matching


def test_a_listed_active_unit_identifies_nginx_without_a_process_or_socket() -> None:
    """Validation case 2: the unit alone is enough evidence of the service."""
    detections = match_signature(
        units=[_unit("nginx.service", "active")],
        processes=[],
        listening_ports=[],
    )

    found = _by_signature(detections)
    assert sorted(found) == ["nginx"]
    assert found["nginx"].unit == "nginx.service"
    assert found["nginx"].ports == ()
    assert found["nginx"].process_name is None


def test_an_inactive_unit_is_detected_with_its_unit_and_reads_down() -> None:
    """An inactive unit is a known service that is not running, never a new running one."""
    detections = match_signature(
        units=[_unit("redis-server.service", "inactive")],
        processes=[],
        listening_ports=[],
    )

    found = _by_signature(detections)
    assert found["redis"].unit == "redis-server.service"
    assert found["redis"].ports == ()
    status, _latency, detail = health_status(
        signal=None,
        detected=found["redis"],
        units=[_unit("redis-server.service", "inactive")],
        processes=[],
        checks=[_check("redis-tcp", "ok", 2)],
    )
    assert (status, detail) == ("down", "unit inactive")


def test_the_active_unit_is_the_one_a_detection_reports_when_several_match() -> None:
    detections = match_signature(
        units=[_unit("redis.service", "inactive"), _unit("redis-server.service", "active")],
        processes=[],
        listening_ports=[],
    )

    found = _by_signature(detections)
    assert found["redis"].unit == "redis-server.service"


def test_a_unit_no_signature_names_yields_no_detection() -> None:
    """An unlisted-by-the-catalogue unit is not a service and does not become generic."""
    detections = match_signature(
        units=[_unit("cron.service", "active"), _unit("nginx.service", "active")],
        processes=[],
        listening_ports=[],
    )

    assert [detected.signature for detected in detections] == ["nginx"]


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        pytest.param("postgresql@12-main.service", "postgres", id="template-instance"),
        pytest.param("postgresql.service", "postgres", id="plain-unit"),
        pytest.param("postgresql@12-main.timer", None, id="template-other-suffix"),
        pytest.param("nginx.service", "nginx", id="nginx"),
        pytest.param("nginx.service.d", None, id="unit-drop-in"),
        pytest.param("redis-service.service", None, id="hyphen-is-not-a-wildcard"),
        pytest.param("mariadb.service", "mysql", id="mariadb-alias"),
        pytest.param("docker.service", "docker", id="docker"),
    ],
)
def test_a_unit_pattern_names_its_own_units_and_no_others(name: str, expected: str | None) -> None:
    detections = match_signature(units=[_unit(name, "active")], processes=[], listening_ports=[])

    assert [detected.signature for detected in detections] == (
        [] if expected is None else [expected]
    )


def test_the_template_pattern_reports_the_instance_unit_it_matched() -> None:
    detections = match_signature(
        units=[_unit("postgresql@12-main.service", "active")],
        processes=[],
        listening_ports=[],
    )

    found = _by_signature(detections)
    assert found["postgres"].unit == "postgresql@12-main.service"
    assert found["postgres"].ports == ()


# --------------------------------------------------------- process and port matching


def test_the_simulated_host_shape_yields_two_unitless_detections(
    make_inventory: Callable[..., InventoryBlock],
) -> None:
    """Plan 0.10.1: a container has no systemd, so its detections carry ``unit is None``."""
    inventory = _sim_inventory(make_inventory)

    detections = match_signature(
        units=inventory.units,
        processes=inventory.processes,
        listening_ports=inventory.listening_ports,
    )

    found = _by_signature(detections)
    assert sorted(found) == ["nginx", "redis"]
    assert found["nginx"].unit is None
    assert found["nginx"].display_name == "nginx"
    assert found["nginx"].ports == (80,)
    assert found["nginx"].process_name == "nginx"
    assert found["redis"].unit is None
    assert found["redis"].display_name == "Redis"
    assert found["redis"].ports == (6379,)
    assert found["redis"].process_name == "redis-server"


def test_a_bare_signature_port_matches_its_signature_without_a_process() -> None:
    """A socket whose owner the host could not name is still the service the catalogue maps."""
    detections = match_signature(
        units=[],
        processes=[],
        listening_ports=[_port(5432, None)],
    )

    found = _by_signature(detections)
    assert found["postgres"].ports == (5432,)
    assert found["postgres"].process_name is None
    assert found["postgres"].unit is None


def test_ports_on_a_detection_are_deduplicated_and_sorted() -> None:
    detections = match_signature(
        units=[],
        processes=[_process("nginx")],
        listening_ports=[_port(443, "nginx"), _port(80, "nginx"), _port(80, "nginx")],
    )

    assert _by_signature(detections)["nginx"].ports == (80, 443)


def test_a_signature_matched_only_by_its_process_reports_the_ports_it_holds() -> None:
    detections = match_signature(
        units=[],
        processes=[_process("nginx")],
        listening_ports=[_port(8443, "nginx"), _port(9000, "nginx")],
    )

    assert _by_signature(detections)["nginx"].ports == (8443, 9000)


def test_a_signature_claims_the_sockets_its_process_holds_so_they_never_become_generic() -> None:
    detections = match_signature(
        units=[],
        processes=[_process("nginx")],
        listening_ports=[_port(80, "nginx"), _port(8443, "nginx")],
    )

    found = _by_signature(detections)
    assert sorted(found) == ["nginx"]
    # 8443 is nginx's own socket, so it is claimed even though it is not a signature port.
    assert found["nginx"].ports == (80,)


def test_a_stack_port_is_attributed_by_the_catalogue_when_the_socket_owner_is_unknown() -> None:
    """The simulated host's nginx binds 8080 as root, so the catalogue names the port."""
    detections = match_signature(
        units=[],
        processes=[_process("nginx")],
        listening_ports=[_port(8080, None)],
    )

    found = _by_signature(detections)
    assert sorted(found) == ["nginx"]
    assert found["nginx"].ports == (8080,)
    assert found["nginx"].process_name == "nginx"


def test_a_signature_port_owned_by_another_process_is_still_claimed_by_its_signature() -> None:
    detections = match_signature(
        units=[],
        processes=[],
        listening_ports=[_port(5432, "something-else")],
    )

    found = _by_signature(detections)
    assert sorted(found) == ["postgres"]
    assert found["postgres"].ports == (5432,)


def test_udp_listeners_participate_like_tcp_ones() -> None:
    detections = match_signature(
        units=[],
        processes=[],
        listening_ports=[_port(5432, "postgres", protocol="udp")],
    )

    assert [detected.signature for detected in detections] == ["postgres"]


def test_the_sandbox_resolver_sockets_yield_no_generic_detection() -> None:
    """Docker's embedded resolver on 127.0.0.11 is the host's sandbox, not a service."""
    detections = match_signature(
        units=[],
        processes=[],
        listening_ports=[
            _port(53, None, protocol="udp", address="127.0.0.11"),
            _port(35041, None, address="127.0.0.11"),
        ],
    )

    assert detections == []


@pytest.mark.parametrize(
    "address",
    [
        pytest.param("127.0.0.11", id="docker-resolver"),
        pytest.param("127.0.0.2", id="other-loopback"),
        pytest.param("::ffff:127.0.0.11", id="ipv4-mapped-loopback"),
        pytest.param("127.0.0.11/8", id="loopback-with-prefix"),
    ],
)
def test_a_non_canonical_loopback_listener_is_skipped_even_for_a_signature_port(
    address: str,
) -> None:
    detections = match_signature(
        units=[],
        processes=[_process("nginx")],
        listening_ports=[_port(8080, None, address=address), _port(9100, None, address=address)],
    )

    found = _by_signature(detections)
    assert sorted(found) == ["nginx"]
    assert found["nginx"].ports == ()


@pytest.mark.parametrize(
    "address",
    [
        pytest.param("127.0.0.1", id="canonical-ipv4-loopback"),
        pytest.param("::1", id="canonical-ipv6-loopback"),
        pytest.param("::ffff:127.0.0.1", id="mapped-canonical-loopback"),
        pytest.param("10.0.0.5", id="interface-address"),
        pytest.param("not-an-address", id="unparseable-address"),
        pytest.param("", id="empty-address"),
    ],
)
def test_a_listener_a_client_can_reach_still_becomes_generic(address: str) -> None:
    detections = match_signature(
        units=[],
        processes=[],
        listening_ports=[_port(9100, None, address=address)],
    )

    found = _by_signature(detections)
    assert sorted(found) == ["generic"]
    assert found["generic"].ports == (9100,)


def test_an_unrecognised_daemon_on_an_unowned_port_becomes_generic() -> None:
    """Plan 0.4.8 feature 5: an unknown service is generic and never an error."""
    detections = match_signature(
        units=[],
        processes=[_process("nginx"), _process("some-internal-daemon")],
        listening_ports=[_port(80, "nginx"), _port(9999, "some-internal-daemon")],
    )

    found = _by_signature(detections)
    assert sorted(found) == ["generic", "nginx"]
    assert found["generic"].display_name == "some-internal-daemon"
    assert found["generic"].process_name == "some-internal-daemon"
    assert found["generic"].ports == (9999,)
    assert found["generic"].unit is None


def test_two_unknown_processes_aggregate_into_one_generic_detection() -> None:
    """One host gets one NULL-unit generic row, so the unclaimed ports are aggregated."""
    detections = match_signature(
        units=[],
        processes=[_process("zeta"), _process("alpha")],
        listening_ports=[_port(9100, "zeta"), _port(9101, "alpha")],
    )

    found = _by_signature(detections)
    assert sorted(found) == ["generic"]
    assert found["generic"].display_name == "alpha"
    assert found["generic"].process_name == "alpha"
    assert found["generic"].ports == (9100, 9101)


def test_an_unowned_unknown_port_reads_as_the_generic_service() -> None:
    detections = match_signature(units=[], processes=[], listening_ports=[_port(9100, None)])

    found = _by_signature(detections)
    assert found["generic"].display_name == "Service"
    assert found["generic"].process_name is None
    assert found["generic"].ports == (9100,)


def test_an_empty_inventory_yields_no_detections() -> None:
    """Plan 0.10.2 row 5's negative case: nothing observed is no detections, not an error."""
    assert match_signature(units=[], processes=[], listening_ports=[]) == []


# --------------------------------------------------------------------------- identity


@pytest.mark.parametrize(
    ("units", "processes", "ports", "expected"),
    [
        pytest.param(
            [],
            [_process("nginx", 21), _process("redis-server", 55)],
            [_port(80, "nginx"), _port(6379, "redis-server")],
            [("nginx", None), ("redis", None)],
            id="systemd-less-host",
        ),
        pytest.param(
            [_unit("nginx.service", "active"), _unit("redis-server.service", "active")],
            [],
            [],
            [("nginx", "nginx.service"), ("redis", "redis-server.service")],
            id="systemd-host",
        ),
    ],
)
def test_matching_one_inventory_three_times_yields_the_same_identities_in_order(
    units: list[SystemdUnit],
    processes: list[ProcessInfo],
    ports: list[ListeningPort],
    expected: list[tuple[str, str | None]],
) -> None:
    """Three consecutive reports must key the same rows: same identities, same order."""
    runs = [
        [
            (detected.signature, detected.unit)
            for detected in match_signature(
                units=units,
                processes=processes,
                listening_ports=ports,
            )
        ]
        for _ in range(3)
    ]

    assert runs == [expected, expected, expected]


def test_a_null_unit_is_a_stable_and_comparable_identity_component() -> None:
    detections = match_signature(
        units=[],
        processes=[_process("nginx"), _process("redis-server")],
        listening_ports=[_port(80, "nginx"), _port(6379, "redis-server")],
    )
    identities = [(detected.signature, detected.unit) for detected in detections]

    assert len(set(identities)) == len(identities) == 2
    assert ("nginx", None) in set(identities)
    assert identities.index(("redis", None)) == 1


def test_two_redis_processes_on_one_host_collapse_to_a_single_identity() -> None:
    """One row per ``(signature, unit)``: the second redis merges into the first detection."""
    detections = match_signature(
        units=[],
        processes=[_process("redis-server", 55), _process("redis-server", 77)],
        listening_ports=[_port(16379, "redis-server"), _port(16380, "redis-server")],
    )

    assert [(detected.signature, detected.unit) for detected in detections] == [("redis", None)]
    assert detections[0].ports == (16379, 16380)
    assert detections[0].process_name == "redis-server"


def test_a_catalogue_port_and_an_extra_socket_stay_one_redis_identity() -> None:
    detections = match_signature(
        units=[],
        processes=[_process("redis-server", 55), _process("redis-server", 77)],
        listening_ports=[_port(6379, "redis-server"), _port(16379, "redis-server")],
    )

    assert [(detected.signature, detected.unit) for detected in detections] == [("redis", None)]
    # The catalogue's own port names the service; the extra socket is claimed, not a service.
    assert detections[0].ports == (6379,)


# --------------------------------------------------------------------------- health


def test_a_service_absent_from_the_inventory_is_down_whatever_the_checks_say() -> None:
    status, latency, detail = health_status(
        signal=None,
        detected=_detected(),
        units=[],
        processes=[],
        checks=[_check("redis-tcp", "ok", 1)],
    )

    assert (status, latency, detail) == ("down", 1, "process missing")


@pytest.mark.parametrize(
    ("present", "checks", "expected"),
    [
        (True, [_check("http", "down", 4, "HTTP 502")], "down"),
        (True, [_check("http", "degraded", 4, "slow")], "degraded"),
        (True, [_check("http", "ok", 4)], "ok"),
        (True, [], "ok"),
        (True, [_check("http", "unknown", None, "probe budget exhausted")], "ok"),
        (False, [_check("http", "down", 4, "HTTP 502")], "down"),
        (False, [_check("http", "ok", 4)], "down"),
    ],
)
def test_health_precedence_over_inventory_presence_and_probe_results(
    present: bool,
    checks: list[ServiceCheckResult],
    expected: ServiceStatus,
) -> None:
    """Validation case 7: absence first, then the worst of the checks."""
    status, _latency, _detail = health_status(
        signal=None,
        detected=_detected(),
        units=[],
        processes=[_process("redis-server")] if present else [],
        checks=checks,
    )

    assert status == expected


@pytest.mark.parametrize(
    ("checks", "expected", "detail"),
    [
        pytest.param(
            [_check("http", "ok", 4), _check("tcp", "down", 9, "connection refused")],
            "down",
            "tcp: connection refused",
            id="ok-and-down",
        ),
        pytest.param(
            [_check("http", "ok", 4), _check("http-2", "degraded", 9, "slow")],
            "degraded",
            "http-2: slow",
            id="ok-and-degraded",
        ),
        pytest.param(
            [_check("http", "degraded", 4, "slow"), _check("tcp", "down", 9, "timeout")],
            "down",
            "tcp: timeout",
            id="degraded-and-down",
        ),
        pytest.param(
            [_check("http", "ok", 4), _check("budget", "unknown", None, "exhausted")],
            "ok",
            "checks ok",
            id="ok-and-unknown",
        ),
    ],
)
def test_mixed_checks_resolve_to_the_worst_and_never_read_ok_while_one_fails(
    checks: list[ServiceCheckResult],
    expected: ServiceStatus,
    detail: str,
) -> None:
    status, _latency, reported = health_status(
        signal=None,
        detected=_detected(),
        units=[],
        processes=[_process("redis-server")],
        checks=checks,
    )

    assert (status, reported) == (expected, detail)


@pytest.mark.parametrize(
    ("check_status", "code", "expected"),
    [
        pytest.param("down", "HTTP 500", "down", id="http-500"),
        pytest.param("down", "HTTP 404", "down", id="http-404-is-down-as-reported"),
        pytest.param("degraded", "HTTP 404", "degraded", id="http-404-reported-degraded"),
    ],
)
def test_an_http_check_carrying_a_status_code_decides_health_and_names_it(
    check_status: str,
    code: str,
    expected: ServiceStatus,
) -> None:
    """The agent's reported check status is the decision; the detail keeps the status code."""
    status, _latency, detail = health_status(
        signal=None,
        detected=_detected(),
        units=[],
        processes=[_process("redis-server")],
        checks=[_check("http", check_status, 6, code)],
    )

    assert (status, detail) == (expected, f"http: {code}")


def test_a_timed_out_tcp_check_reads_down_with_no_latency() -> None:
    status, latency, detail = health_status(
        signal=None,
        detected=_detected(),
        units=[],
        processes=[_process("redis-server")],
        checks=[_check("redis-tcp", "down", None, "timeout")],
    )

    assert (status, latency, detail) == ("down", None, "redis-tcp: timeout")


def test_a_running_unit_is_presence_even_though_the_process_table_is_empty() -> None:
    status, _latency, detail = health_status(
        signal=None,
        detected=_detected("redis", unit="redis-server.service", ports=()),
        units=[_unit("cron.service", "active"), _unit("redis-server.service", "active")],
        processes=[],
        checks=[],
    )

    assert (status, detail) == ("ok", "present")


def test_an_inactive_unit_reads_down_naming_the_unit() -> None:
    status, _latency, detail = health_status(
        signal=None,
        detected=_detected("redis", unit="redis-server.service", ports=()),
        units=[_unit("redis-server.service", "inactive")],
        processes=[],
        checks=[_check("redis-tcp", "ok", 2)],
    )

    assert (status, detail) == ("down", "unit inactive")


def test_a_failing_check_names_itself_and_its_reason_in_the_detail() -> None:
    _status, _latency, detail = health_status(
        signal=None,
        detected=_detected(),
        units=[],
        processes=[_process("redis-server")],
        checks=[_check("redis-tcp", "down", 3, "connection refused")],
    )

    assert detail == "redis-tcp: connection refused"


def test_a_failing_check_without_a_reason_falls_back_to_its_status() -> None:
    _status, _latency, detail = health_status(
        signal=None,
        detected=_detected(),
        units=[],
        processes=[_process("redis-server")],
        checks=[_check("redis-tcp", "degraded", 3, None)],
    )

    assert detail == "redis-tcp: degraded"


def test_a_present_service_with_all_checks_ok_says_so() -> None:
    status, latency, detail = health_status(
        signal=None,
        detected=_detected(),
        units=[],
        processes=[_process("redis-server")],
        checks=[_check("redis-tcp", "ok", 2), _check("redis-http", "ok", 7)],
    )

    assert (status, latency, detail) == ("ok", 7, "checks ok")


def test_health_latency_is_the_slowest_check_that_reported_one() -> None:
    _status, latency, _detail = health_status(
        signal=None,
        detected=_detected(),
        units=[],
        processes=[_process("redis-server")],
        checks=[_check("a", "ok", 9), _check("b", "ok", None), _check("c", "ok", 3)],
    )

    assert latency == 9


def test_health_latency_is_none_when_no_check_measured_anything() -> None:
    _status, latency, _detail = health_status(
        signal=None,
        detected=_detected(),
        units=[],
        processes=[_process("redis-server")],
        checks=[_check("a", "unknown", None, "budget")],
    )

    assert latency is None


def test_a_port_only_detection_is_present_while_its_socket_is_reported() -> None:
    status, _latency, detail = health_status(
        signal=None,
        detected=_detected("redis", ports=(6379,), process_name=None),
        units=[],
        processes=[],
        checks=[],
    )

    assert (status, detail) == ("ok", "present")


def test_a_port_only_detection_with_no_ports_is_down() -> None:
    status, _latency, detail = health_status(
        signal=None,
        detected=_detected("redis", ports=(), process_name=None),
        units=[],
        processes=[],
        checks=[_check("redis-tcp", "ok", 1)],
    )

    assert (status, detail) == ("down", "process missing")


def test_a_signal_naming_a_stopped_unit_words_the_absence_as_unit_inactive() -> None:
    status, _latency, detail = health_status(
        signal=_signal("redis", state="failed"),
        detected=_detected("redis", unit=None, ports=()),
        units=[],
        processes=[],
        checks=[],
    )

    assert (status, detail) == ("down", "unit inactive")


def test_a_generic_detection_is_healthy_while_its_process_runs() -> None:
    status, _latency, detail = health_status(
        signal=None,
        detected=_detected(
            "generic", display_name="mysteryd", ports=(9999,), process_name="mysteryd"
        ),
        units=[],
        processes=[_process("mysteryd")],
        checks=[],
    )

    assert (status, detail) == ("ok", "present")


def test_a_generic_detection_goes_down_when_its_process_disappears() -> None:
    status, _latency, detail = health_status(
        signal=None,
        detected=_detected(
            "generic", display_name="mysteryd", ports=(9999,), process_name="mysteryd"
        ),
        units=[],
        processes=[],
        checks=[_check("tcp-9999", "ok", 1)],
    )

    assert (status, detail) == ("down", "process missing")


def test_a_detection_with_an_unknown_signature_is_judged_on_its_own_process() -> None:
    """A hand-built detection naming no catalogue signature still gets an answer."""
    status, _latency, detail = health_status(
        signal=None,
        detected=_detected(
            "homegrown", display_name="homegrown", ports=(), process_name="homegrown"
        ),
        units=[],
        processes=[_process("homegrown")],
        checks=[],
    )

    assert (status, detail) == ("ok", "present")


# --------------------------------------------------------------------------- apply


async def test_a_first_report_upserts_one_row_per_matched_service(
    fake_session: _FakeSession,
    host: Any,
    published: list[tuple[str, str, dict[str, Any]]],
    make_inventory: Callable[..., InventoryBlock],
) -> None:
    transitions = await apply_inventory(fake_session, host, _sim_inventory(make_inventory), now=NOW)

    assert _identities(fake_session.services) == [("nginx", None), ("redis", None)]
    assert [row.first_seen_at for row in fake_session.services] == [NOW, NOW]
    assert [row.last_seen_at for row in fake_session.services] == [NOW, NOW]
    assert [row.written for row in fake_session.services] == [(), ()]
    assert [(event.status, event.detail, event.created_at) for event in fake_session.events] == [
        ("ok", "present", NOW),
        ("ok", "present", NOW),
    ]
    assert [(item.signature, item.from_status, item.to_status) for item in transitions] == [
        ("nginx", "unknown", "ok"),
        ("redis", "unknown", "ok"),
    ]
    assert [(topic, kind) for topic, kind, _data in published] == [
        (HOST_TOPIC, "service.health"),
        (HOST_TOPIC, "service.health"),
    ]
    assert [data["signature"] for _topic, _kind, data in published] == ["nginx", "redis"]


async def test_a_second_identical_report_writes_no_event_and_keeps_first_seen(
    fake_session: _FakeSession,
    host: Any,
    published: list[tuple[str, str, dict[str, Any]]],
    make_inventory: Callable[..., InventoryBlock],
) -> None:
    inventory = _sim_inventory(make_inventory)
    await apply_inventory(fake_session, host, inventory, now=NOW)
    published.clear()

    transitions = await apply_inventory(fake_session, host, inventory, now=LATER)

    assert transitions == []
    assert len(fake_session.services) == 2
    assert len(fake_session.events) == 2
    assert published == []
    assert [row.first_seen_at for row in fake_session.services] == [NOW, NOW]
    assert [row.last_seen_at for row in fake_session.services] == [LATER, LATER]
    # The conflict update sets last_seen_at then display_name and nothing else:
    # first_seen_at is never rewritten, so each row keeps the moment it was first seen.
    assert [row.written for row in fake_session.services] == [
        ("last_seen_at", "display_name"),
        ("last_seen_at", "display_name"),
    ]


async def test_stopping_redis_appends_one_event_and_publishes_once_on_the_host_topic(
    fake_session: _FakeSession,
    host: Any,
    published: list[tuple[str, str, dict[str, Any]]],
    make_inventory: Callable[..., InventoryBlock],
) -> None:
    await apply_inventory(fake_session, host, _sim_inventory(make_inventory, redis=True), now=NOW)
    published.clear()

    transitions = await apply_inventory(
        fake_session, host, _sim_inventory(make_inventory, redis=False), now=LATER
    )

    assert transitions == [
        Transition(
            service_id=2,
            signature="redis",
            from_status="ok",
            to_status="down",
            occurred_at=LATER,
        )
    ]
    assert len(fake_session.events) == 3
    stopped = fake_session.events[-1]
    assert (stopped.service_id, stopped.status, stopped.latency_ms, stopped.detail) == (
        2,
        "down",
        None,
        "process missing",
    )
    # One push for the one change, not one per report and not one for the unchanged nginx.
    assert published == [
        (
            HOST_TOPIC,
            "service.health",
            {"service_id": 2, "signature": "redis", "status": "down", "latency_ms": None},
        )
    ]


async def test_a_service_already_down_appends_nothing_more(
    fake_session: _FakeSession,
    host: Any,
    published: list[tuple[str, str, dict[str, Any]]],
    make_inventory: Callable[..., InventoryBlock],
) -> None:
    await apply_inventory(fake_session, host, _sim_inventory(make_inventory, redis=True), now=NOW)
    await apply_inventory(
        fake_session, host, _sim_inventory(make_inventory, redis=False), now=LATER
    )
    published.clear()

    transitions = await apply_inventory(
        fake_session, host, _sim_inventory(make_inventory, redis=False), now=LATER_STILL
    )

    assert transitions == []
    assert len(fake_session.events) == 3
    assert published == []


async def test_a_report_matching_no_signature_marks_every_known_service_down(
    fake_session: _FakeSession,
    host: Any,
    published: list[tuple[str, str, dict[str, Any]]],
    make_inventory: Callable[..., InventoryBlock],
) -> None:
    """A host that keeps reporting but matches nothing has stopped what it used to run."""
    await apply_inventory(fake_session, host, _sim_inventory(make_inventory), now=NOW)
    published.clear()

    silent = make_inventory(
        systemd=False,
        processes=[{"pid": 900, "name": "some-internal-daemon"}],
    )
    transitions = await apply_inventory(fake_session, host, silent, now=LATER)

    assert [(item.signature, item.from_status, item.to_status) for item in transitions] == [
        ("nginx", "ok", "down"),
        ("redis", "ok", "down"),
    ]
    assert [event.detail for event in fake_session.events[-2:]] == [
        "process missing",
        "process missing",
    ]
    assert [data["signature"] for _topic, _kind, data in published] == ["nginx", "redis"]


async def test_a_generic_row_keeps_its_identity_while_its_name_follows_the_report(
    fake_session: _FakeSession,
    host: Any,
    make_inventory: Callable[..., InventoryBlock],
) -> None:
    first = make_inventory(
        systemd=False,
        processes=[{"pid": 900, "name": "alpha-daemon"}],
        listening_ports=[_listener(9100, "alpha-daemon")],
    )
    await apply_inventory(fake_session, host, first, now=NOW)

    second = make_inventory(
        systemd=False,
        processes=[{"pid": 901, "name": "beta-daemon"}],
        listening_ports=[_listener(9100, "beta-daemon")],
    )
    await apply_inventory(fake_session, host, second, now=LATER)

    assert _identities(fake_session.services) == [("generic", None)]
    row = fake_session.services[0]
    assert row.display_name == "beta-daemon"
    assert row.first_seen_at == NOW
    assert row.written == ("last_seen_at", "display_name")


async def test_a_unit_keyed_service_that_disappears_reads_unit_inactive(
    fake_session: _FakeSession,
    host: Any,
    make_inventory: Callable[..., InventoryBlock],
) -> None:
    running = make_inventory(
        systemd=True,
        units=[{"name": "nginx.service", "active_state": "active"}],
    )
    await apply_inventory(fake_session, host, running, now=NOW)
    assert _identities(fake_session.services) == [("nginx", "nginx.service")]

    after = make_inventory(
        systemd=True,
        processes=[{"pid": 55, "name": "redis-server"}],
        listening_ports=[_listener(6379, "redis-server")],
    )
    transitions = await apply_inventory(fake_session, host, after, now=LATER)

    assert [item for item in transitions if item.signature == "nginx"] == [
        Transition(
            service_id=1,
            signature="nginx",
            from_status="ok",
            to_status="down",
            occurred_at=LATER,
        )
    ]
    assert (fake_session.events[-1].service_id, fake_session.events[-1].status) == (1, "down")
    assert fake_session.events[-1].detail == "unit inactive"


async def test_a_report_without_systemd_ignores_the_units_it_lists(
    fake_session: _FakeSession,
    host: Any,
    make_inventory: Callable[..., InventoryBlock],
) -> None:
    """Plan 0.10.1: a host that reports ``systemd: false`` has no units to match."""
    inventory = make_inventory(
        systemd=False,
        units=[{"name": "nginx.service", "active_state": "active"}],
    )

    transitions = await apply_inventory(fake_session, host, inventory, now=NOW)

    assert transitions == []
    assert fake_session.statements == []


async def test_an_empty_inventory_returns_no_transitions_and_writes_nothing(
    fake_session: _FakeSession,
    host: Any,
    make_inventory: Callable[..., InventoryBlock],
) -> None:
    transitions = await apply_inventory(fake_session, host, make_inventory(), now=NOW)

    assert transitions == []
    assert fake_session.statements == []


async def test_a_database_error_propagates_for_the_callers_savepoint(
    host: Any,
    make_inventory: Callable[..., InventoryBlock],
) -> None:
    """Discovery never swallows a write failure; ingest rolls its savepoint back.

    The savepoint and the accepted report that survives it are proved against
    PostgreSQL in ``tests/integration/test_discovery.py``.
    """
    session = _FakeSession(failure=RuntimeError("services upsert failed"))

    with pytest.raises(RuntimeError, match="services upsert failed"):
        await apply_inventory(session, host, _sim_inventory(make_inventory), now=NOW)


async def test_a_naive_now_is_refused_before_any_statement(
    fake_session: _FakeSession,
    host: Any,
    make_inventory: Callable[..., InventoryBlock],
) -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        await apply_inventory(
            fake_session,
            host,
            _sim_inventory(make_inventory),
            now=datetime(2026, 5, 4, 10, 15, 30),
        )

    assert fake_session.statements == []


async def test_the_default_stamp_is_a_timezone_aware_utc_instant(
    fake_session: _FakeSession,
    host: Any,
    make_inventory: Callable[..., InventoryBlock],
) -> None:
    transitions = await apply_inventory(fake_session, host, _sim_inventory(make_inventory))

    assert transitions
    assert all(item.occurred_at.tzinfo is UTC for item in transitions)


async def test_a_probe_detail_longer_than_the_stored_bound_is_clipped(
    fake_session: _FakeSession,
    host: Any,
    make_inventory: Callable[..., InventoryBlock],
) -> None:
    long_reason = "timed out after " + "x" * 400
    signal = _signal(
        "redis",
        state="active",
        ports=(6379,),
        checks=(_check("redis-tcp", "down", 250, long_reason),),
    )

    await apply_inventory(fake_session, host, _sim_inventory(make_inventory), [signal], now=NOW)

    stored = fake_session.events[-1]
    assert stored.status == "down"
    assert stored.latency_ms == 250
    assert stored.detail.startswith("redis-tcp: timed out after ")
    assert stored.detail.endswith("...")
    assert len(stored.detail) <= 256


async def test_an_unrecognised_service_is_recorded_as_generic_without_raising(
    fake_session: _FakeSession,
    host: Any,
    make_inventory: Callable[..., InventoryBlock],
) -> None:
    inventory = make_inventory(
        systemd=False,
        processes=[{"pid": 900, "name": "some-internal-daemon"}],
        listening_ports=[_listener(9999, "some-internal-daemon")],
    )

    transitions = await apply_inventory(fake_session, host, inventory, now=NOW)

    assert [(row.signature, row.unit, row.display_name) for row in fake_session.services] == [
        ("generic", None, "some-internal-daemon")
    ]
    assert [(item.from_status, item.to_status) for item in transitions] == [("unknown", "ok")]


# --------------------------------------------------------------------- signal merging


async def test_an_agent_signal_merges_into_the_catalogue_detection(
    fake_session: _FakeSession,
    host: Any,
    make_inventory: Callable[..., InventoryBlock],
) -> None:
    signal = _signal(
        "redis",
        state="active",
        ports=(6379, 16379),
        checks=(_check("redis-tcp", "ok", 2),),
    )

    await apply_inventory(fake_session, host, _sim_inventory(make_inventory), [signal], now=NOW)

    assert _identities(fake_session.services) == [("nginx", None), ("redis", None)]
    assert [
        (event.service_id, event.status, event.latency_ms, event.detail)
        for event in fake_session.events
    ] == [(1, "ok", None, "present"), (2, "ok", 2, "checks ok")]
    items = await list_services(fake_session, host_id=HOST_ID)
    assert {item.service.signature: item.service.ports for item in items} == {
        "nginx": [80],
        "redis": [6379, 16379],
    }
    assert {item.service.signature: item.service.process for item in items} == {
        "nginx": "nginx",
        "redis": "redis-server",
    }


async def test_a_service_the_host_named_no_process_for_reports_no_process(
    fake_session: _FakeSession,
    host: Any,
    make_inventory: Callable[..., InventoryBlock],
) -> None:
    inventory = make_inventory(listening_ports=[_listener(80, None)])
    signal = _signal("mysql", ports=(3306,))

    await apply_inventory(fake_session, host, inventory, [signal], now=NOW)

    items = await list_services(fake_session, host_id=HOST_ID)
    assert {item.service.signature: item.service.process for item in items} == {
        "nginx": None,
        "mysql": None,
    }


async def test_a_signal_for_a_service_the_catalogue_missed_becomes_its_own_row(
    fake_session: _FakeSession,
    host: Any,
    make_inventory: Callable[..., InventoryBlock],
) -> None:
    signal = _signal(
        "postgres",
        state="unknown",
        ports=(5432,),
        checks=(_check("postgres-tcp", "down", 2, "connection refused"),),
    )

    await apply_inventory(fake_session, host, _sim_inventory(make_inventory), [signal], now=NOW)

    assert _identities(fake_session.services) == [
        ("nginx", None),
        ("redis", None),
        ("postgres", None),
    ]
    postgres = fake_session.services[-1]
    assert postgres.display_name == "PostgreSQL"
    assert postgres.written == ()
    event = fake_session.events[-1]
    assert (event.service_id, event.status, event.latency_ms, event.detail) == (
        postgres.id,
        "down",
        2,
        "postgres-tcp: connection refused",
    )


async def test_an_unknown_signal_signature_is_recorded_as_generic(
    fake_session: _FakeSession,
    host: Any,
    make_inventory: Callable[..., InventoryBlock],
) -> None:
    signal = _signal("homegrown", unit="homegrown.service", ports=(9999,))

    await apply_inventory(fake_session, host, make_inventory(), [signal], now=NOW)

    assert [(row.signature, row.unit, row.display_name) for row in fake_session.services] == [
        ("generic", None, "Service")
    ]
    assert (fake_session.events[0].status, fake_session.events[0].detail) == ("ok", "present")


async def test_a_signal_naming_an_empty_unit_records_no_unit(
    fake_session: _FakeSession,
    host: Any,
    make_inventory: Callable[..., InventoryBlock],
) -> None:
    signal = _signal("redis", unit="", state="active", ports=(6379,))

    await apply_inventory(fake_session, host, make_inventory(), [signal], now=NOW)

    assert _identities(fake_session.services) == [("redis", None)]


async def test_two_signals_for_one_signature_merge_their_checks_and_ports(
    fake_session: _FakeSession,
    host: Any,
    make_inventory: Callable[..., InventoryBlock],
) -> None:
    signals = [
        _signal("redis", ports=(6379,), checks=(_check("a", "ok", 1),)),
        _signal("redis", ports=(16379,), checks=(_check("b", "degraded", 5, "slow"),)),
    ]

    await apply_inventory(fake_session, host, make_inventory(), signals, now=NOW)

    assert len(fake_session.services) == 1
    event = fake_session.events[-1]
    assert (event.status, event.latency_ms, event.detail) == ("degraded", 5, "b: slow")
    items = await list_services(fake_session, host_id=HOST_ID)
    assert items[0].service.ports == [6379, 16379]


async def test_two_postgres_instance_signals_stay_two_rows(
    fake_session: _FakeSession,
    host: Any,
    make_inventory: Callable[..., InventoryBlock],
) -> None:
    signals = [
        _signal("postgres", unit="postgresql@12-main.service"),
        _signal("postgres", unit="postgresql@13-main.service"),
    ]

    await apply_inventory(fake_session, host, make_inventory(), signals, now=NOW)

    assert _identities(fake_session.services) == [
        ("postgres", "postgresql@12-main.service"),
        ("postgres", "postgresql@13-main.service"),
    ]
    # No active unit and no running process backs either instance, so both read down.
    assert [(event.status, event.detail) for event in fake_session.events] == [
        ("down", "unit inactive"),
        ("down", "unit inactive"),
    ]


async def test_a_signal_for_a_matched_signature_keeps_the_catalogue_unit(
    fake_session: _FakeSession,
    host: Any,
    make_inventory: Callable[..., InventoryBlock],
) -> None:
    inventory = make_inventory(
        systemd=True,
        units=[{"name": "redis-server.service", "active_state": "active"}],
    )
    signal = _signal("redis", unit="redis.service", state="active", ports=(6379,))

    await apply_inventory(fake_session, host, inventory, [signal], now=NOW)

    assert _identities(fake_session.services) == [("redis", "redis-server.service")]
    assert (fake_session.events[0].status, fake_session.events[0].detail) == ("ok", "present")


async def test_forget_host_drops_the_ports_and_process_the_read_path_shows(
    fake_session: _FakeSession,
    host: Any,
    make_inventory: Callable[..., InventoryBlock],
) -> None:
    await apply_inventory(fake_session, host, _sim_inventory(make_inventory), now=NOW)
    before = await list_services(fake_session, host_id=HOST_ID)
    assert {item.service.signature: item.service.ports for item in before} == {
        "nginx": [80],
        "redis": [6379],
    }
    assert {item.service.signature: item.service.process for item in before} == {
        "nginx": "nginx",
        "redis": "redis-server",
    }

    discovery.forget_host(HOST_ID)

    after = await list_services(fake_session, host_id=HOST_ID)
    assert [item.service.ports for item in after] == [[], []]
    assert [item.service.process for item in after] == [None, None]


async def test_the_detection_memory_is_bounded_and_evicts_the_oldest_host(
    fake_session: _FakeSession,
    monkeypatch: pytest.MonkeyPatch,
    make_inventory: Callable[..., InventoryBlock],
) -> None:
    """The remembered ports and process names are per host, oldest host dropped first."""
    monkeypatch.setattr(discovery, "MAX_TRACKED_HOSTS", 1)
    fake_session.host_names[OTHER_HOST_ID] = "web-2"

    await apply_inventory(fake_session, _host(), _sim_inventory(make_inventory), now=NOW)
    await apply_inventory(
        fake_session, _host(OTHER_HOST_ID), _sim_inventory(make_inventory), now=LATER
    )

    evicted = await list_services(fake_session, host_id=HOST_ID)
    assert [item.service.ports for item in evicted] == [[], []]
    assert [item.service.process for item in evicted] == [None, None]
    kept = await list_services(fake_session, host_id=OTHER_HOST_ID)
    assert [item.service.ports for item in kept] == [[80], [6379]]
    assert [item.service.process for item in kept] == ["nginx", "redis-server"]


async def test_the_read_path_filters_by_signature_and_answers_empty_for_no_match(
    fake_session: _FakeSession,
    host: Any,
    make_inventory: Callable[..., InventoryBlock],
) -> None:
    await apply_inventory(fake_session, host, _sim_inventory(make_inventory), now=NOW)

    filtered = await list_services(fake_session, signature="redis")
    assert [item.service.signature for item in filtered] == ["redis"]
    assert await list_services(fake_session, signature="mysql") == []


async def test_last_check_follows_the_hosts_latest_report_while_a_steady_service_keeps_one_event(
    fake_session: _FakeSession,
    host: Any,
    make_inventory: Callable[..., InventoryBlock],
) -> None:
    """A healthy service is re-checked every report even though no health event is appended."""
    inventory = _sim_inventory(make_inventory)
    await apply_inventory(fake_session, host, inventory, now=NOW)
    await apply_inventory(fake_session, host, inventory, now=LATER)
    fake_session.host_last_report_at[HOST_ID] = LATER

    listed = await list_services(fake_session, host_id=HOST_ID)

    assert [(item.service.signature, item.status, item.last_check) for item in listed] == [
        ("nginx", "ok", LATER),
        ("redis", "ok", LATER),
    ]
    assert len(fake_session.events) == 2
    assert [item.service.last_seen_at for item in listed] == [LATER, LATER]


async def test_last_check_falls_back_to_the_latest_event_for_a_host_with_no_report(
    fake_session: _FakeSession,
    host: Any,
    make_inventory: Callable[..., InventoryBlock],
) -> None:
    """A row whose host carries no ``last_report_at`` reads the latest event's instant."""
    await apply_inventory(fake_session, host, _sim_inventory(make_inventory), now=NOW)

    listed = await list_services(fake_session, host_id=HOST_ID)

    assert [(item.status, item.last_check) for item in listed] == [("ok", NOW), ("ok", NOW)]


async def test_last_check_is_absent_for_a_service_with_no_health_event(
    fake_session: _FakeSession,
    host: Any,
    make_inventory: Callable[..., InventoryBlock],
) -> None:
    """A never-probed service reads ``unknown`` with no last check, whatever the host reports."""
    await apply_inventory(fake_session, host, _sim_inventory(make_inventory), now=NOW)
    fake_session.events.clear()
    fake_session.host_last_report_at[HOST_ID] = LATER

    listed = await list_services(fake_session, host_id=HOST_ID)

    assert [(item.status, item.last_check) for item in listed] == [
        ("unknown", None),
        ("unknown", None),
    ]
