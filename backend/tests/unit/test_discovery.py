"""Unit tests for the pure half of ``app.services.discovery`` (plan 0.4.8 feature 5).

What is asserted here needs no database: the fixed signature catalogue, the way a
report's units, processes and listening sockets become detections, the merge of the
agent's own ``services[]`` signals, and the health precedence that makes a stopped
process read ``down`` whatever a stale probe said. A listening socket bound to a
loopback address other than 127.0.0.1 or ::1 is Docker's embedded resolver on the
host's sandbox and yields no detection at all.

The database half — one row per service under ``UNIQUE NULLS NOT DISTINCT``, a
health event only on a transition, a ``service.health`` push per change and the
savepoint that keeps a discovery defect out of ingest — is covered by
``tests/integration/test_discovery.py``.
"""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from app.schemas.agent import (
    ListeningPort,
    ProcessInfo,
    ServiceCheckResult,
    ServiceSignalIn,
    SystemdUnit,
)
from app.schemas.services import ServiceStatus
from app.services import discovery
from app.services.discovery import (
    GENERIC,
    SIGNATURES,
    DetectedService,
    Transition,
    health_status,
    match_signature,
)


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


# --------------------------------------------------------------------------- surface


def test_the_module_exports_the_documented_surface() -> None:
    assert set(discovery.__all__) == {
        "GENERIC",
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

    # The fallback is not part of SIGNATURES: it is what an unmatched socket
    # becomes, never something the catalogue matches.
    assert GENERIC.name == "generic"
    assert GENERIC.display_name == "Service"
    assert GENERIC.units == ()
    assert GENERIC.processes == ()
    assert GENERIC.ports == ()
    assert GENERIC.default_check == "tcp"


def test_transitions_and_detections_are_frozen_records() -> None:
    detected = _detected()
    with pytest.raises(AttributeError):
        detected.unit = "redis.service"  # type: ignore[misc]

    transition = Transition(
        service_id=4,
        signature="redis",
        from_status="unknown",
        to_status="ok",
        occurred_at=datetime(2026, 5, 4, tzinfo=UTC),
    )
    assert transition.to_status == "ok"


# --------------------------------------------------------------------------- matching


def test_nginx_and_redis_on_a_systemd_less_host_yield_two_unitless_detections() -> None:
    """Validation case 1: the simulated host's shape — processes and ports only."""
    detections = match_signature(
        units=[],
        processes=[_process("nginx", 21), _process("redis-server", 55)],
        listening_ports=[_port(80, "nginx"), _port(6379, "redis-server")],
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


def test_a_systemd_host_reports_the_unit_it_matched() -> None:
    """Validation case 5, first half: the unit name travels into the detection."""
    detections = match_signature(
        units=[_unit("nginx.service", "active")],
        processes=[_process("nginx")],
        listening_ports=[_port(80, "nginx")],
    )

    found = _by_signature(detections)
    assert found["nginx"].unit == "nginx.service"


def test_a_host_without_units_still_detects_nginx_from_process_and_port() -> None:
    """Validation case 5, second half: systemd absent, the service still appears."""
    detections = match_signature(
        units=[],
        processes=[_process("nginx")],
        listening_ports=[_port(80, "nginx")],
    )

    found = _by_signature(detections)
    assert sorted(found) == ["nginx"]
    assert found["nginx"].unit is None
    assert found["nginx"].ports == (80,)


def test_the_template_pattern_matches_a_postgres_instance_unit() -> None:
    detections = match_signature(
        units=[_unit("postgresql@12-main.service", "active")],
        processes=[],
        listening_ports=[],
    )

    found = _by_signature(detections)
    assert found["postgres"].unit == "postgresql@12-main.service"
    assert found["postgres"].ports == ()


def test_the_template_pattern_does_not_match_another_service() -> None:
    assert discovery._unit_matches("postgresql@*.service", "postgresql@12-main.service") is True
    assert discovery._unit_matches("postgresql@*.service", "postgresql.service") is False
    assert discovery._unit_matches("postgresql@*.service", "postgresql@12-main.timer") is False
    assert discovery._unit_matches("nginx.service", "nginx.service") is True
    assert discovery._unit_matches("nginx.service", "nginx.service.d") is False


def test_an_inactive_unit_is_still_detected_so_its_health_can_read_down() -> None:
    detections = match_signature(
        units=[_unit("redis-server.service", "inactive")],
        processes=[],
        listening_ports=[],
    )

    found = _by_signature(detections)
    assert found["redis"].unit == "redis-server.service"
    assert found["redis"].ports == ()


def test_the_active_unit_is_the_one_a_detection_reports_when_several_match() -> None:
    detections = match_signature(
        units=[_unit("redis.service", "inactive"), _unit("redis-server.service", "active")],
        processes=[],
        listening_ports=[],
    )

    found = _by_signature(detections)
    assert found["redis"].unit == "redis-server.service"


def test_a_signature_port_with_no_resolvable_owner_is_detected_without_a_process() -> None:
    detections = match_signature(
        units=[],
        processes=[],
        listening_ports=[_port(6379, None)],
    )

    found = _by_signature(detections)
    assert found["redis"].ports == (6379,)
    assert found["redis"].process_name is None


def test_nginx_ports_are_the_intersection_with_its_signature_ports_and_nothing_else() -> None:
    """A second socket the process holds is claimed, so it never becomes generic."""
    detections = match_signature(
        units=[],
        processes=[_process("nginx")],
        listening_ports=[_port(80, "nginx"), _port(8443, "nginx")],
    )

    found = _by_signature(detections)
    assert sorted(found) == ["nginx"]
    assert found["nginx"].ports == (80,)


def test_nginx_on_the_stack_port_is_attributed_when_the_socket_owner_is_unknown() -> None:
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


def test_a_signature_matched_only_by_its_process_reports_the_ports_it_holds() -> None:
    detections = match_signature(
        units=[],
        processes=[_process("nginx")],
        listening_ports=[_port(8443, "nginx"), _port(9000, "nginx")],
    )

    found = _by_signature(detections)
    assert found["nginx"].ports == (8443, 9000)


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


def test_an_unknown_process_on_a_port_yields_one_generic_detection() -> None:
    """Validation case 4: an unknown listener is generic, never an error."""
    detections = match_signature(
        units=[],
        processes=[_process("nginx"), _process("mysteryd")],
        listening_ports=[_port(80, "nginx"), _port(9999, "mysteryd")],
    )

    found = _by_signature(detections)
    assert sorted(found) == ["generic", "nginx"]
    assert found["generic"].display_name == "mysteryd"
    assert found["generic"].process_name == "mysteryd"
    assert found["generic"].ports == (9999,)
    assert found["generic"].unit is None


def test_two_unknown_processes_aggregate_into_one_generic_detection() -> None:
    """One host gets one NULL-unit generic row, so the ports are aggregated."""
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


def test_a_known_port_owned_by_a_stranger_is_claimed_by_its_signature() -> None:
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


def test_an_empty_inventory_yields_no_detections() -> None:
    """Validation case 7: nothing observed is no detections, not an error."""
    assert match_signature(units=[], processes=[], listening_ports=[]) == []


def test_a_unit_no_signature_names_is_ignored() -> None:
    detections = match_signature(
        units=[_unit("cron.service", "active"), _unit("nginx.service", "active")],
        processes=[],
        listening_ports=[],
    )

    assert [detected.signature for detected in detections] == ["nginx"]


def test_the_generic_signature_names_no_unit_pattern() -> None:
    assert discovery._matched_units(GENERIC, [_unit("nginx.service", "active")]) == []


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
    """Validation case 6: absence first, then the worst of the checks."""
    status, _latency, _detail = health_status(
        signal=None,
        detected=_detected(),
        units=[],
        processes=[_process("redis-server")] if present else [],
        checks=checks,
    )

    assert status == expected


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


def test_a_stored_health_detail_is_clipped_to_the_bound() -> None:
    clipped = discovery._clip_detail("x" * (discovery._MAX_DETAIL_CHARS + 100))

    assert len(clipped) == discovery._MAX_DETAIL_CHARS
    assert clipped.endswith("...")
    assert discovery._clip_detail("  short  ") == "short"


def test_the_clock_defaults_to_now_and_refuses_a_naive_value() -> None:
    assert discovery._aware(None).tzinfo is UTC
    with pytest.raises(ValueError, match="timezone-aware"):
        discovery._aware(datetime(2026, 5, 4, 10, 0))


def test_the_port_cache_evicts_the_oldest_host_and_forgets_on_demand() -> None:
    discovery.forget_host("host-first")
    discovery.forget_host("host-last")
    for index in range(discovery.MAX_TRACKED_HOSTS + 1):
        discovery._remember_ports(f"host-{index}", {("nginx", None): (index,)})

    assert discovery._ports_for("host-0", "nginx", None) == ()
    assert discovery._ports_for(f"host-{discovery.MAX_TRACKED_HOSTS}", "nginx", None) == (
        discovery.MAX_TRACKED_HOSTS,
    )

    discovery.forget_host(f"host-{discovery.MAX_TRACKED_HOSTS}")
    assert discovery._ports_for(f"host-{discovery.MAX_TRACKED_HOSTS}", "nginx", None) == ()


# --------------------------------------------------------------------------- merging


def test_a_signal_folds_its_checks_and_ports_into_the_catalogue_detection() -> None:
    detections = match_signature(
        units=[],
        processes=[_process("nginx"), _process("redis-server")],
        listening_ports=[_port(80, "nginx"), _port(6379, "redis-server")],
    )
    candidate = next(
        item
        for item in discovery._merge_signals(
            detections,
            [
                _signal(
                    "redis", state="active", ports=(6379,), checks=(_check("redis-tcp", "ok", 1),)
                )
            ],
        )
        if item.detected.signature == "redis"
    )

    assert candidate.detected.unit is None
    assert candidate.checks == (_check("redis-tcp", "ok", 1),)
    assert candidate.signal is not None
    assert candidate.signal.state == "active"


def test_a_signal_the_catalogue_did_not_match_becomes_a_candidate_of_its_own() -> None:
    merged = discovery._merge_signals(
        [],
        [
            _signal(
                "postgres", state="unknown", checks=(_check("postgres-tcp", "down", 2, "refused"),)
            )
        ],
    )

    assert len(merged) == 1
    assert merged[0].detected.signature == "postgres"
    assert merged[0].detected.display_name == "PostgreSQL"
    assert merged[0].detected.unit is None
    assert merged[0].detected.process_name is None
    assert merged[0].checks == (_check("postgres-tcp", "down", 2, "refused"),)


def test_an_unknown_signature_in_a_signal_is_read_as_generic() -> None:
    merged = discovery._merge_signals([], [_signal("homegrown", unit="x.service", ports=(9999,))])

    assert len(merged) == 1
    assert merged[0].detected.signature == "generic"
    assert merged[0].detected.unit is None
    assert merged[0].detected.ports == (9999,)


def test_an_empty_signal_unit_is_no_unit() -> None:
    merged = discovery._merge_signals([], [_signal("redis", unit="", ports=(6379,))])

    assert merged[0].detected.unit is None


def test_two_signals_for_one_signature_and_unit_merge_their_checks_and_ports() -> None:
    merged = discovery._merge_signals(
        [],
        [
            _signal("redis", ports=(6379,), checks=(_check("a", "ok", 1),)),
            _signal("redis", ports=(16379,), checks=(_check("b", "degraded", 5, "slow"),)),
        ],
    )

    assert len(merged) == 1
    assert merged[0].detected.ports == (6379, 16379)
    assert [check.name for check in merged[0].checks] == ["a", "b"]


def test_two_postgres_instances_stay_two_candidates() -> None:
    merged = discovery._merge_signals(
        [],
        [
            _signal("postgres", unit="postgresql@12-main.service"),
            _signal("postgres", unit="postgresql@13-main.service"),
        ],
    )

    assert [item.detected.unit for item in merged] == [
        "postgresql@12-main.service",
        "postgresql@13-main.service",
    ]


def test_a_signal_for_a_matched_signature_keeps_the_catalogue_unit() -> None:
    detections = match_signature(
        units=[_unit("redis-server.service", "active")],
        processes=[],
        listening_ports=[],
    )
    merged = discovery._merge_signals(detections, [_signal("redis", unit="redis.service")])

    assert len(merged) == 1
    assert merged[0].detected.unit == "redis-server.service"
