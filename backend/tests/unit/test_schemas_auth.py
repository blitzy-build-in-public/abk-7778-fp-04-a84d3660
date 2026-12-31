"""Unit tests for the authentication, ticket and stream contracts in ``app.schemas.auth``.

The module owns every body that hands out a credential or opens a dashboard socket
(plan 0.4.5, 0.7.3), and this suite pins the parts a defect there would break at runtime:

* **The ticket surface and its parameter allowlist.** ``TicketRequest`` accepts exactly the
  parameters of the resource it names — none for the dashboard stream, ``host_id`` plus
  ``source_id`` for a log tail, ``host_id`` plus ``container_id`` for a container log — and
  gates each id's grammar before a ticket is minted, so a malformed or cross-surface request
  fails at the edge rather than as a half-bound ticket no socket can consume. A ``source_id``
  that passes is kept in its canonical decimal spelling, so the ticket's digest matches the
  query-string spelling the socket handshake presents.
* **The stream envelope.** ``StreamEnvelope`` defaults ``v`` to 1, rejects a naive timestamp and
  serialises ``ts`` to ISO-8601 text in both dump modes, so an envelope reaches the socket as
  JSON without a second conversion; every documented type validates on every documented topic.
* **The credential and identity bodies.** ``TokenResponse`` carries exactly the two members
  plan 0.7.3 publishes — the access token and its lifetime — and no field that could hold a
  refresh token or a signing secret (plan 0.4.7), ``MeResponse`` projects a user row to
  ``id``/``email``/``role`` and drops the stored hash, and ``LoginRequest`` accepts the
  reserved-domain bootstrap administrator of the local stack.
* **The subscription message.** ``SubscribeMessage`` admits ``subscribe``, ``unsubscribe`` and
  ``ping``, refuses every other action and any unknown key, refuses a ping that names topics,
  accepts an empty subscribe or unsubscribe list as a no-op, and bounds ``topics`` at
  ``MAX_TOPICS`` so an oversized frame fails at message validation instead of in the hub.

Two vocabularies are restated inside the module because the schemas sit below ``app.security``
in the import graph: the ticket surface enum and the Docker container-id grammar. The drift
guards below hold the restatements to ``app.security.tickets`` and ``app.security.allowlist``.
No test reaches a store, a socket or the network: the models are asserted on directly, since
FastAPI validates and serialises through the same pydantic code exercised here.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from pydantic import ValidationError

from app.schemas.auth import (
    MAX_TOPICS,
    LoginRequest,
    MeResponse,
    StreamEnvelope,
    SubscribeMessage,
    TicketRequest,
    TicketResource,
    TicketResponse,
    TokenResponse,
)
from app.schemas.users import ROLES
from app.security import allowlist as security_allowlist
from app.security import tickets as security_tickets
from app.security.tickets import params_digest

NOW = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
HOST_ID = "01ARZ3NDEKTSV4RRFFQ69G5FAV"
CONTAINER_ID = "a1b2c3d4e5f6"
# PostgreSQL's bigint ceiling, 2**63 - 1: the largest source_id the column can hold.
MAX_BIGINT = 2**63 - 1
# The eight envelope types and the four topic spellings plan 0.4.5 names today.
STREAM_TYPES = (
    "host.status",
    "host.metric_summary",
    "alert.state",
    "alert.event",
    "service.health",
    "deployment.status",
    "action.result",
    "stream.lagged",
)
STREAM_TOPICS = ("fleet", "alerts", f"host:{HOST_ID}", "deploy:42")


def _error_shape(
    excinfo: pytest.ExceptionInfo[ValidationError],
) -> list[tuple[str, tuple[object, ...]]]:
    return [(error["type"], error["loc"]) for error in excinfo.value.errors()]


# --------------------------------------------------------------------------- ticket drift guards


def test_the_schema_ticket_resource_matches_the_security_ticket_store() -> None:
    """``app.security.tickets`` declares its own surface enum and the two must not drift.

    The security layer imports the schemas, so the schema may not import it back; both sides
    therefore restate the three surfaces. A surface added or renamed on one alone would let the
    route mint a ticket the store refuses, or the store expect one the route cannot name.
    """
    assert set(TicketResource) == set(security_tickets.TicketResource)
    assert [member.value for member in TicketResource] == [
        member.value for member in security_tickets.TicketResource
    ]
    assert {member.value for member in TicketResource} == {"stream", "logs", "containers"}
    assert all(member.name == member.value for member in TicketResource)


def test_every_schema_resource_has_a_minimum_role_in_the_ticket_store() -> None:
    """The store's role map is keyed by the same three surfaces the request body can name."""
    assert set(security_tickets.RESOURCE_REQUIRED_ROLE) == set(TicketResource)


def _containers_request_accepts(container_id: str) -> bool:
    try:
        TicketRequest.model_validate(
            {"resource": "containers", "params": {"host_id": HOST_ID, "container_id": container_id}}
        )
    except ValidationError:
        return False
    return True


@pytest.mark.parametrize(
    "container_id",
    [
        pytest.param("a" * 12, id="twelve-characters"),
        pytest.param(CONTAINER_ID, id="short-id"),
        pytest.param("f" * 64, id="sixty-four-characters"),
        pytest.param("a" * 11, id="eleven-characters"),
        pytest.param("a" * 65, id="sixty-five-characters"),
        pytest.param(CONTAINER_ID.upper(), id="upper-case-alphabet"),
        pytest.param(CONTAINER_ID + "\n", id="trailing-newline"),
        pytest.param("a" * 11 + "g", id="non-hex-letter"),
    ],
)
def test_the_schema_container_id_grammar_agrees_with_the_allowlist(container_id: str) -> None:
    """The schema restates ``app.security.allowlist.CONTAINER_ID_RE`` and must accept its set.

    The ticket gate and the allowlist gate face the same Docker daemon calls, so a grammar that
    drifted on either side would mint a ticket for a container id the action layer then refuses.
    """
    assert _containers_request_accepts(container_id) == bool(
        security_allowlist.CONTAINER_ID_RE.fullmatch(container_id)
    )


# ------------------------------------------------------------------- ticket request allowlist


def test_a_log_ticket_accepts_its_host_and_source_id() -> None:
    request = TicketRequest.model_validate(
        {"resource": "logs", "params": {"host_id": HOST_ID, "source_id": "7"}}
    )

    assert request.resource is TicketResource.logs
    assert request.params == {"host_id": HOST_ID, "source_id": "7"}
    assert request.model_dump() == {
        "resource": TicketResource.logs,
        "params": {"host_id": HOST_ID, "source_id": "7"},
    }


def test_a_container_ticket_accepts_its_host_and_container_id() -> None:
    request = TicketRequest.model_validate(
        {"resource": "containers", "params": {"host_id": HOST_ID, "container_id": CONTAINER_ID}}
    )

    assert request.resource is TicketResource.containers
    assert request.params == {"host_id": HOST_ID, "container_id": CONTAINER_ID}


@pytest.mark.parametrize(
    "payload",
    [
        pytest.param({"resource": "stream", "params": {}}, id="explicit-empty-params"),
        pytest.param({"resource": "stream"}, id="params-omitted"),
    ],
)
def test_a_stream_ticket_validates_without_any_parameters(payload: dict[str, object]) -> None:
    request = TicketRequest.model_validate(payload)

    assert request.resource is TicketResource.stream
    assert request.params == {}


@pytest.mark.parametrize(
    ("resource", "params", "missing_key"),
    [
        pytest.param("logs", {}, "host_id", id="logs-no-params"),
        pytest.param("logs", {"source_id": "7"}, "host_id", id="logs-source-only"),
        pytest.param("logs", {"host_id": HOST_ID}, "source_id", id="logs-host-only"),
        pytest.param(
            "logs", {"host_id": HOST_ID, "source_id": ""}, "source_id", id="logs-blank-source"
        ),
        pytest.param("containers", {}, "host_id", id="containers-no-params"),
        pytest.param("containers", {"host_id": HOST_ID}, "container_id", id="containers-host-only"),
        pytest.param(
            "containers",
            {"host_id": HOST_ID, "container_id": ""},
            "container_id",
            id="containers-blank-container",
        ),
    ],
)
def test_a_keyed_ticket_missing_a_required_parameter_names_the_missing_key(
    resource: str, params: dict[str, str], missing_key: str
) -> None:
    with pytest.raises(ValidationError) as excinfo:
        TicketRequest.model_validate({"resource": resource, "params": params})

    assert _error_shape(excinfo) == [("value_error", ())]
    assert f"a {resource} ticket requires a non-empty params[{missing_key!r}]" in str(excinfo.value)


@pytest.mark.parametrize("resource", ["logs", "containers"])
def test_a_keyed_ticket_that_omits_params_entirely_still_names_host_id(resource: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        TicketRequest.model_validate({"resource": resource})

    assert f"a {resource} ticket requires a non-empty params['host_id']" in str(excinfo.value)


@pytest.mark.parametrize(
    ("resource", "params", "unexpected"),
    [
        pytest.param("stream", {"host_id": HOST_ID}, "host_id", id="stream-host-id"),
        pytest.param("stream", {"source_id": "7"}, "source_id", id="stream-source-id"),
        pytest.param(
            "stream",
            {"container_id": CONTAINER_ID},
            "container_id",
            id="stream-container-id",
        ),
        pytest.param(
            "logs",
            {"host_id": HOST_ID, "source_id": "7", "container_id": CONTAINER_ID},
            "container_id",
            id="logs-container-id",
        ),
        pytest.param(
            "containers",
            {"host_id": HOST_ID, "container_id": CONTAINER_ID, "source_id": "7"},
            "source_id",
            id="containers-source-id",
        ),
    ],
)
def test_an_unexpected_parameter_is_refused_for_every_resource(
    resource: str, params: dict[str, str], unexpected: str
) -> None:
    with pytest.raises(ValidationError) as excinfo:
        TicketRequest.model_validate({"resource": resource, "params": params})

    accepted = {
        "stream": "no parameters",
        "logs": "host_id, source_id",
        "containers": "host_id, container_id",
    }[resource]
    assert _error_shape(excinfo) == [("value_error", ())]
    assert f"a {resource} ticket accepts {accepted}; unexpected params: {unexpected}" in str(
        excinfo.value
    )


def test_unexpected_parameters_are_reported_in_sorted_order() -> None:
    with pytest.raises(ValidationError) as excinfo:
        TicketRequest.model_validate(
            {
                "resource": "logs",
                "params": {
                    "host_id": HOST_ID,
                    "source_id": "7",
                    "zeta": "1",
                    "alpha": "2",
                },
            }
        )

    assert "unexpected params: alpha, zeta" in str(excinfo.value)


def test_an_unknown_resource_is_refused() -> None:
    """``terminal`` is a real socket surface, but its ticket is minted by session creation."""
    with pytest.raises(ValidationError) as excinfo:
        TicketRequest.model_validate({"resource": "terminal", "params": {}})

    assert _error_shape(excinfo) == [("enum", ("resource",))]


def test_ticket_request_refuses_an_extra_key() -> None:
    with pytest.raises(ValidationError) as excinfo:
        TicketRequest.model_validate({"resource": "stream", "params": {}, "user_id": 3})

    assert _error_shape(excinfo) == [("extra_forbidden", ("user_id",))]


@pytest.mark.parametrize(
    "params",
    [
        pytest.param(["host_id", "source_id"], id="list-of-keys"),
        pytest.param([("host_id", HOST_ID), ("source_id", "7")], id="list-of-pairs"),
        pytest.param(f"host_id={HOST_ID}", id="query-string"),
        pytest.param(None, id="null"),
    ],
)
def test_params_that_are_not_a_mapping_are_refused(params: object) -> None:
    with pytest.raises(ValidationError) as excinfo:
        TicketRequest.model_validate({"resource": "logs", "params": params})

    assert _error_shape(excinfo) == [("dict_type", ("params",))]


# ---------------------------------------------------------------------------- ticket id grammar


@pytest.mark.parametrize(
    "host_id",
    [
        pytest.param(HOST_ID.lower(), id="lower-case-alphabet"),
        pytest.param(HOST_ID[:-1], id="twenty-five-characters"),
        pytest.param(HOST_ID + "0", id="twenty-seven-characters"),
        pytest.param(HOST_ID[:-1] + "I", id="excluded-letter-i"),
        pytest.param(HOST_ID[:-1] + "L", id="excluded-letter-l"),
        pytest.param(HOST_ID[:-1] + "O", id="excluded-letter-o"),
        pytest.param(HOST_ID[:-1] + "U", id="excluded-letter-u"),
        pytest.param(HOST_ID[:-1] + "-", id="punctuation"),
        pytest.param(HOST_ID + "\n", id="trailing-newline"),
        pytest.param(" " + HOST_ID, id="leading-space"),
    ],
)
def test_a_malformed_host_id_is_refused(host_id: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        TicketRequest.model_validate(
            {"resource": "logs", "params": {"host_id": host_id, "source_id": "7"}}
        )

    assert _error_shape(excinfo) == [("value_error", ())]
    assert "params['host_id'] must be a 26-character ULID of the Crockford alphabet" in str(
        excinfo.value
    )


@pytest.mark.parametrize(
    "source_id",
    [
        pytest.param("0", id="zero"),
        pytest.param("-1", id="negative"),
        pytest.param("1.0", id="decimal-point"),
        pytest.param("+7", id="explicit-plus"),
        pytest.param(" 7", id="leading-space"),
        pytest.param("7 ", id="trailing-space"),
        pytest.param("\u0667", id="arabic-indic-digit"),
        pytest.param("\u00b2", id="superscript-digit"),
        pytest.param("1e3", id="scientific-notation"),
        pytest.param(str(MAX_BIGINT + 1), id="one-past-bigint"),
        pytest.param("1" + "0" * 19, id="twenty-digits"),
        pytest.param("9" * 5_000, id="thousands-of-digits"),
    ],
)
def test_a_malformed_source_id_is_refused(source_id: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        TicketRequest.model_validate(
            {"resource": "logs", "params": {"host_id": HOST_ID, "source_id": source_id}}
        )

    assert _error_shape(excinfo) == [("value_error", ())]
    assert (
        "params['source_id'] must be the decimal id of a log source (a positive 64-bit integer)"
        in str(excinfo.value)
    )


@pytest.mark.parametrize(
    "source_id",
    [
        pytest.param("1", id="smallest"),
        pytest.param("7", id="typical"),
        pytest.param(str(MAX_BIGINT), id="largest-bigint"),
    ],
)
def test_a_decimal_source_id_inside_the_bigint_range_is_accepted(source_id: str) -> None:
    request = TicketRequest.model_validate(
        {"resource": "logs", "params": {"host_id": HOST_ID, "source_id": source_id}}
    )

    assert request.params == {"host_id": HOST_ID, "source_id": source_id}


@pytest.mark.parametrize(
    "container_id",
    [
        pytest.param("a" * 11, id="eleven-characters"),
        pytest.param("a" * 65, id="sixty-five-characters"),
        pytest.param(CONTAINER_ID.upper(), id="upper-case-alphabet"),
        pytest.param(CONTAINER_ID + "\n", id="trailing-newline"),
        pytest.param(CONTAINER_ID[:-1] + " ", id="trailing-space"),
        pytest.param("a" * 11 + "g", id="non-hex-letter"),
    ],
)
def test_a_malformed_container_id_is_refused(container_id: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        TicketRequest.model_validate(
            {
                "resource": "containers",
                "params": {"host_id": HOST_ID, "container_id": container_id},
            }
        )

    assert _error_shape(excinfo) == [("value_error", ())]
    assert "params['container_id'] must be 12 to 64 lower-case hexadecimal characters" in str(
        excinfo.value
    )


@pytest.mark.parametrize(
    "container_id",
    [
        pytest.param("0123456789ab", id="twelve-characters"),
        pytest.param("0123456789abcdef" * 4, id="sixty-four-characters"),
    ],
)
def test_a_container_id_at_either_length_bound_is_accepted(container_id: str) -> None:
    request = TicketRequest.model_validate(
        {"resource": "containers", "params": {"host_id": HOST_ID, "container_id": container_id}}
    )

    assert request.params == {"host_id": HOST_ID, "container_id": container_id}


# ------------------------------------------------------------------ parameter value normalisation


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        pytest.param(1, "1", id="smallest"),
        pytest.param(7, "7", id="typical"),
        pytest.param(MAX_BIGINT, str(MAX_BIGINT), id="largest-bigint"),
    ],
)
def test_an_integer_source_id_is_normalised_to_its_decimal_text(value: int, expected: str) -> None:
    """The dashboard types ``source_id`` as a number while the socket handshake reads text.

    Normalising here is what makes the mint-time digest and the handshake digest agree, so the
    integer body has to digest exactly as the query-string spelling does.
    """
    request = TicketRequest.model_validate(
        {"resource": "logs", "params": {"host_id": HOST_ID, "source_id": value}}
    )

    assert request.params == {"host_id": HOST_ID, "source_id": expected}
    assert params_digest(request.params) == params_digest(
        {"source_id": expected, "host_id": HOST_ID}
    )


@pytest.mark.parametrize(
    ("spelling", "canonical"),
    [
        pytest.param("007", "7", id="leading-zeros"),
        pytest.param("0001", "1", id="leading-zeros-shortest"),
        pytest.param("0" * 20 + "42", "42", id="twenty-leading-zeros"),
        pytest.param("0" * 5 + str(MAX_BIGINT), str(MAX_BIGINT), id="bigint-ceiling-padded"),
        pytest.param("0" * 5_000 + "42", "42", id="zeros-past-the-int-string-limit"),
    ],
)
def test_a_leading_zero_source_id_is_normalised_to_its_canonical_spelling(
    spelling: str, canonical: str
) -> None:
    """``params_digest`` hashes the literal text, so both ends must spell the id alike.

    The socket handshake reads ``source_id`` from the query string in its canonical
    decimal spelling, with no leading zeros; a ticket minted from ``"007"`` must
    therefore digest the same parameters as that handshake, or the ticket is refused
    4403 when the socket connects. Normalising is what keeps the id in one spelling
    rather than refusing the padded form the caller sent.
    """
    request = TicketRequest.model_validate(
        {"resource": "logs", "params": {"host_id": HOST_ID, "source_id": spelling}}
    )

    assert request.params == {"host_id": HOST_ID, "source_id": canonical}
    assert request.model_dump()["params"] == {"host_id": HOST_ID, "source_id": canonical}
    assert params_digest(request.params) == params_digest(
        {"host_id": HOST_ID, "source_id": canonical}
    )


@pytest.mark.parametrize(
    "value",
    [
        pytest.param(True, id="true"),
        pytest.param(False, id="false"),
        pytest.param(7.0, id="integral-float"),
        pytest.param(7.5, id="fractional-float"),
        pytest.param(None, id="null"),
    ],
)
def test_a_bool_or_float_parameter_value_is_refused(value: object) -> None:
    """A boolean is not a parameter value: it must not normalise to the text ``"True"``."""
    with pytest.raises(ValidationError) as excinfo:
        TicketRequest.model_validate(
            {"resource": "logs", "params": {"host_id": HOST_ID, "source_id": value}}
        )

    assert _error_shape(excinfo) == [("string_type", ("params", "source_id"))]


# ----------------------------------------------------------------------------- stream envelope


def test_the_envelope_dump_is_json_ready_with_an_iso_timestamp() -> None:
    envelope = StreamEnvelope(type="host.status", topic="fleet", ts=NOW, seq=42, data={})

    dumped = envelope.model_dump()

    assert dumped == {
        "v": 1,
        "type": "host.status",
        "topic": "fleet",
        "ts": "2026-05-04T10:15:30Z",
        "seq": 42,
        "data": {},
    }
    assert json.loads(json.dumps(dumped)) == dumped
    assert envelope.model_dump(mode="json") == dumped
    assert json.loads(envelope.model_dump_json()) == dumped


def test_the_envelope_normalises_an_offset_timestamp_to_utc() -> None:
    moment = datetime(2026, 5, 4, 12, 15, 30, tzinfo=timezone(timedelta(hours=2)))

    envelope = StreamEnvelope(type="alert.state", topic="alerts", ts=moment, seq=1, data={})

    assert envelope.ts == NOW
    assert envelope.model_dump()["ts"] == "2026-05-04T10:15:30Z"


def test_a_microsecond_timestamp_keeps_its_fraction_with_the_z_suffix() -> None:
    """A sub-second instant serialises as fractional seconds plus ``Z`` and round-trips."""
    moment = datetime(2026, 5, 4, 10, 15, 30, 598045, tzinfo=UTC)
    envelope = StreamEnvelope(type="alert.event", topic="alerts", ts=moment, seq=7, data={})

    expected = "2026-05-04T10:15:30.598045Z"
    assert envelope.model_dump()["ts"] == expected
    assert envelope.model_dump(mode="json")["ts"] == expected
    assert json.loads(envelope.model_dump_json())["ts"] == expected
    round_tripped = StreamEnvelope.model_validate_json(envelope.model_dump_json())
    assert round_tripped.ts == moment
    assert round_tripped.model_dump() == envelope.model_dump()


def test_the_envelope_defaults_the_version_to_one() -> None:
    implied = StreamEnvelope(type="stream.lagged", topic="fleet", ts=NOW, seq=3, data={})
    explicit = StreamEnvelope.model_validate(
        {"v": 1, "type": "stream.lagged", "topic": "fleet", "ts": NOW, "seq": 3, "data": {}}
    )

    assert implied.v == 1
    assert explicit.v == 1


@pytest.mark.parametrize("version", [pytest.param(0, id="zero"), pytest.param(2, id="two")])
def test_an_envelope_version_other_than_one_is_refused(version: int) -> None:
    with pytest.raises(ValidationError) as excinfo:
        StreamEnvelope.model_validate(
            {"v": version, "type": "host.status", "topic": "fleet", "ts": NOW, "seq": 1, "data": {}}
        )

    assert _error_shape(excinfo) == [("literal_error", ("v",))]


def test_an_envelope_with_a_naive_timestamp_is_refused() -> None:
    with pytest.raises(ValidationError) as excinfo:
        StreamEnvelope(
            type="host.status",
            topic="fleet",
            ts=datetime(2026, 5, 4, 10, 15, 30),
            seq=1,
            data={},
        )

    assert _error_shape(excinfo) == [("value_error", ("ts",))]
    assert "timezone-aware" in str(excinfo.value)


def test_an_envelope_with_an_extra_top_level_key_is_refused() -> None:
    with pytest.raises(ValidationError) as excinfo:
        StreamEnvelope.model_validate(
            {
                "type": "host.status",
                "topic": "fleet",
                "ts": NOW,
                "seq": 1,
                "data": {},
                "retry": True,
            }
        )

    assert _error_shape(excinfo) == [("extra_forbidden", ("retry",))]


@pytest.mark.parametrize("field", ["type", "topic", "ts", "seq", "data"])
def test_an_envelope_missing_a_required_field_is_refused(field: str) -> None:
    payload: dict[str, object] = {
        "v": 1,
        "type": "host.status",
        "topic": "fleet",
        "ts": NOW,
        "seq": 1,
        "data": {},
    }
    del payload[field]

    with pytest.raises(ValidationError) as excinfo:
        StreamEnvelope.model_validate(payload)

    assert _error_shape(excinfo) == [("missing", (field,))]


@pytest.mark.parametrize("topic", STREAM_TOPICS)
@pytest.mark.parametrize("message_type", STREAM_TYPES)
def test_every_documented_type_validates_on_every_documented_topic(
    message_type: str, topic: str
) -> None:
    data = {"host_id": HOST_ID, "status": "up", "counts": [1, 2]}

    envelope = StreamEnvelope(type=message_type, topic=topic, ts=NOW, seq=42, data=data)

    dumped = envelope.model_dump()

    assert dumped["v"] == 1
    assert dumped["type"] == message_type
    assert dumped["topic"] == topic
    assert dumped["ts"] == "2026-05-04T10:15:30Z"
    assert dumped["seq"] == 42
    assert dumped["data"] == data


def test_a_type_the_plan_does_not_list_yet_still_validates() -> None:
    """``type`` and ``topic`` stay plain strings so a new hub event is not refused at the source."""
    envelope = StreamEnvelope(
        type="host.inventory", topic=f"host:{HOST_ID}", ts=NOW, seq=9, data={"units": 2}
    )

    assert envelope.type == "host.inventory"
    assert envelope.model_dump()["topic"] == f"host:{HOST_ID}"


# -------------------------------------------------------------------------- response and login


def test_token_response_dumps_exactly_the_published_pair() -> None:
    """Plan 0.7.3 publishes ``{access_token, expires_in}`` and no third member."""
    token = TokenResponse(access_token="t", expires_in=900)

    assert list(token.model_dump()) == ["access_token", "expires_in"]
    assert token.model_dump() == {"access_token": "t", "expires_in": 900}


def test_token_response_declares_no_refresh_or_secret_field() -> None:
    """The refresh token travels in an HttpOnly cookie, so the body has no field for it."""
    assert list(TokenResponse.model_fields) == ["access_token", "expires_in"]


def test_token_response_hides_the_access_token_from_its_repr() -> None:
    token = TokenResponse(access_token="plaintext-sentinel", expires_in=900)

    assert token.access_token == "plaintext-sentinel"
    assert "plaintext-sentinel" not in repr(token)
    assert "access_token" not in repr(token)
    assert token.model_dump() == {"access_token": "plaintext-sentinel", "expires_in": 900}


@pytest.mark.parametrize("field", ["token_type", "refresh_token", "refresh", "secret"])
def test_token_response_refuses_an_extra_key(field: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        TokenResponse.model_validate({"access_token": "t", "expires_in": 900, field: "value"})

    assert _error_shape(excinfo) == [("extra_forbidden", (field,))]


@pytest.mark.parametrize("field", ["access_token", "expires_in"])
def test_token_response_requires_its_access_token_and_lifetime(field: str) -> None:
    payload: dict[str, object] = {"access_token": "t", "expires_in": 900}
    del payload[field]

    with pytest.raises(ValidationError) as excinfo:
        TokenResponse.model_validate(payload)

    assert _error_shape(excinfo) == [("missing", (field,))]


def test_login_request_accepts_the_bootstrap_admin_address() -> None:
    """``admin@fleetview.local`` is the reserved-domain seed address, which ``EmailStr`` refuses."""
    request = LoginRequest(email="admin@fleetview.local", password="correct-horse-battery")

    assert request.email == "admin@fleetview.local"
    assert request.model_dump() == {
        "email": "admin@fleetview.local",
        "password": "correct-horse-battery",
    }


def test_login_request_hides_the_password_from_its_repr() -> None:
    request = LoginRequest(email="admin@fleetview.local", password="plaintext-sentinel")

    assert request.password == "plaintext-sentinel"
    assert "plaintext-sentinel" not in repr(request)
    assert "password" not in repr(request)


@pytest.mark.parametrize(
    "length",
    [pytest.param(1, id="shortest"), pytest.param(256, id="longest")],
)
def test_login_request_accepts_a_password_at_either_length_bound(length: int) -> None:
    password = "p" * length

    request = LoginRequest(email="admin@fleetview.local", password=password)

    assert request.password == password


@pytest.mark.parametrize(
    ("password", "expected_error"),
    [
        pytest.param("", ("string_too_short", ("password",)), id="empty"),
        pytest.param("p" * 257, ("string_too_long", ("password",)), id="over-the-ceiling"),
    ],
)
def test_login_request_refuses_a_password_outside_its_bounds(
    password: str, expected_error: tuple[str, tuple[object, ...]]
) -> None:
    with pytest.raises(ValidationError) as excinfo:
        LoginRequest.model_validate({"email": "admin@fleetview.local", "password": password})

    assert _error_shape(excinfo) == [expected_error]


@pytest.mark.parametrize(
    "email",
    [
        pytest.param("not-an-address", id="no-at-sign"),
        pytest.param("admin@", id="no-domain"),
        pytest.param("@fleetview.local", id="no-local-part"),
    ],
)
def test_login_request_refuses_a_malformed_address(email: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        LoginRequest.model_validate({"email": email, "password": "correct-horse-battery"})

    assert _error_shape(excinfo) == [("value_error", ("email",))]


def test_login_request_refuses_an_extra_key() -> None:
    with pytest.raises(ValidationError) as excinfo:
        LoginRequest.model_validate(
            {
                "email": "admin@fleetview.local",
                "password": "correct-horse-battery",
                "remember": True,
            }
        )

    assert _error_shape(excinfo) == [("extra_forbidden", ("remember",))]


def test_me_response_validates_a_user_row_and_drops_the_stored_hash() -> None:
    row = SimpleNamespace(
        id=1,
        email="admin@fleetview.local",
        role="admin",
        password_hash="not-a-real-hash",
    )

    me = MeResponse.model_validate(row)

    assert me.model_dump() == {"id": 1, "email": "admin@fleetview.local", "role": "admin"}
    assert set(MeResponse.model_fields) == {"id", "email", "role"}
    assert "password_hash" not in me.model_dump()
    assert "not-a-real-hash" not in me.model_dump_json()


@pytest.mark.parametrize("role", ROLES)
def test_me_response_accepts_every_dashboard_role(role: str) -> None:
    me = MeResponse.model_validate({"id": 2, "email": "ops@fleetview.local", "role": role})

    assert me.role == role


def test_me_response_refuses_an_unknown_role() -> None:
    with pytest.raises(ValidationError) as excinfo:
        MeResponse.model_validate({"id": 1, "email": "admin@fleetview.local", "role": "superuser"})

    assert _error_shape(excinfo) == [("literal_error", ("role",))]


def test_me_response_refuses_an_extra_field_such_as_the_hash() -> None:
    with pytest.raises(ValidationError) as excinfo:
        MeResponse.model_validate(
            {"id": 1, "email": "admin@fleetview.local", "role": "admin", "password_hash": "x"}
        )

    assert _error_shape(excinfo) == [("extra_forbidden", ("password_hash",))]


def test_me_response_requires_an_integer_id() -> None:
    with pytest.raises(ValidationError) as excinfo:
        MeResponse.model_validate(
            {"id": "not-an-id", "email": "admin@fleetview.local", "role": "admin"}
        )

    assert _error_shape(excinfo) == [("int_parsing", ("id",))]


def test_me_response_refuses_a_malformed_address() -> None:
    with pytest.raises(ValidationError) as excinfo:
        MeResponse.model_validate({"id": 1, "email": "admin@", "role": "admin"})

    assert _error_shape(excinfo) == [("value_error", ("email",))]


def test_ticket_response_carries_the_ticket_and_its_aware_expiry() -> None:
    response = TicketResponse(ticket="tkt", expires_at=NOW)

    assert response.model_dump() == {"ticket": "tkt", "expires_at": NOW}
    assert json.loads(response.model_dump_json()) == {
        "ticket": "tkt",
        "expires_at": "2026-05-04T10:15:30Z",
    }


def test_ticket_response_hides_the_ticket_from_its_repr() -> None:
    response = TicketResponse(ticket="plaintext-sentinel", expires_at=NOW)

    assert response.ticket == "plaintext-sentinel"
    assert "plaintext-sentinel" not in repr(response)
    assert "ticket" not in repr(response)
    assert response.model_dump() == {"ticket": "plaintext-sentinel", "expires_at": NOW}


def test_ticket_response_refuses_a_naive_expiry() -> None:
    with pytest.raises(ValidationError) as excinfo:
        TicketResponse.model_validate(
            {"ticket": "tkt", "expires_at": datetime(2026, 5, 4, 10, 15, 30)}
        )

    assert _error_shape(excinfo) == [("value_error", ("expires_at",))]


@pytest.mark.parametrize("field", ["user_id", "params", "resource"])
def test_ticket_response_refuses_an_extra_key(field: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        TicketResponse.model_validate({"ticket": "tkt", "expires_at": NOW, field: "value"})

    assert _error_shape(excinfo) == [("extra_forbidden", (field,))]


# ------------------------------------------------------------------------- subscription message


def test_ping_needs_no_topics_and_defaults_to_an_empty_list() -> None:
    message = SubscribeMessage.model_validate({"action": "ping"})

    assert message.action == "ping"
    assert message.topics == []
    assert message.model_dump() == {"action": "ping", "topics": []}


@pytest.mark.parametrize(
    "topics",
    [
        pytest.param(["fleet"], id="one-topic"),
        pytest.param(["fleet", "alerts"], id="two-topics"),
    ],
)
def test_a_ping_naming_topics_is_refused_without_echoing_them(topics: list[str]) -> None:
    """The documented keepalive is ``{"action": "ping"}``, so topics on a ping are a contract break.

    The rule message names the rule and never repeats the submitted topics, so the submitted
    topic strings cannot reach a log line or an error body through it.
    """
    with pytest.raises(ValidationError) as excinfo:
        SubscribeMessage.model_validate({"action": "ping", "topics": topics})

    assert _error_shape(excinfo) == [("value_error", ())]
    # The rule message itself is fixed text; pydantic's own error rendering echoes the
    # submitted input separately, so the echo check reads the message it built from the
    # ValueError rather than the rendering of the caller's payload.
    message = excinfo.value.errors()[0]["msg"]
    assert message == "Value error, a ping carries no topics"
    for topic in topics:
        assert topic not in message


@pytest.mark.parametrize("action", ["subscribe", "unsubscribe"])
def test_a_subscription_with_an_empty_topic_list_is_accepted_as_a_no_op(action: str) -> None:
    """An empty list adds or drops nothing, and the hub owns what a subscription means.

    The SPA types ``topics`` as a list on both actions, so the schema accepts the empty list
    rather than turning a harmless no-op into a protocol error.
    """
    message = SubscribeMessage.model_validate({"action": action, "topics": []})

    assert message.action == action
    assert message.topics == []
    assert message.model_dump() == {"action": action, "topics": []}


@pytest.mark.parametrize("action", ["subscribe", "unsubscribe"])
def test_subscribe_and_unsubscribe_carry_the_topics_they_name(action: str) -> None:
    topics = ["fleet", "alerts", f"host:{HOST_ID}", "deploy:42"]

    message = SubscribeMessage.model_validate({"action": action, "topics": topics})

    assert message.action == action
    assert message.topics == topics
    assert message.model_dump() == {"action": action, "topics": topics}


@pytest.mark.parametrize(
    "action",
    [
        pytest.param("resubscribe", id="unknown-verb"),
        pytest.param("PING", id="upper-case"),
        pytest.param("close", id="socket-control"),
    ],
)
def test_an_unknown_subscription_action_is_refused(action: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        SubscribeMessage.model_validate({"action": action})

    assert _error_shape(excinfo) == [("literal_error", ("action",))]


@pytest.mark.parametrize("field", ["user_id", "topic", "since"])
def test_subscribe_message_refuses_an_extra_key(field: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        SubscribeMessage.model_validate({"action": "ping", field: "value"})

    assert _error_shape(excinfo) == [("extra_forbidden", (field,))]


def test_subscribe_message_requires_an_action() -> None:
    with pytest.raises(ValidationError) as excinfo:
        SubscribeMessage.model_validate({"topics": ["fleet"]})

    assert _error_shape(excinfo) == [("missing", ("action",))]


@pytest.mark.parametrize(
    ("topics", "expected_error"),
    [
        pytest.param("fleet", ("list_type", ("topics",)), id="bare-string"),
        pytest.param({"fleet": True}, ("list_type", ("topics",)), id="object"),
        pytest.param(["fleet", 7], ("string_type", ("topics", 1)), id="non-string-topic"),
    ],
)
def test_topics_must_be_a_list_of_strings(
    topics: object, expected_error: tuple[str, tuple[object, ...]]
) -> None:
    with pytest.raises(ValidationError) as excinfo:
        SubscribeMessage.model_validate({"action": "subscribe", "topics": topics})

    assert _error_shape(excinfo) == [expected_error]


@pytest.mark.parametrize("action", ["subscribe", "unsubscribe"])
def test_a_subscription_at_the_topic_cap_is_accepted(action: str) -> None:
    """``MAX_TOPICS`` topics is inside the 50-topic connection cap and round-trips."""
    topics = ["fleet", "alerts", *[f"deploy:{index}" for index in range(MAX_TOPICS - 2)]]

    message = SubscribeMessage.model_validate({"action": action, "topics": topics})

    assert len(topics) == MAX_TOPICS
    assert message.action == action
    assert message.topics == topics
    assert message.model_dump() == {"action": action, "topics": topics}
    assert json.loads(message.model_dump_json()) == {"action": action, "topics": topics}


@pytest.mark.parametrize("action", ["subscribe", "unsubscribe"])
def test_a_subscription_past_the_topic_cap_is_refused(action: str) -> None:
    """One topic past ``MAX_TOPICS`` is refused at message validation, before the hub.

    The hub's own cumulative cap still refuses a connection that crosses 50 topics over
    several messages; a single frame naming more than that never reaches it.
    """
    topics = ["fleet", "alerts", *[f"deploy:{index}" for index in range(MAX_TOPICS - 1)]]

    with pytest.raises(ValidationError) as excinfo:
        SubscribeMessage.model_validate({"action": action, "topics": topics})

    assert len(topics) == MAX_TOPICS + 1
    assert _error_shape(excinfo) == [("too_long", ("topics",))]
