"""Unit tests for the chart-read contracts in ``app.schemas.metrics``.

``GET /api/v1/hosts/{id}/metrics`` answers ``{resolution, series: [{field, tag, points}]}``
— the plan's ``{tag, points}`` series shape (plan 0.7.3) plus the additive ``field``
member that names the ``_field`` each series plots — for one family and window: the
server picks the bucket from the window width (plan 0.4.4 — ``raw`` up to 6 hours,
``5m`` up to 30 days, ``1h`` beyond) and echoes it, and the caller supplies no
``step``. Both literal vocabularies are closed — ``cpu_total`` and ``network`` are
invalid input, not aliases — the response and series models are closed
(``extra="forbid"``) and refuse non-finite values (``allow_inf_nan=False``),
``field`` is a required string, and every point is a two-element pair whose
timestamp is timezone-aware and normalised to UTC and whose value is a finite
float.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta, timezone
from typing import get_args

import pytest
from pydantic import TypeAdapter, ValidationError

from app.schemas.metrics import (
    MetricFamily,
    MetricResolution,
    MetricResponse,
    MetricSeries,
    SeriesPoint,
)

ULID = "01JQ8Z6T9K4M2X5V7B1C3D5E7F"
FIRST_AT = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
SECOND_AT = datetime(2026, 5, 4, 10, 16, 0, tzinfo=UTC)
NAIVE_TIMESTAMP = datetime(2026, 5, 4, 10, 15, 30)
PLUS_TWO = timezone(timedelta(hours=2))
POINT_ADAPTER = TypeAdapter(SeriesPoint)
FAMILY_ADAPTER = TypeAdapter(MetricFamily)
RESOLUTION_ADAPTER = TypeAdapter(MetricResolution)


def test_metric_family_vocabulary_is_the_four_reported_families() -> None:
    assert get_args(MetricFamily) == ("cpu", "mem", "disk", "net")

    for family in ("cpu", "mem", "disk", "net"):
        assert FAMILY_ADAPTER.validate_python(family) == family


@pytest.mark.parametrize("family", ["cpu_total", "network", "memory", "CPU", ""])
def test_an_alias_or_unknown_metric_family_is_refused(family: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        FAMILY_ADAPTER.validate_python(family)

    assert excinfo.value.errors()[0]["type"] == "literal_error"


def test_metric_resolution_vocabulary_is_the_three_buckets() -> None:
    assert get_args(MetricResolution) == ("raw", "5m", "1h")

    for resolution in ("raw", "5m", "1h"):
        assert RESOLUTION_ADAPTER.validate_python(resolution) == resolution


@pytest.mark.parametrize("resolution", ["30s", "5min", "1H", "hour", ""])
def test_an_unknown_metric_resolution_is_refused(resolution: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        RESOLUTION_ADAPTER.validate_python(resolution)

    assert excinfo.value.errors()[0]["type"] == "literal_error"


def test_series_point_is_a_utc_timestamp_and_a_float_value() -> None:
    point = POINT_ADAPTER.validate_python((FIRST_AT, 41.2))

    assert point == (FIRST_AT, 41.2)
    assert isinstance(point, tuple)
    assert point[0].tzinfo is UTC
    assert isinstance(point[1], float)


def test_series_point_coerces_an_integral_value_to_float() -> None:
    point = POINT_ADAPTER.validate_python((FIRST_AT, 2))

    assert point[1] == 2.0
    assert isinstance(point[1], float)


def test_series_point_parses_the_wire_pair_and_dumps_it_as_an_array() -> None:
    point = POINT_ADAPTER.validate_json('["2026-05-04T10:15:30Z", 41.2]')

    assert point == (FIRST_AT, 41.2)
    assert point[0].tzinfo is UTC
    assert POINT_ADAPTER.dump_json(point) == b'["2026-05-04T10:15:30Z",41.2]'
    assert POINT_ADAPTER.dump_python(point, mode="json") == ["2026-05-04T10:15:30Z", 41.2]


def test_series_point_normalises_an_offset_timestamp_to_utc() -> None:
    point = POINT_ADAPTER.validate_python((datetime(2026, 5, 4, 12, 15, 30, tzinfo=PLUS_TWO), 41.2))

    assert point[0] == FIRST_AT
    assert point[0].tzinfo is UTC


def test_series_point_refuses_a_naive_timestamp() -> None:
    with pytest.raises(ValidationError, match="timezone-aware"):
        POINT_ADAPTER.validate_python((NAIVE_TIMESTAMP, 41.2))


@pytest.mark.parametrize(
    ("payload", "error_type"),
    [
        pytest.param((FIRST_AT,), "missing", id="one-element"),
        pytest.param((FIRST_AT, 1.0, 2.0), "too_long", id="three-elements"),
        pytest.param("not-a-point", "tuple_type", id="not-a-sequence"),
        pytest.param((FIRST_AT, "not-a-number"), "float_parsing", id="non-numeric-value"),
        pytest.param((FIRST_AT, None), "float_type", id="null-value"),
        pytest.param(("yesterday", 1.0), "datetime_from_date_parsing", id="bad-timestamp"),
    ],
)
def test_series_point_refuses_a_malformed_pair(payload: object, error_type: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        POINT_ADAPTER.validate_python(payload)

    assert excinfo.value.errors()[0]["type"] == error_type


@pytest.mark.parametrize(
    "payload",
    [
        pytest.param('["2026-05-04T10:15:30Z"]', id="one-element"),
        pytest.param('["2026-05-04T10:15:30Z", 1.0, 2.0]', id="three-elements"),
        pytest.param('["2026-05-04T10:15:30Z", "not-a-number"]', id="non-numeric-value"),
    ],
)
def test_series_point_refuses_a_malformed_wire_array(payload: str) -> None:
    with pytest.raises(ValidationError):
        POINT_ADAPTER.validate_json(payload)


@pytest.mark.parametrize(
    "value",
    [
        pytest.param(float("nan"), id="nan"),
        pytest.param(float("inf"), id="inf"),
        pytest.param(float("-inf"), id="-inf"),
    ],
)
def test_series_point_refuses_a_non_finite_value(value: float) -> None:
    with pytest.raises(ValidationError) as excinfo:
        POINT_ADAPTER.validate_python((FIRST_AT, value))

    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [("finite_number", (1,))]


def test_metric_series_defaults_to_no_tags_and_no_points() -> None:
    first = MetricSeries(field="usage_idle")
    second = MetricSeries(field="usage_idle")

    assert first.model_dump() == {"field": "usage_idle", "tag": {}, "points": []}
    assert first.tag is not second.tag
    assert first.points is not second.points


def test_metric_series_requires_a_field() -> None:
    assert MetricSeries.model_fields["field"].is_required()

    with pytest.raises(ValidationError) as excinfo:
        MetricSeries.model_validate({"tag": {"cpu": "cpu-total"}, "points": []})

    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [("missing", ("field",))]


@pytest.mark.parametrize(
    "field",
    [
        pytest.param(1, id="integer"),
        pytest.param(None, id="null"),
        pytest.param(True, id="bool"),
        pytest.param(["usage_idle"], id="list"),
    ],
)
def test_metric_series_refuses_a_non_string_field(field: object) -> None:
    with pytest.raises(ValidationError) as excinfo:
        MetricSeries.model_validate({"field": field, "tag": {}, "points": []})

    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [("string_type", ("field",))]


def test_metric_series_is_a_closed_model() -> None:
    assert MetricSeries.model_config["extra"] == "forbid"

    with pytest.raises(ValidationError) as excinfo:
        MetricSeries.model_validate(
            {"field": "usage_idle", "tag": {"cpu": "cpu-total"}, "points": [], "bucket": "raw"}
        )

    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [
        ("extra_forbidden", ("bucket",))
    ]


def test_metric_series_tag_is_a_string_map() -> None:
    series = MetricSeries(field="usage_idle", tag={"host_id": ULID, "cpu": "cpu-total"})

    assert series.tag == {"host_id": ULID, "cpu": "cpu-total"}

    with pytest.raises(ValidationError) as value_excinfo:
        MetricSeries.model_validate({"field": "usage_idle", "tag": {"cpu": 1}})
    assert [(e["type"], e["loc"]) for e in value_excinfo.value.errors()] == [
        ("string_type", ("tag", "cpu"))
    ]

    with pytest.raises(ValidationError) as key_excinfo:
        MetricSeries.model_validate({"field": "usage_idle", "tag": {1: "cpu-total"}})
    assert key_excinfo.value.errors()[0]["type"] == "string_type"


@pytest.mark.parametrize(
    ("field", "tag"),
    [
        pytest.param("usage_idle", {"host_id": ULID, "cpu": "cpu-total"}, id="cpu"),
        pytest.param("used_percent", {"host_id": ULID}, id="mem"),
        pytest.param(
            "used_percent",
            {"host_id": ULID, "device": "/dev/vda1", "path": "/", "fstype": "ext4"},
            id="disk",
        ),
        pytest.param("recv_bps", {"host_id": ULID, "interface": "eth0"}, id="net"),
    ],
)
def test_metric_series_carries_every_documented_tag_set(field: str, tag: dict[str, str]) -> None:
    series = MetricSeries(field=field, tag=tag, points=[(FIRST_AT, 71.8)])

    assert series.model_dump() == {"field": field, "tag": tag, "points": [(FIRST_AT, 71.8)]}


def test_metric_series_parses_wire_points_into_sample_pairs() -> None:
    series = MetricSeries.model_validate(
        {
            "field": "recv_bps",
            "tag": {"host_id": ULID, "interface": "eth0"},
            "points": [["2026-05-04T10:15:30Z", 1.5], ["2026-05-04T10:16:00Z", 2.0]],
        }
    )

    assert series.field == "recv_bps"
    assert series.points == [(FIRST_AT, 1.5), (SECOND_AT, 2.0)]
    assert all(point[0].tzinfo is UTC for point in series.points)
    assert json.loads(series.model_dump_json()) == {
        "field": "recv_bps",
        "tag": {"host_id": ULID, "interface": "eth0"},
        "points": [["2026-05-04T10:15:30Z", 1.5], ["2026-05-04T10:16:00Z", 2.0]],
    }
    assert MetricSeries.model_validate_json(series.model_dump_json()) == series


def test_metric_series_refuses_a_malformed_point_in_its_list() -> None:
    with pytest.raises(ValidationError) as excinfo:
        MetricSeries.model_validate({"field": "usage_idle", "points": [[FIRST_AT, "not-a-number"]]})

    errors = excinfo.value.errors()
    assert errors[0]["type"] == "float_parsing"
    assert errors[0]["loc"] == ("points", 0, 1)


def test_metric_models_refuse_a_non_finite_value() -> None:
    assert MetricSeries.model_config["allow_inf_nan"] is False
    assert MetricResponse.model_config["allow_inf_nan"] is False

    for value in (float("nan"), float("inf"), float("-inf")):
        with pytest.raises(ValidationError) as series_excinfo:
            MetricSeries.model_validate({"field": "usage_idle", "points": [[FIRST_AT, value]]})

        assert [(e["type"], e["loc"]) for e in series_excinfo.value.errors()] == [
            ("finite_number", ("points", 0, 1))
        ]

        with pytest.raises(ValidationError) as response_excinfo:
            MetricResponse.model_validate(
                {
                    "resolution": "raw",
                    "series": [{"field": "usage_idle", "points": [[FIRST_AT, value]]}],
                }
            )

        assert [(e["type"], e["loc"]) for e in response_excinfo.value.errors()] == [
            ("finite_number", ("series", 0, "points", 0, 1))
        ]

    finite = MetricSeries(field="usage_idle", points=[(FIRST_AT, 41.2)])
    assert json.loads(finite.model_dump_json())["points"] == [["2026-05-04T10:15:30Z", 41.2]]


@pytest.mark.parametrize("resolution", ["raw", "5m", "1h"])
def test_metric_response_accepts_every_resolution_and_defaults_to_no_series(
    resolution: str,
) -> None:
    response = MetricResponse.model_validate({"resolution": resolution})

    assert response.resolution == resolution
    assert response.series == []
    assert json.loads(response.model_dump_json()) == {"resolution": resolution, "series": []}


def test_metric_response_defaults_to_an_empty_series_list() -> None:
    response = MetricResponse(resolution="raw")

    assert response.model_dump() == {"resolution": "raw", "series": []}


def test_metric_response_requires_a_resolution() -> None:
    with pytest.raises(ValidationError) as excinfo:
        MetricResponse.model_validate({"series": []})

    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [("missing", ("resolution",))]


@pytest.mark.parametrize("resolution", ["30s", "5min", "1H", ""])
def test_metric_response_refuses_an_unknown_resolution(resolution: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        MetricResponse.model_validate({"resolution": resolution, "series": []})

    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [
        ("literal_error", ("resolution",))
    ]


def test_metric_response_refuses_any_field_beyond_resolution_and_series() -> None:
    assert MetricResponse.model_config["extra"] == "forbid"

    with pytest.raises(ValidationError) as excinfo:
        MetricResponse.model_validate({"resolution": "raw", "series": [], "step": "30s"})

    assert [(e["type"], e["loc"]) for e in excinfo.value.errors()] == [
        ("extra_forbidden", ("step",))
    ]


def test_metric_response_round_trips_a_full_body() -> None:
    body = {
        "resolution": "5m",
        "series": [
            {
                "field": "used_percent",
                "tag": {"host_id": ULID, "device": "/dev/vda1", "path": "/", "fstype": "ext4"},
                "points": [["2026-05-04T10:15:30Z", 71.8], ["2026-05-04T10:16:00Z", 72.1]],
            },
            {
                "field": "used_percent",
                "tag": {"host_id": ULID, "device": "/dev/vdb1", "path": "/data", "fstype": "xfs"},
                "points": [],
            },
        ],
    }

    response = MetricResponse.model_validate(body)

    assert [series.field for series in response.series] == ["used_percent", "used_percent"]
    assert [series.tag["device"] for series in response.series] == ["/dev/vda1", "/dev/vdb1"]
    assert response.series[0].points == [(FIRST_AT, 71.8), (SECOND_AT, 72.1)]
    assert response.series[1].points == []
    assert json.loads(response.model_dump_json()) == body
    assert MetricResponse.model_validate_json(response.model_dump_json()) == response
