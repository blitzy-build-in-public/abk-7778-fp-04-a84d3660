"""Unit tests for ``app.security.allowlist``: the API-side gate on privileged arguments.

Each validator is a pure predicate over a string or a number: it returns the accepted value
(normalised where its docstring says so) or raises :class:`~app.schemas.common.AppError` with
``ErrorCode.validation_error``. The suite pins the rules those docstrings state — the AAP 0.4.3
image-reference grammar plus the path-shape checks the agent applies, Docker Hub alias folding,
resolved-path containment for log sources, the per-metric threshold bounds — and asserts that a
rejected value is never echoed back in the message.
"""

from __future__ import annotations

import base64
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

import pytest

from app.schemas.common import AppError, ErrorCode
from app.security.allowlist import (
    DEFAULT_REGISTRIES,
    encode_cursor,
    validate_breach_count,
    validate_container_id,
    validate_cursor,
    validate_host_name,
    validate_image_reference,
    validate_log_path,
    validate_registry,
    validate_repeat_interval,
    validate_repo_path,
    validate_revision,
    validate_threshold,
    validate_unit_name,
)

SHA = "a" * 40
DIGEST = "sha256:" + "a" * 64
SAMPLE_TIME = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
FINITE_MESSAGE = "threshold must be a finite number"


def _cursor(payload: bytes) -> str:
    """Return ``payload`` as the unpadded URL-safe base64 a paging cursor carries."""
    return base64.urlsafe_b64encode(payload).decode("ascii").rstrip("=")


def _rejection(validator: object, *args: object) -> AppError:
    """Call ``validator`` and return the :class:`AppError` it is expected to raise."""
    with pytest.raises(AppError) as excinfo:
        validator(*args)  # type: ignore[operator]
    error: AppError = excinfo.value
    return error


# ------------------------------------------------------------------------ host names


@pytest.mark.parametrize(
    "name",
    ["a", "web-1", "-", "0", "a" * 64, "web-01-eu-west-1"],
)
def test_host_name_accepts_the_fixed_alphabet_and_length(name: str) -> None:
    assert validate_host_name(name) == name


@pytest.mark.parametrize(
    "name",
    ["", "a" * 65, "Web-1", "web_1", "web.1", "web 1", "web-1\n", "web-1;rm", "\u00e9"],
)
def test_host_name_refuses_anything_outside_the_fixed_alphabet(name: str) -> None:
    error = _rejection(validate_host_name, name)
    assert error.code is ErrorCode.validation_error
    assert error.status_code == 400
    assert error.message == "host name must match ^[a-z0-9-]{1,64}$"
    assert name not in error.message or name == ""


# ------------------------------------------------------------------------ paths


def test_log_path_refuses_a_symlink_that_escapes_the_root(tmp_path: Path) -> None:
    root = tmp_path / "root"
    root.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "secret.log").write_text("secret\n")
    (root / "escape").symlink_to(outside)

    error = _rejection(validate_log_path, str(root / "escape" / "secret.log"), str(root))
    assert error.code is ErrorCode.validation_error
    assert error.status_code == 400
    assert error.message == (
        "log path must be absolute, contain no '..' segment and lie inside its allowed root"
    )


def test_log_path_refuses_a_symlinked_file_outside_the_root(tmp_path: Path) -> None:
    root = tmp_path / "root"
    root.mkdir()
    outside = tmp_path / "outside.log"
    outside.write_text("secret\n")
    (root / "app.log").symlink_to(outside)

    assert _rejection(validate_log_path, str(root / "app.log"), str(root)).code is (
        ErrorCode.validation_error
    )


def test_log_path_refuses_a_dangling_symlink_pointing_outside_the_root(tmp_path: Path) -> None:
    root = tmp_path / "root"
    root.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    (root / "dangling.log").symlink_to(outside / "not-yet-created.log")

    assert _rejection(validate_log_path, str(root / "dangling.log"), str(root)).code is (
        ErrorCode.validation_error
    )


def test_log_path_accepts_a_symlink_inside_the_root(tmp_path: Path) -> None:
    root = tmp_path / "root"
    (root / "inner").mkdir(parents=True)
    (root / "inner" / "app.log").write_text("line\n")
    (root / "alias").symlink_to(root / "inner")

    candidate = root / "alias" / "app.log"
    assert validate_log_path(str(candidate), str(root)) == str(candidate)


def test_log_path_accepts_a_root_reached_through_a_symlink(tmp_path: Path) -> None:
    root = tmp_path / "root"
    root.mkdir()
    (root / "app.log").write_text("line\n")
    link = tmp_path / "root-link"
    link.symlink_to(root)

    candidate = link / "app.log"
    assert validate_log_path(str(candidate), str(link)) == str(candidate)


def test_log_path_accepts_a_symlinked_file_inside_the_root(tmp_path: Path) -> None:
    root = tmp_path / "root"
    (root / "inner").mkdir(parents=True)
    (root / "inner" / "app.log").write_text("line\n")
    candidate = root / "app.log"
    candidate.symlink_to(root / "inner" / "app.log")

    assert validate_log_path(str(candidate), str(root)) == str(candidate)


def test_log_path_refuses_a_symlink_that_resolves_to_the_root(tmp_path: Path) -> None:
    """A symlink lexically inside the root that resolves onto the root names a directory."""
    root = tmp_path / "root"
    root.mkdir()
    (root / "inner.log").write_text("line\n")
    (root / "self").symlink_to(root)

    error = _rejection(validate_log_path, str(root / "self"), str(root))
    assert error.code is ErrorCode.validation_error
    assert error.status_code == 400
    assert error.message == (
        "log path must be absolute, contain no '..' segment and lie inside its allowed root"
    )


@pytest.mark.parametrize(
    ("path", "root", "expected"),
    [
        ("/var/log/app.log", "/var/log", "/var/log/app.log"),
        ("/var/log/fleetview/app.log", "/var/log", "/var/log/fleetview/app.log"),
        ("/var/log//fleetview/app.log", "/var/log", "/var/log/fleetview/app.log"),
        ("/var/log/app.log", "/var/log/", "/var/log/app.log"),
        ("/var/log/../log/app.log", "/var/log", "/var/log/app.log"),
        ("/etc/passwd", "/", "/etc/passwd"),
    ],
)
def test_log_path_normalises_and_accepts_a_contained_path(
    path: str, root: str, expected: str
) -> None:
    assert validate_log_path(path, root) == expected


@pytest.mark.parametrize(
    ("path", "root"),
    [
        ("/var/logs-evil/app.log", "/var/logs"),
        ("/var/logs-evil/x.log", "/var/logs"),
        ("/var/log/../etc/passwd", "/var/log"),
        ("/var/log/../../../etc/shadow", "/var/log"),
        ("/etc/shadow", "/var/log"),
        ("var/log/app.log", "/var/log"),
        ("/var/log/app.log", "var/log"),
    ],
)
def test_log_path_refuses_escape_and_relative_arguments(path: str, root: str) -> None:
    assert _rejection(validate_log_path, path, root).code is ErrorCode.validation_error


@pytest.mark.parametrize(
    ("path", "root"),
    [
        pytest.param("/var/log", "/var/log", id="the-root-itself"),
        pytest.param("/var/log/", "/var/log", id="the-root-with-a-trailing-slash"),
        pytest.param("/var/log", "/var/log/", id="the-root-against-a-trailing-slash-root"),
        pytest.param("/var/logs", "/var/logs", id="a-root-sharing-a-prefix-with-another"),
        pytest.param("/var/log/.", "/var/log", id="a-dot-segment-resolving-to-the-root"),
        pytest.param("/", "/", id="the-filesystem-root-itself"),
    ],
)
def test_log_path_refuses_the_root_itself(path: str, root: str) -> None:
    """A log source names a file inside the root, so the root directory is refused."""
    error = _rejection(validate_log_path, path, root)
    assert error.code is ErrorCode.validation_error
    assert error.status_code == 400
    assert error.message == (
        "log path must be absolute, contain no '..' segment and lie inside its allowed root"
    )
    assert path not in error.message


@pytest.mark.parametrize(
    ("path", "root"),
    [("/var/log/app.log\x00", "/var/log"), ("/var/log/app.log", "/var/log\x00")],
)
def test_log_path_refuses_a_nul_byte(path: str, root: str) -> None:
    error = _rejection(validate_log_path, path, root)
    assert error.code is ErrorCode.validation_error
    assert error.status_code == 400
    assert error.message == "value must not contain a NUL byte"


def test_repo_path_normalises_an_absolute_path() -> None:
    assert validate_repo_path("/srv/app") == "/srv/app"
    assert validate_repo_path("/srv/app/") == "/srv/app"


@pytest.mark.parametrize(
    "path",
    ["/srv/app/../../etc", "/srv/x/../app", "srv/app", "/srv/a\x00pp", ""],
)
def test_repo_path_refuses_a_dotdot_segment_relative_path_or_nul(path: str) -> None:
    assert _rejection(validate_repo_path, path).code is ErrorCode.validation_error


# ------------------------------------------------------------------------ image references


@pytest.mark.parametrize(
    "reference",
    [
        "nginx",
        "nginx:1.23",
        "nginx:1.27",
        "nginx:v1.0.2-rc1",
        "library/nginx",
        "docker.io/library/nginx",
        "docker.io/library/nginx:1.23",
        f"nginx@{DIGEST}",
        f"nginx:1.23@{DIGEST}",
        "my.registry/team/app:v1.0",
        "ghcr.io/owner/img",
        "ghcr.io/org/app:1.0.0",
        f"ghcr.io/org/app@{DIGEST}",
        f"ghcr.io/org/app:1.0.0@{DIGEST}",
        "localhost/app",
        "team/app.v1",
        "a" * 255,
    ],
)
def test_image_reference_accepts_a_well_formed_reference(reference: str) -> None:
    assert validate_image_reference(reference) == reference


@pytest.mark.parametrize(
    "reference",
    [
        "nginx/../etc",
        "nginx/./x",
        "nginx//x",
        "nginx/",
        "nginx/..",
        "nginx/.",
        "team/app/.",
        "team/app/",
        "docker.io/../etc",
        "docker.io//library/nginx",
        "docker.io/./library/nginx",
    ],
)
def test_image_reference_refuses_a_defective_path_segment(reference: str) -> None:
    error = _rejection(validate_image_reference, reference)
    assert error.code is ErrorCode.validation_error
    assert error.message == (
        "image reference must not contain '.' or '..' or an empty path segment"
    )
    assert reference not in error.message


@pytest.mark.parametrize(
    "reference",
    [
        "docker.io",
        "docker.io:1.23",
        "index.docker.io",
        "registry-1.docker.io",
        "localhost",
        "localhost:5000",
        "ghcr.io",
        "my.registry:5000",
    ],
)
def test_image_reference_refuses_a_reference_that_names_only_a_registry(reference: str) -> None:
    for validator in (validate_image_reference, validate_registry):
        error = _rejection(validator, reference)
        assert error.code is ErrorCode.validation_error
        assert error.status_code == 400
        assert error.message == "image reference must name a repository after the registry host"
        assert reference not in error.message


@pytest.mark.parametrize(
    "reference",
    [
        "nginx; rm -rf /",
        "nginx;rm",
        "nginx rm",
        "nginx\t1",
        "nginx:1.27\n",
        "nginx$HOME",
        "$(id)",
        "nginx`id`",
        "nginx\\x",
        "nginx\x00",
        "Nginx",
        "-nginx",
        "nginx:",
        "nginx@sha256:abc",
        "nginx:1.23/x",
        "a" * 256,
        "",
    ],
)
def test_image_reference_refuses_grammar_violations_and_forbidden_characters(
    reference: str,
) -> None:
    error = _rejection(validate_image_reference, reference)
    assert error.code is ErrorCode.validation_error
    assert error.message.startswith("image reference must match ^[a-z0-9]")
    assert reference == "" or reference not in error.message


# ------------------------------------------------------------------------ registries


@pytest.mark.parametrize(
    "reference",
    [
        "docker.io/library/nginx",
        "index.docker.io/library/nginx",
        "registry-1.docker.io/library/nginx",
    ],
)
def test_registry_folds_every_docker_hub_spelling_onto_docker_io(reference: str) -> None:
    assert validate_registry(reference) == DEFAULT_REGISTRIES[0] == "docker.io"


@pytest.mark.parametrize("reference", ["nginx", "nginx:1.23", "library/nginx", f"nginx@{DIGEST}"])
def test_registry_resolves_an_unqualified_reference_to_docker_hub(reference: str) -> None:
    assert validate_registry(reference) == "docker.io"


@pytest.mark.parametrize(
    "allowed", [("docker.io",), ("index.docker.io",), ("registry-1.docker.io",), ("DOCKER.IO",)]
)
def test_registry_allowlist_entry_in_any_docker_hub_spelling_admits_every_alias(
    allowed: tuple[str, ...],
) -> None:
    for reference in ("nginx", "index.docker.io/library/nginx", "docker.io/library/nginx"):
        assert validate_registry(reference, allowed) == "docker.io"


def test_registry_admits_a_widened_allowlist_and_refuses_the_default() -> None:
    assert validate_registry("ghcr.io/owner/img", ("ghcr.io",)) == "ghcr.io"
    assert validate_registry("localhost/app", ("localhost",)) == "localhost"
    assert _rejection(validate_registry, "ghcr.io/owner/img").code is ErrorCode.validation_error
    assert _rejection(validate_registry, "localhost/app").code is ErrorCode.validation_error


@pytest.mark.parametrize(
    ("reference", "allowed"),
    [
        ("ghcr.io/owner/img", ("docker.io",)),
        ("ghcr.io/owner/img", ()),
        ("nginx", ()),
        ("nginx", ("ghcr.io",)),
        ("localhost/app", ("docker.io",)),
        ("index.docker.io/library/nginx", ("ghcr.io",)),
    ],
)
def test_registry_refuses_a_host_outside_the_allowlist(
    reference: str, allowed: tuple[str, ...]
) -> None:
    error = _rejection(validate_registry, reference, allowed)
    assert error.code is ErrorCode.validation_error
    assert error.message == "image registry must be on the allowed registry list"
    assert reference not in error.message


@pytest.mark.parametrize(
    "reference",
    ["localhost:5000/app", "registry.example.com:5000/app", "nginx/../etc", "nginx/"],
)
def test_registry_refuses_a_reference_the_image_gate_rejects(reference: str) -> None:
    assert _rejection(validate_registry, reference).code is ErrorCode.validation_error


# ------------------------------------------------------------------------ revisions


@pytest.mark.parametrize("ref", [SHA, "0" * 40])
def test_revision_accepts_a_resolved_sha(ref: str) -> None:
    assert validate_revision(ref) == ref


@pytest.mark.parametrize("ref", ["main", "release/v1.2", "feature/ABC-1", "feature-" + "a" * 33])
def test_revision_accepts_a_branch_name(ref: str) -> None:
    assert validate_revision(ref) == ref


@pytest.mark.parametrize(
    "ref",
    [
        "",
        "-main",
        "/main",
        "main/",
        "main.lock",
        "a..b",
        "a//b",
        "a" * 39,
        "a" * 41,
        "HEAD; rm -rf /",
        "main --upload-pack=/bin/sh",
        "main branch",
        "main\n",
        "main`id`",
        "$(id)",
        "main~1",
        "g" * 256,
    ],
)
def test_revision_refuses_an_option_shaped_or_traversal_shaped_ref(ref: str) -> None:
    error = _rejection(validate_revision, ref)
    assert error.code is ErrorCode.validation_error
    assert error.message.startswith("revision must be a 40-character lowercase hex sha")


# ------------------------------------------------------------------------ ids and units


@pytest.mark.parametrize("cid", ["abc123def456", "abc123def4567890abcdef", "a" * 64])
def test_container_id_accepts_dockers_alphabet_and_length_range(cid: str) -> None:
    assert validate_container_id(cid) == cid


@pytest.mark.parametrize(
    "cid",
    ["abc123def45", "ABC123DEF456", "abc123def45g", "a" * 65, "abc123def456;rm -rf /", ""],
)
def test_container_id_refuses_anything_else(cid: str) -> None:
    error = _rejection(validate_container_id, cid)
    assert error.code is ErrorCode.validation_error
    assert error.status_code == 400
    assert error.message == "container id must match ^[a-f0-9]{12,64}$"


@pytest.mark.parametrize(
    "unit",
    [
        "nginx.service",
        "docker.service",
        "getty@tty1.service",
        "php8.2-fpm.service",
        "docker-compose:svc",
    ],
)
def test_unit_name_accepts_a_systemd_unit(unit: str) -> None:
    assert validate_unit_name(unit) == unit


@pytest.mark.parametrize(
    "unit",
    [
        "",
        "nginx service",
        "nginx;rm",
        "nginx\n",
        "/bin/sh",
        "nginx`id`",
        "$(id)",
        "a" * 256,
    ],
)
def test_unit_name_refuses_anything_else(unit: str) -> None:
    error = _rejection(validate_unit_name, unit)
    assert error.code is ErrorCode.validation_error
    assert error.status_code == 400
    assert error.message == "unit name must match ^[A-Za-z0-9@._:-]{1,255}$"


# ------------------------------------------------------------------------ thresholds


@pytest.mark.parametrize(
    "value",
    [
        "90",
        "",
        None,
        [90],
        {"threshold": 90},
        1 + 2j,
        True,
        False,
        float("nan"),
        float("inf"),
        float("-inf"),
        10**400,
        -(10**400),
    ],
)
def test_threshold_refuses_a_non_numeric_boolean_or_non_finite_value(value: object) -> None:
    error = _rejection(validate_threshold, "cpu.usage_user", value)
    assert error.code is ErrorCode.validation_error
    assert error.status_code == 400
    assert error.message == FINITE_MESSAGE


@pytest.mark.parametrize(
    ("metric", "value", "expected"),
    [
        ("cpu.usage_user", 90, 90.0),
        ("cpu.usage_total", 0.0, 0.0),
        ("cpu.usage_total", 100, 100.0),
        ("mem.used_percent", 0, 0.0),
        ("mem.used_percent", 100, 100.0),
        ("disk.used_percent", 0, 0.0),
        ("disk.used_percent", 100, 100.0),
        ("disk.used_percent", 85.5, 85.5),
        ("mem.used_bytes", 0, 0.0),
        ("disk.used_bytes", 0, 0.0),
        ("disk.free_bytes", 0, 0.0),
        ("disk.total_bytes", 1_099_511_627_776, 1_099_511_627_776.0),
        ("disk.inodes_free", 0, 0.0),
        ("disk.inodes_free", 5, 5.0),
        ("net.sent_errors", 0, 0.0),
        ("net.sent_errors", 5, 5.0),
        ("process.present", 0.0, 0.0),
    ],
)
def test_threshold_returns_a_float_within_the_metrics_bound(
    metric: str, value: float, expected: float
) -> None:
    assert validate_threshold(metric, value) == expected


@pytest.mark.parametrize(
    ("metric", "value", "message"),
    [
        ("cpu.usage_total", -1, "percent threshold must be between 0 and 100"),
        ("cpu.usage_total", 100.1, "percent threshold must be between 0 and 100"),
        ("cpu.usage_total", 101, "percent threshold must be between 0 and 100"),
        ("cpu.usage_user", -0.1, "percent threshold must be between 0 and 100"),
        ("mem.used_percent", 100.1, "percent threshold must be between 0 and 100"),
        ("disk.used_percent", -1, "percent threshold must be between 0 and 100"),
        ("disk.used_percent", 101, "percent threshold must be between 0 and 100"),
        ("mem.used_bytes", -1, "threshold for this metric must be zero or greater"),
        ("disk.free_bytes", -1, "threshold for this metric must be zero or greater"),
        ("net.sent_errors", -0.1, "threshold for this metric must be zero or greater"),
        ("net.sent_errors", -5, "threshold for this metric must be zero or greater"),
        ("process.present", -1, "threshold for this metric must be zero or greater"),
        ("gpu.temperature", 1.0, "metric is not one this control plane evaluates"),
    ],
)
def test_threshold_bounds_follow_the_metric_unit(metric: str, value: float, message: str) -> None:
    error = _rejection(validate_threshold, metric, value)
    assert error.code is ErrorCode.validation_error
    assert error.status_code == 400
    assert error.message == message


# ------------------------------------------------------------------------ counts and intervals


@pytest.mark.parametrize("value", [1, 2, 10])
def test_breach_count_accepts_the_fixed_range(value: int) -> None:
    assert validate_breach_count(value) == value


@pytest.mark.parametrize("value", [0, 11, -1, True, False])
def test_breach_count_refuses_outside_the_fixed_range(value: int) -> None:
    error = _rejection(validate_breach_count, value)
    assert error.code is ErrorCode.validation_error
    assert error.status_code == 400
    assert error.message == "consecutive_breaches must be between 1 and 10"


@pytest.mark.parametrize("value", [60, 3600, 86400])
def test_repeat_interval_accepts_the_fixed_range(value: int) -> None:
    assert validate_repeat_interval(value) == value


@pytest.mark.parametrize("value", [59, 86401, -60, True, False])
def test_repeat_interval_refuses_outside_the_fixed_range(value: int) -> None:
    error = _rejection(validate_repeat_interval, value)
    assert error.code is ErrorCode.validation_error
    assert error.status_code == 400
    assert error.message == "repeat_interval_seconds must be between 60 and 86400"


# ------------------------------------------------------------------------ cursors


def test_cursor_round_trips_an_aware_timestamp_and_id() -> None:
    encoded = encode_cursor(SAMPLE_TIME, 7)

    assert validate_cursor(encoded) == (SAMPLE_TIME, 7)
    assert "=" not in encoded


def test_cursor_decodes_a_z_suffixed_timestamp() -> None:
    assert validate_cursor(_cursor(b"2026-05-04T10:15:30Z|3")) == (SAMPLE_TIME, 3)


def test_cursor_preserves_the_offset_instant_in_utc() -> None:
    plus_two = SAMPLE_TIME.astimezone(timezone(timedelta(hours=2)))
    assert validate_cursor(_cursor(f"{plus_two.isoformat()}|1".encode())) == (SAMPLE_TIME, 1)


def test_encode_cursor_refuses_a_naive_timestamp_or_negative_id() -> None:
    with pytest.raises(ValueError):
        encode_cursor(datetime(2026, 5, 4, 10, 15, 30), 1)
    with pytest.raises(ValueError):
        encode_cursor(SAMPLE_TIME, -1)


@pytest.mark.parametrize(
    "cursor",
    [
        "",
        "\u00e9",
        "!!!!",
        _cursor(b"2026-05-04T10:15:30Z"),
        _cursor(b"2026-05-04T10:15:30Z|1|2"),
        _cursor(b"2026-05-04T10:15:30Z|abc"),
        _cursor(b"2026-05-04T10:15:30Z|1.5"),
        _cursor(b"not-a-timestamp|1"),
        _cursor(b"2026-05-04T10:15:30|1"),
        _cursor(b"2026-05-04T10:15:30Z|-1"),
    ],
)
def test_cursor_refuses_anything_it_did_not_issue(cursor: str) -> None:
    error = _rejection(validate_cursor, cursor)
    assert error.code is ErrorCode.invalid_cursor
    assert error.status_code == 400
    assert error.message == "cursor is not a cursor issued by this API"
