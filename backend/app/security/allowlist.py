"""Allowlisted-value validation: the API-side gate on every privileged argument.

This module enforces the rule the privileged-surface design rests on (AAP 0.4.3,
0.4.7): a privileged operation takes a **validated value, not text**. A container
operation may name only a container id, an image pull only a reference matching
the plan's image-reference grammar (which registry a host allows is that host's
own ``docker.registry_allowlist``, enforced by the agent), a deployment only a
configured target plus a revision, a log tail only a path inside an
administrator's root. **Nothing here executes anything** — every function is a
pure predicate over a string or a number that returns the accepted value
(normalised where noted) or raises :class:`app.schemas.common.AppError`.
Callers use the return value, never the raw input.

Two rules govern every rejection, and they are why the messages below are
module constants rather than f-strings:

* **A rejected value is never echoed back.** An image reference, a path or a
  branch name can itself carry a secret-shaped string, and the message reaches
  both the response and the log, so a message names the rule that failed
  (``host name must match ^[a-z0-9-]{1,64}$``) and never interpolates the input.
* **The bounds are the plan's, not invented ones** (AAP 0.7.2): percent
  thresholds 0-100, byte and count thresholds >= 0, breach counts 1-10, repeat
  intervals 60-86400 seconds, host names ``^[a-z0-9-]{1,64}$``, container ids
  12-64 hex, revisions 40 hex.

The backend check is the first gate, not the only one: the agent re-validates
every pushed log path against its own ``allowed_roots`` and confirms that a
container id exists on the host it was asked about (AAP 0.4.3), because the
control plane can see neither the host's filesystem nor its daemon.
"""

from __future__ import annotations

import base64
import binascii
import math
import posixpath
import re
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Final, NoReturn

from app.schemas.common import AppError, ErrorCode

__all__ = [
    "BRANCH_RE",
    "BYTE_METRICS",
    "CONTAINER_ID_RE",
    "COUNT_METRICS",
    "DEFAULT_REGISTRIES",
    "HOST_NAME_RE",
    "IMAGE_REFERENCE_RE",
    "MAX_BREACH_COUNT",
    "MAX_IMAGE_REFERENCE_LENGTH",
    "MAX_REPEAT_INTERVAL_SECONDS",
    "MAX_REVISION_LENGTH",
    "MIN_BREACH_COUNT",
    "MIN_REPEAT_INTERVAL_SECONDS",
    "PERCENT_METRICS",
    "PROCESS_PRESENT_METRIC",
    "REVISION_SHA_LENGTH",
    "UNIT_NAME_RE",
    "encode_cursor",
    "validate_breach_count",
    "validate_container_id",
    "validate_cursor",
    "validate_host_name",
    "validate_image_reference",
    "validate_log_path",
    "validate_registry",
    "validate_repeat_interval",
    "validate_repo_path",
    "validate_revision",
    "validate_threshold",
    "validate_unit_name",
]

# --------------------------------------------------------------------------- patterns
#
# Every pattern is applied with ``fullmatch`` rather than ``match``: in Python
# ``$`` also matches before a trailing newline, so ``match`` would accept
# ``"web-1\n"`` as a host name. ``fullmatch`` requires the whole string to be
# consumed, which closes that gap without altering the published patterns.

# Host names (AAP 0.7.2): 1-64 characters of lower-case alphanumerics and '-'.
HOST_NAME_RE: Final[re.Pattern[str]] = re.compile(r"^[a-z0-9-]{1,64}$")

# The image-reference grammar fixed verbatim by AAP 0.4.3. It is not widened
# here: a reference this pattern rejects cannot be pulled, whatever the
# registry list says.
IMAGE_REFERENCE_RE: Final[re.Pattern[str]] = re.compile(
    r"^[a-z0-9][a-z0-9._/-]*(:[A-Za-z0-9._-]+)?(@sha256:[a-f0-9]{64})?$"
)

# Docker's own container-id alphabet and length range.
CONTAINER_ID_RE: Final[re.Pattern[str]] = re.compile(r"^[a-f0-9]{12,64}$")

# systemd unit names, and the target of an `absent` alert rule.
UNIT_NAME_RE: Final[re.Pattern[str]] = re.compile(r"^[A-Za-z0-9@._:-]{1,255}$")

# A branch name, before the git-specific refusals in `validate_revision`.
BRANCH_RE: Final[re.Pattern[str]] = re.compile(r"^[A-Za-z0-9._/-]{1,255}$")

# A resolved git object id: lower-case hex and nothing else.
_REVISION_SHA_RE: Final[re.Pattern[str]] = re.compile(r"^[a-f0-9]{40}$")

# A string made only of hex characters is a sha attempt, so a wrong-length one
# is a mistyped object id rather than a branch name.
_HEX_ONLY_RE: Final[re.Pattern[str]] = re.compile(r"^[0-9a-f]+$")

# Characters an image reference may never contain. `IMAGE_REFERENCE_RE` already
# excludes all of them; the explicit check keeps the refusal legible and holds
# even if the grammar is ever adjusted.
_FORBIDDEN_IMAGE_CHAR_RE: Final[re.Pattern[str]] = re.compile(r"[\s\x00;$`\\]")

# ----------------------------------------------------------------------------- limits

MAX_IMAGE_REFERENCE_LENGTH: Final[int] = 255
MAX_REVISION_LENGTH: Final[int] = 255
REVISION_SHA_LENGTH: Final[int] = 40

# The default registry allowlist (AAP 0.4.2). An administrator widens
# `registry_allowlist` per host in the agent configuration, so this is the same
# default the agent applies and not a second policy.
DEFAULT_REGISTRIES: Final[tuple[str, ...]] = ("docker.io",)

# Docker Hub answers to three host names — ``docker.io`` is the short form,
# ``index.docker.io`` the historical one and ``registry-1.docker.io`` the API
# endpoint the daemon actually calls — so an allowlist entry naming any of them
# admits a reference naming any other. The spellings are the agent's
# (``internal/docker/allowlist.go``'s ``registryAliases``), so this validator and
# the agent fold the same names onto one registry.
_DOCKER_HUB_ALIASES: Final[dict[str, str]] = {
    "docker.io": DEFAULT_REGISTRIES[0],
    "index.docker.io": DEFAULT_REGISTRIES[0],
    "registry-1.docker.io": DEFAULT_REGISTRIES[0],
}

MIN_BREACH_COUNT: Final[int] = 1
MAX_BREACH_COUNT: Final[int] = 10
MIN_REPEAT_INTERVAL_SECONDS: Final[int] = 60
MAX_REPEAT_INTERVAL_SECONDS: Final[int] = 86_400

_MIN_PERCENT_THRESHOLD: Final[float] = 0.0
_MAX_PERCENT_THRESHOLD: Final[float] = 100.0
_MIN_NON_NEGATIVE_THRESHOLD: Final[float] = 0.0

# ------------------------------------------------------------------ metric families
#
# The metric names are the ones the agent reports and the evaluator compares
# (AAP 0.4.2, 0.4.6). A threshold is bounded by the unit of the metric it
# belongs to, so an unknown metric is refused instead of being given a
# meaningless bound.

PROCESS_PRESENT_METRIC: Final[str] = "process.present"

PERCENT_METRICS: Final[frozenset[str]] = frozenset(
    {
        "cpu.usage_total",
        "cpu.usage_user",
        "cpu.usage_system",
        "cpu.usage_iowait",
        "cpu.usage_steal",
        "mem.used_percent",
        "mem.swap_used_percent",
        "disk.used_percent",
    }
)

BYTE_METRICS: Final[frozenset[str]] = frozenset(
    {
        "mem.used_bytes",
        "mem.available_bytes",
        "mem.total_bytes",
        "mem.cached_bytes",
        "disk.used_bytes",
        "disk.free_bytes",
        "disk.total_bytes",
    }
)

COUNT_METRICS: Final[frozenset[str]] = frozenset(
    {
        "disk.inodes_free",
        "net.recv_bps",
        "net.sent_bps",
        "net.recv_errors",
        "net.sent_errors",
    }
)

# Bytes, counts and the presence flag share one bound — never negative.
# `process.present` is the presence metric: an alert rule for it compares
# `absent` and stores no threshold at all, because `alert_rules.threshold` is
# nullable and `ck_alert_rules_threshold_required_unless_absent` confines the
# NULL to that comparison. A threshold therefore reaches this gate for it only
# when a caller supplies one, and then it bounds a flag or a count, which can
# never be negative.
_NON_NEGATIVE_METRICS: Final[frozenset[str]] = (
    BYTE_METRICS | COUNT_METRICS | {PROCESS_PRESENT_METRIC}
)

# --------------------------------------------------------------------------- messages
#
# Each message names the rule that failed. None of them interpolates the
# rejected value, for the reason stated in the module docstring.

_HOST_NAME_RULE: Final[str] = "host name must match ^[a-z0-9-]{1,64}$"
_NUL_BYTE_RULE: Final[str] = "value must not contain a NUL byte"
_LOG_PATH_RULE: Final[str] = (
    "log path must be absolute, contain no '..' segment and lie inside its allowed root"
)
_REPO_PATH_RULE: Final[str] = "repository path must be absolute and contain no '..' segment"
_IMAGE_REFERENCE_RULE: Final[str] = (
    "image reference must match ^[a-z0-9][a-z0-9._/-]*(:[A-Za-z0-9._-]+)?"
    "(@sha256:[a-f0-9]{64})?$ and be at most 255 characters"
)
_IMAGE_REFERENCE_SEGMENT_RULE: Final[str] = (
    "image reference must not contain '.' or '..' or an empty path segment"
)
_IMAGE_REFERENCE_REPOSITORY_RULE: Final[str] = (
    "image reference must name a repository after the registry host"
)
_REGISTRY_RULE: Final[str] = "image registry must be on the allowed registry list"
_REVISION_RULE: Final[str] = (
    "revision must be a 40-character lowercase hex sha or a branch name matching "
    "^[A-Za-z0-9._/-]{1,255}$ with no leading '-' or '/', no trailing '/' or '.lock', "
    "and no '..' or '//'"
)
_CONTAINER_ID_RULE: Final[str] = "container id must match ^[a-f0-9]{12,64}$"
_UNIT_NAME_RULE: Final[str] = "unit name must match ^[A-Za-z0-9@._:-]{1,255}$"
_FINITE_NUMBER_RULE: Final[str] = "threshold must be a finite number"
_PERCENT_THRESHOLD_RULE: Final[str] = "percent threshold must be between 0 and 100"
_NON_NEGATIVE_THRESHOLD_RULE: Final[str] = "threshold for this metric must be zero or greater"
_UNKNOWN_METRIC_RULE: Final[str] = "metric is not one this control plane evaluates"
_BREACH_COUNT_RULE: Final[str] = "consecutive_breaches must be between 1 and 10"
_REPEAT_INTERVAL_RULE: Final[str] = "repeat_interval_seconds must be between 60 and 86400"
_CURSOR_RULE: Final[str] = "cursor is not a cursor issued by this API"


def _fail(code: ErrorCode, message: str, *, status_code: int = 400) -> NoReturn:
    """Raise the single error shape this module produces and stop.

    Every rejection goes through here so that no validator can accidentally
    raise a bare exception, choose its own status code, or build a message that
    echoes the rejected value. ``message`` must be one of the module's rule
    constants; ``status_code`` is overridable because a WebSocket handshake
    reads it to choose its close code.
    """
    raise AppError(code=code, message=message, status_code=status_code)


def validate_host_name(name: str) -> str:
    """Return ``name`` when it is a legal host name, else raise.

    The bound is AAP 0.7.2's: 1-64 characters of ``[a-z0-9-]``. Upper case,
    underscores, dots, whitespace and anything else that could be read as shell
    syntax are refused, so a name is safe to place in a label, a URL query and
    an alert subject.
    """
    if not HOST_NAME_RE.fullmatch(name):
        _fail(ErrorCode.validation_error, _HOST_NAME_RULE)
    return name


def _strictly_inside(path: str, root: str) -> bool:
    """Return whether ``path`` lies strictly below ``root`` on a path boundary.

    A log source names a file inside its allowed root, never a directory, so
    equality is not containment: a source naming the root is accepted, pushed and
    applied, and the host then opens a directory, ships nothing and reports no
    error. ``root.rstrip("/") + "/"`` gives "/" for a root of "/" and leaves no
    trailing slash to double up, so the one prefix test needs no special case —
    and "/" itself is not strictly inside the filesystem root.
    """
    return path != root and path.startswith(root.rstrip("/") + "/")


def validate_log_path(path: str, allowed_root: str) -> str:
    """Return the normalised ``path`` when it lies strictly inside ``allowed_root``, else raise.

    Both arguments are normalised with :func:`posixpath.normpath` first, so
    ``/var/log/../log/app.log`` is judged as ``/var/log/app.log``, and the
    absolute-path requirement then rejects anything that resolved to a relative
    path. Containment is decided on a **path boundary** —
    ``path.startswith(root + "/")`` — never on a bare string prefix, because
    ``/var/logs-evil/app.log`` shares a prefix with ``/var/logs`` and would
    otherwise pass.

    Containment is **strict**: a log source names a file inside its root, not the
    root directory itself, so the root, the root with a trailing slash and a ``.``
    path normalising to the root are all refused. A source naming the root passes a
    containment test, is pushed and applied, and then ships nothing with no
    diagnostic anywhere, which is why the rule is strict here. For a root of ``/``
    every absolute path other than ``/`` itself lies strictly below it, so ``/``
    alone is refused.

    A directory strictly **below** the root is a different matter and is not
    detectable here: the control plane cannot stat the host's filesystem (AAP
    0.4.3), so this gate refuses only the root itself and any path or symlink that
    resolves onto it. Whether a contained path names a regular file is the agent's
    check when it opens the source.

    That lexical test alone cannot meet AAP 0.4.3's rule that logs are opened
    only under the configured ``allowed_roots``: a symlink inside the root that
    points outside it passes a lexical test and fails only on the host. Once the
    lexical checks pass, the root and the path are therefore resolved with
    :func:`posixpath.realpath` — on Linux the very same function as
    :func:`os.path.realpath`, and this module already imports ``posixpath`` for
    its host-path handling — and the same strict boundary test is applied to the
    resolved pair, so a symlink leaving the root is refused whether dangling or
    not and a symlink resolving to the root itself is refused as well, while a
    symlink whose target stays strictly inside the root is accepted. The lexical
    checks run first because resolving a relative root or path would depend on
    the process's working directory. Containment is decided on the resolved
    paths; the lexically **normalised** path is what is returned, so
    ``/var/log/../log/app.log`` still comes back as ``/var/log/app.log``.

    This is the first gate, not the only one: the agent re-checks the same rule
    against its local ``allowed_roots`` when the source is pushed to it (AAP
    0.4.3), so a compromised control plane cannot turn a host's tailer into a
    reader for arbitrary paths.
    """
    if "\x00" in path or "\x00" in allowed_root:
        _fail(ErrorCode.validation_error, _NUL_BYTE_RULE)
    root = posixpath.normpath(allowed_root)
    normalised = posixpath.normpath(path)
    if (
        not posixpath.isabs(normalised)
        or not posixpath.isabs(root)
        or ".." in normalised.split("/")
        or not _strictly_inside(normalised, root)
    ):
        _fail(ErrorCode.validation_error, _LOG_PATH_RULE)
    # The lexical test cannot see a symlink inside the root pointing out of it,
    # so containment is decided again on the resolved paths (AAP 0.4.3), with the
    # same strictness: a symlink resolving onto the root names a directory too.
    # Both arguments are absolute by now, so resolution does not depend on the cwd.
    resolved_root = posixpath.realpath(root)
    resolved = posixpath.realpath(normalised)
    if not _strictly_inside(resolved, resolved_root):
        _fail(ErrorCode.validation_error, _LOG_PATH_RULE)
    return normalised


def validate_repo_path(path: str) -> str:
    """Return the normalised ``path`` when it is shaped like a repository path, else raise.

    Only the shape is validated here — absolute, normalised, no ``..`` segment,
    no NUL byte — which is what AAP 0.7.2 fixes. Whether the directory exists
    and whether the host's git credentials can reach the remote are the agent's
    checks, because the control plane never touches a managed host's
    filesystem and could not know.

    Unlike a log path, a ``..`` segment is refused in the value as given rather
    than resolved away: ``/srv/app/../../etc`` would normalise to ``/etc``, and
    accepting that would let a target that reads as being inside ``/srv/app``
    point somewhere else entirely.
    """
    if "\x00" in path:
        _fail(ErrorCode.validation_error, _NUL_BYTE_RULE)
    normalised = posixpath.normpath(path)
    if not posixpath.isabs(normalised) or ".." in path.split("/"):
        _fail(ErrorCode.validation_error, _REPO_PATH_RULE)
    return normalised


def validate_image_reference(reference: str) -> str:
    """Return ``reference`` when it is a legal image reference, else raise.

    The grammar is AAP 0.4.3's, applied verbatim. On top of it the reference
    must fit in :data:`MAX_IMAGE_REFERENCE_LENGTH` characters and must carry
    none of the characters that would be shell- or flag-active anywhere the
    reference is later placed: whitespace, a newline, a NUL, ``;``, ``$``, a
    backtick or a backslash.

    The path may also carry no ``.``, ``..`` or empty segment. The grammar's
    character class admits all three, and the agent refuses them
    (``internal/docker/allowlist.go``), so ``nginx/../etc``, ``nginx/./x``,
    ``nginx//x`` and ``nginx/`` would otherwise pass this gate and then fail on
    every host. The segments are taken the way the agent's ``referencePath``
    takes them — the digest is cut at the first ``@`` and the tag at the first
    ``:`` of what remains — and that cut is positional because the grammar
    admits ``:`` only as the tag separator and no ``/`` may follow it.

    A reference may also not stop at the registry host: the name must go on to
    a repository. The agent takes the first path segment as a registry host
    when it carries a ``.`` or a ``:`` or equals ``localhost``, leaving an
    empty repository, and refuses that reference as ``registry host without a
    repository`` (``internal/docker/allowlist.go``). So ``docker.io`` and
    ``docker.io:1.23`` are refused here too, mirroring that refusal, so nothing
    passes this gate only to fail on every host.

    Note what this grammar does **not** admit: a registry carrying a port
    (``localhost:5000/app``), because ``:`` may appear only in the tag position
    after the name. Such a reference is rejected here rather than in
    :func:`validate_registry`, which is called with references that already
    passed this gate.
    """
    if (
        len(reference) > MAX_IMAGE_REFERENCE_LENGTH
        or _FORBIDDEN_IMAGE_CHAR_RE.search(reference)
        or not IMAGE_REFERENCE_RE.fullmatch(reference)
    ):
        _fail(ErrorCode.validation_error, _IMAGE_REFERENCE_RULE)
    # The pattern fixes the shape, so the tag and the digest come off
    # positionally: the only ':' it admits outside the digest is the tag
    # separator, and no '/' may follow either. The segments are then judged as
    # the agent judges them, so nothing passes here only to be refused on every
    # host.
    name = reference.split("@", 1)[0].partition(":")[0]
    if any(segment in ("", ".", "..") for segment in name.split("/")):
        _fail(ErrorCode.validation_error, _IMAGE_REFERENCE_SEGMENT_RULE)
    head, separator, _ = name.partition("/")
    if separator == "" and ("." in head or ":" in head or head == "localhost"):
        _fail(ErrorCode.validation_error, _IMAGE_REFERENCE_REPOSITORY_RULE)
    return reference


def _canonical_registry(host: str) -> str:
    """Return the one name the registry ``host`` is known by.

    The agent's ``canonicalRegistry`` in ``internal/docker/allowlist.go`` is
    mirrored exactly: surrounding whitespace is dropped, the host is lower-cased,
    a single trailing ``/`` is stripped and Docker Hub's spellings are folded
    onto the canonical host. An entry that names nothing stays empty, so it
    matches no reference.
    """
    canonical = host.strip().lower().removesuffix("/")
    return _DOCKER_HUB_ALIASES.get(canonical, canonical)


def validate_registry(reference: str, allowed: Sequence[str] = DEFAULT_REGISTRIES) -> str:
    """Return the registry ``reference`` names when it is allowlisted, else raise.

    The registry is parsed the way Docker does: the first path component is the
    registry **when it contains a ``.`` or a ``:`` or equals ``localhost``**,
    and any other reference belongs to ``docker.io``. So ``nginx`` and
    ``library/nginx`` resolve to ``docker.io`` while ``ghcr.io/owner/img``
    resolves to ``ghcr.io``. Comparison against ``allowed`` is
    case-insensitive.

    Docker Hub's three host names are folded onto one canonical registry — both
    on the parsed registry and on every entry of ``allowed`` — so an allowlist
    naming ``index.docker.io`` or ``registry-1.docker.io`` admits a reference
    naming ``docker.io`` and the other way round, exactly as the agent folds
    them. The canonical name is what is returned.

    :func:`validate_image_reference` runs first, so a malformed reference never
    reaches the parser. An administrator widens ``registry_allowlist`` per host
    in the agent configuration (AAP 0.4.2) and the agent enforces that list:
    the control plane holds no copy of it, so nothing under ``app`` calls this
    on the request path. It stays as the reviewed mirror of the rule the agent
    applies (``internal/docker/allowlist.go``), folding Docker Hub's spellings
    and defaulting to :data:`DEFAULT_REGISTRIES`, for a caller handed a concrete
    list — the two sides then canonicalise the same names the same way.
    """
    validated = validate_image_reference(reference)
    # The digest and the tag are not part of the path, so only the name portion
    # is split; `head` is then a registry only when a '/' follows it and the
    # head itself carries a registry signal.
    name = validated.split("@", 1)[0]
    head, separator, _ = name.partition("/")
    is_registry = separator == "/" and ("." in head or ":" in head or head == "localhost")
    registry = _canonical_registry(head if is_registry else DEFAULT_REGISTRIES[0])
    if registry not in {_canonical_registry(entry) for entry in allowed}:
        _fail(ErrorCode.validation_error, _REGISTRY_RULE)
    return registry


def validate_revision(ref: str) -> str:
    """Return ``ref`` when it is a resolved sha or a legal branch name, else raise.

    Two shapes are accepted: exactly :data:`REVISION_SHA_LENGTH` lower-case hex
    characters, returned unchanged; or a branch name of up to
    :data:`MAX_REVISION_LENGTH` characters matching ``^[A-Za-z0-9._/-]{1,255}$``
    and free of the forms git would read as something other than a ref — a
    leading ``-`` (a git option), a leading or trailing ``/``, a trailing
    ``.lock``, and ``..`` or ``//`` anywhere. A string made only of hex
    characters is a sha attempt, so a wrong-length one (39 or 41 characters) is
    refused as a mistyped object id rather than accepted as a branch name.

    What reaches git as an argument is never this text: the agent resolves the
    branch against the remote and passes only the resolved 40-character sha to
    ``git`` (AAP 0.4.3). This function exists so that no option-shaped or
    traversal-shaped string is ever sent toward the host.
    """
    if _REVISION_SHA_RE.fullmatch(ref):
        return ref
    if (
        len(ref) > MAX_REVISION_LENGTH
        or not BRANCH_RE.fullmatch(ref)
        or ref.startswith(("-", "/"))
        or ref.endswith(("/", ".lock"))
        or ".." in ref
        or "//" in ref
        or _HEX_ONLY_RE.fullmatch(ref) is not None
    ):
        _fail(ErrorCode.validation_error, _REVISION_RULE)
    return ref


def validate_container_id(cid: str) -> str:
    """Return ``cid`` when it is a legal container id, else raise.

    Docker's own alphabet and length range: 12-64 lower-case hex characters. The
    id is refused here **before** any frame is sent to the agent, and the agent
    additionally confirms that the id exists on the host it was asked about
    (AAP 0.4.3), so an id naming another host's container is stopped on both
    sides of the boundary.
    """
    if not CONTAINER_ID_RE.fullmatch(cid):
        _fail(ErrorCode.validation_error, _CONTAINER_ID_RULE)
    return cid


def validate_unit_name(unit: str) -> str:
    """Return ``unit`` when it is a legal systemd unit name, else raise.

    Used for the unit a deployment restarts and for the ``target`` of an
    ``absent`` alert rule. The alphabet — letters, digits, ``@``, ``.``, ``_``,
    ``:`` and ``-`` — is exactly what a unit name needs (``getty@tty1.service``)
    and holds none of the characters a ``systemctl`` argument could be abused
    with.
    """
    if not UNIT_NAME_RE.fullmatch(unit):
        _fail(ErrorCode.validation_error, _UNIT_NAME_RULE)
    return unit


def validate_threshold(metric: str, value: float) -> float:
    """Return ``value`` as a ``float`` when it is a legal threshold for ``metric``.

    ``bool`` is refused explicitly — ``isinstance(True, int)`` is ``True``, so a
    flag posted into the threshold field would otherwise arrive as ``1`` — and so
    is any other non-numeric value, with that same validation error: a value
    that is not an ``int`` or a ``float`` would otherwise reach
    :func:`math.isfinite` and escape as a ``TypeError``, surfacing as a 500
    instead of a 400. An integer outside the float range (``10**400``) is
    refused with that same validation error rather than escaping the conversion
    as an ``OverflowError`` and surfacing as a 500 just the same. A non-finite
    value (``nan``, ``inf``) is refused because no comparison against it can
    ever be false and the rule would fire forever. The bound then follows the
    metric's unit: :data:`PERCENT_METRICS` must be within 0-100,
    :data:`BYTE_METRICS`, :data:`COUNT_METRICS` and
    :data:`PROCESS_PRESENT_METRIC` must be zero or greater. A metric outside
    those families is refused rather than given a bound nobody defined.
    """
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        _fail(ErrorCode.validation_error, _FINITE_NUMBER_RULE)
    try:
        threshold = float(value)
    except OverflowError:
        _fail(ErrorCode.validation_error, _FINITE_NUMBER_RULE)
    if not math.isfinite(threshold):
        _fail(ErrorCode.validation_error, _FINITE_NUMBER_RULE)
    if metric in PERCENT_METRICS:
        if not _MIN_PERCENT_THRESHOLD <= threshold <= _MAX_PERCENT_THRESHOLD:
            _fail(ErrorCode.validation_error, _PERCENT_THRESHOLD_RULE)
        return threshold
    if metric in _NON_NEGATIVE_METRICS:
        if threshold < _MIN_NON_NEGATIVE_THRESHOLD:
            _fail(ErrorCode.validation_error, _NON_NEGATIVE_THRESHOLD_RULE)
        return threshold
    _fail(ErrorCode.validation_error, _UNKNOWN_METRIC_RULE)


def validate_breach_count(value: int) -> int:
    """Return ``value`` when it is a legal ``consecutive_breaches`` count, else raise.

    AAP 0.7.2 fixes the range at 1-10: one breach fires on the first sample, and
    the ceiling keeps the window a bound on alert latency rather than a number
    nobody can reason about at the 30-second report cadence.
    """
    if isinstance(value, bool) or not MIN_BREACH_COUNT <= value <= MAX_BREACH_COUNT:
        _fail(ErrorCode.validation_error, _BREACH_COUNT_RULE)
    return value


def validate_repeat_interval(value: int) -> int:
    """Return ``value`` when it is a legal ``repeat_interval_seconds``, else raise.

    AAP 0.7.2 fixes the range at 60-86400 seconds: below a minute a repeat
    would compete with the report cadence, and above a day a still-firing alert
    would go unmentioned.
    """
    if (
        isinstance(value, bool)
        or not MIN_REPEAT_INTERVAL_SECONDS <= value <= MAX_REPEAT_INTERVAL_SECONDS
    ):
        _fail(ErrorCode.validation_error, _REPEAT_INTERVAL_RULE)
    return value


def encode_cursor(ts: datetime, id: int) -> str:
    """Return the opaque paging cursor for the ``(ts, id)`` row a page ended on.

    ``GET /logs`` pages with ``ORDER BY ts DESC, id DESC``, so the cursor is
    that pair (AAP 0.7.3). It is encoded as URL-safe base64 with the padding
    stripped, so it can be sent in a query string unchanged. A naive timestamp
    or a negative id is a programming error rather than client input, so both
    raise :class:`ValueError` here instead of producing a cursor that can never
    be decoded.
    """
    if id < 0 or ts.tzinfo is None or ts.utcoffset() is None:
        raise ValueError("cursor requires a timezone-aware timestamp and a non-negative id")
    payload = f"{ts.astimezone(UTC).isoformat()}|{id}"
    return base64.urlsafe_b64encode(payload.encode("ascii")).decode("ascii").rstrip("=")


def validate_cursor(cursor: str) -> tuple[datetime, int]:
    """Return the ``(ts, id)`` pair a paging cursor encodes, else raise.

    Decoding is strict: the padding :func:`encode_cursor` stripped is restored,
    the alphabet is validated, exactly one ``|`` must survive, the timestamp
    must parse as ISO-8601 and must be timezone-aware, and the id must be a
    non-negative integer.

    Every failure raises :class:`AppError` with
    :attr:`~app.schemas.common.ErrorCode.invalid_cursor`, so a tampered or
    truncated cursor is a clean 400 rather than a 500 or a value no SQL
    comparison can accept.
    """
    try:
        padded = cursor + "=" * (-len(cursor) % 4)
        text = base64.b64decode(padded.encode("ascii"), altchars=b"-_", validate=True).decode(
            "ascii"
        )
    except (binascii.Error, UnicodeError, ValueError):
        _fail(ErrorCode.invalid_cursor, _CURSOR_RULE, status_code=400)

    stamp_text, separator, id_text = text.partition("|")
    if not separator or "|" in id_text:
        _fail(ErrorCode.invalid_cursor, _CURSOR_RULE, status_code=400)

    try:
        moment = datetime.fromisoformat(stamp_text)
        row_id = int(id_text)
    except ValueError:
        _fail(ErrorCode.invalid_cursor, _CURSOR_RULE, status_code=400)

    if row_id < 0 or moment.tzinfo is None or moment.utcoffset() is None:
        _fail(ErrorCode.invalid_cursor, _CURSOR_RULE, status_code=400)
    return moment.astimezone(UTC), row_id
