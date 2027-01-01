"""Host enrolment, inventory and host-scoped configuration contracts.

These models are the whole body surface of the host endpoints of plan 0.7.3:
``POST /hosts`` takes :class:`HostCreate` and answers :class:`HostCreated`,
``PATCH /hosts/{id}`` takes :class:`HostUpdate`, ``GET /hosts`` and the host
member of ``GET /hosts/{id}`` answer :class:`HostRead`, rotation answers
:class:`AgentTokenResponse`, the log-source and service-check routes of one host
take and answer the ``LogSource*`` and ``ServiceCheck*`` models below — the two
write endpoints answer :class:`LogSourceResponse` and
:class:`ServiceCheckResponse`, plan 0.7.3's ``{source}`` and ``{check}`` wrappers
the dashboard client reads, while the list endpoints answer a plain list of
:class:`LogSourceRead` or :class:`ServiceCheckRead`. ``GET /hosts/summary``
answers :class:`HostSummaryList` — one :class:`HostSummaryRow` per host, each
carrying the :class:`HostSummaryMetrics` the fleet overview's consumer bars and
row sparklines draw, so the screen reads its fleet-wide numbers in one request
instead of a fan-out per host.

``agent_token`` is the one field in this package that carries a secret, and it
exists on :class:`HostCreated` and :class:`AgentTokenResponse` alone: the token
is returned exactly once, on creation or on rotation, because the backend keeps
only its argon2id digest and its last four characters (plan 0.4.2, 0.4.7). Both
models exclude it from their repr (``Field(repr=False)``), so a body formatted
into a log line or a traceback does not print the credential, and neither
validation nor serialisation changes. No read model declares a field that could
carry the token or its digest, so a stored digest has no path back to a client;
:class:`HostRead` carries the non-secret token metadata alone — the stored last
four characters and the two timestamps the Settings token panel shows (plan
0.7.5).

Every model here is closed (``extra="forbid"``): a request member this contract
does not name is a validation error rather than a silently dropped field, and a
response assembled with a member the contract does not declare fails loudly
instead of losing it on the wire.

The host-name, log-path and label rules are judged by
``app.security.allowlist`` — the one implementation of AAP 0.4.3's "validated
value, not text" — which every validator below imports **inside its own body**
rather than at module level. ``app.security.allowlist`` imports
:class:`AppError` from ``app.schemas.common``, so a module-level import here
would make ``app.schemas`` depend on a module that depends on ``app.schemas``;
the deferred import keeps ``app.schemas`` importable on its own (importing this
module reads no environment and builds no security primitive) and cannot form a
cycle. A rejected allowlist value arrives as :class:`AppError`, whose message
names the rule that failed and never echoes the input; each validator re-raises
that message as a :class:`ValueError` so FastAPI renders it as this API's
``validation_error`` envelope rather than letting a service-layer exception
escape the request body's validation. The host-name rule is no exception: the
request models publish it on the OpenAPI schema as a non-validating annotation
(``_HOST_NAME_SCHEMA``) and not as a ``Field`` constraint, because pydantic
would enforce a constraint itself before the validator ran and the allowlist
would never be the judge — so the validation of a host name runs only through
``app.security.allowlist``, and a change to the bound there reaches the request
body and every other caller of the allowlist together.

A label value is not judged by the allowlist at all: it is free text written
verbatim into ``host_labels.value``, a PostgreSQL ``text`` column. It is
therefore held to the characters that column can hold and a stored label may
carry (``app.schemas.common.validated_text``), so a value PostgreSQL would
reject — a NUL byte, a lone surrogate — answers ``422`` naming ``labels`` at
the boundary rather than a ``500`` from the driver.

A log source's ``name``, ``path`` and ``allowed_root`` are the same kind of free
text, written verbatim into the ``log_sources`` ``text`` columns. Each is held to
the same characters (``app.schemas.common.validated_text``) for the same reason: a
NUL byte the driver refuses — or a lone surrogate no UTF-8 encoding can carry —
answers ``422`` naming the field instead of failing the ``INSERT`` as a ``500``,
and the C0 controls other than TAB and ESC, and DEL, are refused with it because
the stored value is rendered back in the dashboard's log-source list and pushed
to the agent in a ``config.sync`` frame (plan 0.4.3), where a newline or a
carriage return rewrites what the operator reads; TAB and ESC pass through the
shared rule in ``app.schemas.common.validated_text``.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from typing import Annotated, Any, Final, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from app.schemas.common import ULID, AppError, UtcDatetime, validated_text
from app.schemas.metrics import SeriesPoint

__all__ = [
    "AgentTokenResponse",
    "ConfigSyncRejection",
    "ConfigSyncState",
    "ConfigSyncStatus",
    "HostCreate",
    "HostCreated",
    "HostDetail",
    "HostLatestMetrics",
    "HostRead",
    "HostResponse",
    "HostStatus",
    "HostSummaryList",
    "HostSummaryMetrics",
    "HostSummaryRow",
    "HostUpdate",
    "LogSourceCreate",
    "LogSourceRead",
    "LogSourceResponse",
    "LogSourceUpdate",
    "ServiceCheckCreate",
    "ServiceCheckKind",
    "ServiceCheckRead",
    "ServiceCheckResponse",
    "ServiceCheckUpdate",
]

# The closed set of ``hosts.status`` values (plan 0.7.2). ``degraded`` is a
# display state the liveness sweep writes to ``hosts.status`` once a host is
# past 1.5 report intervals; it is never a ``host_status_events`` row — those
# exist only as ``up`` and ``down`` — so contractual uptime and the SLA report
# are untouched by it (plan 0.4.6).
HostStatus = Literal["pending", "up", "degraded", "down", "auth_failed", "disabled"]

# Host labels are filter inputs (``GET /hosts?label=``, the host scope selector),
# so they are bounded the way every other privileged value is (plan 0.4.3): a
# key from one closed character set, a value of at most 256 characters — the
# width of ``host_labels.value`` — and at most 32 labels per host, which keeps a
# label set inside one indexed query rather than a scan. A value is written
# verbatim into that ``text`` column, so it is also held to the characters
# PostgreSQL can store (``app.schemas.common.validated_text``): a NUL byte the
# driver refuses would otherwise answer ``500`` from the ``INSERT`` instead of a
# ``422`` naming ``labels`` at the boundary.
_LABEL_KEY_RE = re.compile(r"^[a-z0-9._-]{1,64}$")
_MAX_LABELS = 32
_MAX_LABEL_VALUE_LENGTH = 256

# Rule messages. None of them interpolates the rejected value: a label, a path
# or a target can itself carry a secret-shaped string, and the message reaches
# both the response body and the log (the rule app.security.allowlist states).
_LABEL_KEY_RULE = "label key must match ^[a-z0-9._-]{1,64}$"
_LABEL_VALUE_RULE = "label value must be at most 256 characters"
_LABEL_VALUE_TEXT_RULE = "label value must not contain control characters or unpaired surrogates"
_LABEL_COUNT_RULE = "a host may carry at most 32 labels"
_LOG_SOURCE_NAME_TEXT_RULE = (
    "log source name must not contain control characters or unpaired surrogates"
)
_LOG_PATH_TEXT_RULE = "log path must not contain control characters or unpaired surrogates"
_ALLOWED_ROOT_TEXT_RULE = "allowed_root must not contain control characters or unpaired surrogates"
_LOG_PATH_ABSOLUTE_RULE = "log path must be an absolute path"
_ALLOWED_ROOT_ABSOLUTE_RULE = "allowed_root must be an absolute path"
_TARGET_RULE = "target must not contain whitespace or control characters"
_HTTP_PATH_RULE = (
    "an http check path must start with '/' and contain no whitespace or control character"
)
_TCP_PORT_RULE = "a tcp check requires a port"
_TCP_PATH_RULE = "a tcp check takes no path"
_PROCESS_PORT_RULE = "a process check takes no port"
_PROCESS_PATH_RULE = "a process check takes no path"

# Targets reach the agent's probes and its process table, and an http path
# becomes the request target of ``GET http://<target>:<port><path>``. Neither is
# ever a shell string, but a whitespace, NUL or control character in either is
# never legitimate — it would split a request line on the host.
_FORBIDDEN_TARGET_RE = re.compile(r"[\s\x00-\x1f\x7f]")
_HTTP_PATH_RE = re.compile(r"^/[^\s\x00-\x1f\x7f]*$")

# The length bound on a check path is the width of ``service_checks.path``
# (plan 0.7.2), so a request can never be accepted here only to fail on insert.
_MAX_CHECK_PATH_LENGTH = 2048

# The published shape of a host name (AAP 0.7.2), attached to the request models
# as a JSON-schema annotation and never as a ``Field`` constraint: pydantic
# enforces a declared constraint *before* the after-validator runs, so a
# ``pattern`` on the field would judge the value itself and a widened bound in
# ``app.security.allowlist.HOST_NAME_RE`` would not reach the request body.
# ``tests/unit/test_schemas_hosts.py`` holds this annotation equal to that
# pattern, so the OpenAPI document stays truthful while the allowlist alone
# validates.
_HOST_NAME_SCHEMA: Final[dict[str, Any]] = {
    "pattern": r"^[a-z0-9-]{1,64}$",
    "minLength": 1,
    "maxLength": 64,
}
_HostName = Annotated[str, Field(json_schema_extra=_HOST_NAME_SCHEMA)]


def _validate_host_name(name: str) -> str:
    """Validate ``name`` through the allowlist, so the rule has one implementation.

    ``app.security.allowlist`` is imported inside the body: see the module
    docstring for why this module cannot import it at module level.
    """
    from app.security.allowlist import validate_host_name

    try:
        return validate_host_name(name)
    except AppError as error:
        raise ValueError(error.message) from error


def _validate_log_path(path: str, allowed_root: str) -> str:
    """Validate ``path`` against ``allowed_root`` through the allowlist.

    Returns the path as the allowlist normalises it, which is the value the
    handler stores and pushes to the agent — never the raw request text.
    ``app.security.allowlist`` is imported inside the body for the reason the
    module docstring gives.
    """
    from app.security.allowlist import validate_log_path

    try:
        return validate_log_path(path, allowed_root)
    except AppError as error:
        raise ValueError(error.message) from error


def _validate_labels(labels: Mapping[str, str]) -> dict[str, str]:
    """Return ``labels`` as a plain dict once every key and value is bounded.

    A value is held to the characters ``host_labels.value`` can actually hold:
    the column is a PostgreSQL ``text`` and the value is written into it
    verbatim, so a NUL byte the driver refuses (or a lone surrogate no UTF-8
    encoding can carry) is refused here as a ``422`` naming ``labels`` instead
    of failing the ``INSERT`` as a ``500``. The C0 controls other than TAB and
    ESC, and DEL, are refused with them, because a stored label is rendered back
    to the dashboard and read by the fleet filter, where a newline or a carriage
    return rewrites what the reader sees; TAB and ESC pass through the shared
    rule in ``app.schemas.common.validated_text``. The order of the rules is
    fixed: label count, key shape, value length, then the value's characters.
    """
    if len(labels) > _MAX_LABELS:
        raise ValueError(_LABEL_COUNT_RULE)
    bounded: dict[str, str] = {}
    for key, value in labels.items():
        if not _LABEL_KEY_RE.fullmatch(key):
            raise ValueError(_LABEL_KEY_RULE)
        if len(value) > _MAX_LABEL_VALUE_LENGTH:
            raise ValueError(_LABEL_VALUE_RULE)
        bounded[key] = validated_text(value, _LABEL_VALUE_TEXT_RULE)
    return bounded


class HostCreate(BaseModel):
    """Body of ``POST /hosts``: the administrator enrols one monitored server.

    The name rule has one implementation: the validator below hands the value to
    ``app.security.allowlist``, and the OpenAPI schema carries the rule as a
    non-validating annotation (``_HOST_NAME_SCHEMA``) rather than a ``Field``
    constraint, so a future change to the bound reaches the request body and
    every other caller of the allowlist together.
    """

    model_config = ConfigDict(extra="forbid")

    name: _HostName
    labels: dict[str, str] = Field(default_factory=dict)

    @field_validator("name")
    @classmethod
    def _check_name(cls, value: str) -> str:
        return _validate_host_name(value)

    @field_validator("labels")
    @classmethod
    def _check_labels(cls, value: dict[str, str]) -> dict[str, str]:
        return _validate_labels(value)


class HostUpdate(BaseModel):
    """Body of ``PATCH /hosts/{id}``: a partial edit of the host's own identity.

    Every member is optional and ``None`` is the "leave this column alone"
    value, so the handler passes only the fields the request actually set
    (``model_dump(exclude_unset=True)``): renaming a host must not thereby
    rewrite its labels.

    ``disabled: true`` maps to ``hosts.status = "disabled"`` in the handler and
    stops the agent's reports and its control channel from being accepted, so a
    host can be taken out of service without deleting its history; ``false``
    returns it to ``pending``, where the next accepted report makes it ``up``.
    """

    model_config = ConfigDict(extra="forbid")

    name: _HostName | None = None
    labels: dict[str, str] | None = None
    disabled: bool | None = None

    @field_validator("name")
    @classmethod
    def _check_name(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return _validate_host_name(value)

    @field_validator("labels")
    @classmethod
    def _check_labels(cls, value: dict[str, str] | None) -> dict[str, str] | None:
        if value is None:
            return None
        return _validate_labels(value)


class HostRead(BaseModel):
    """One host as ``GET /hosts``, the host member of ``GET /hosts/{id}`` and the
    ``host`` member of any response that names a host (an alert instance, for
    example) return it.

    ``from_attributes=True`` lets ``HostRead.model_validate(host_row)`` read a
    SQLAlchemy ``hosts`` row directly. Two members are not columns of that row:
    ``open_alerts`` is counted by the service from the host's non-resolved alert
    instances, and ``labels`` is a mapping assembled from the row's
    ``host_labels`` relationship (the ``_labels_from_rows`` validator converts
    the relationship's rows when a row is validated directly, so both paths
    build the same mapping). ``registered_at`` exists on the row and is
    deliberately not part of this contract: nothing on the dashboard shows it,
    and an undeclared column has no path into a response.

    ``token_last_four``, ``token_created_at`` and ``token_revoked_at`` are the
    additive host-token metadata plan 0.7.5's Settings screen shows ("host
    tokens (last four, created, revoked)"); plan 0.7.3's literal ``GET /hosts``
    row omits them, and ``docs/api.md`` records them in the Member provenance
    table. They carry only the stored ``host_tokens.last_four`` characters and
    the row's two timestamps (plan 0.7.2) — never ``token_hash`` and never a
    plaintext token — and each is ``None`` when the projection a response is
    built from did not read ``host_tokens``.
    """

    model_config = ConfigDict(extra="forbid", from_attributes=True)

    id: ULID
    name: str
    status: HostStatus
    # Backend receipt time of the latest accepted report, never the host's own
    # clock; ``None`` until the host's first accepted report.
    last_report_at: UtcDatetime | None = None
    # The interval the agent reported it actually used (plan 0.4.2), so the
    # dashboard shows measured cadence rather than the configured promise.
    report_interval_seconds: int = 30
    # ``backend_time - host_time`` in milliseconds as the agent last reported it;
    # nullable because ``hosts.clock_offset_ms`` is, and an offset beyond 60 000
    # drives the ``clock_skew`` warning at read time. No second flag column is
    # stored, so the warning can never disagree with the number it describes.
    clock_offset_ms: int | None = None
    agent_version: str | None = None
    # The host's single ``host_tokens`` row reduced to what the Settings token
    # panel shows (plan 0.7.5): the stored last four characters and the two
    # timestamps. ``None`` for a host with no token row, or for a projection that
    # did not read ``host_tokens``; the argon2id digest is not a member here, so
    # a stored hash has no path into a response.
    token_last_four: str | None = None
    token_created_at: UtcDatetime | None = None
    token_revoked_at: UtcDatetime | None = None
    open_alerts: int = 0
    labels: dict[str, str] = Field(default_factory=dict)

    @field_validator("labels", mode="before")
    @classmethod
    def _labels_from_rows(cls, value: Any) -> Any:
        """Accept the ORM's ``list[HostLabel]`` wherever a mapping is declared.

        A row validated straight from the database carries ``labels`` as the
        ``host_labels`` relationship, whose members hold ``key`` and ``value``
        columns. A mapping — what a service assembling labels itself passes —
        is returned untouched, and anything that is neither a mapping nor a
        sequence of label rows is handed on so pydantic reports the shape.
        """
        if isinstance(value, Mapping) or value is None or isinstance(value, (str, bytes)):
            return value
        if not isinstance(value, Iterable):
            return value
        labels: dict[str, str] = {}
        for row in value:
            key = getattr(row, "key", None)
            label_value = getattr(row, "value", None)
            if not isinstance(key, str) or not isinstance(label_value, str):
                return value
            labels[key] = label_value
        return labels


class HostResponse(BaseModel):
    """Body of ``PATCH /hosts/{id}``: the updated host under the ``host`` key.

    Plan 0.7.3 publishes the edit as ``{host}`` — the wrapper the API's other
    single-object write responses use — and the dashboard client types the
    answer as ``HostResponse { host }``, so the host is nested under that key
    instead of returned flat. The wrapper adds no field: ``host`` is the same
    :class:`HostRead` the fleet list returns, so a rename, a new label set or a
    disable is visible to the list, the detail summary and this response at once.
    """

    model_config = ConfigDict(extra="forbid")

    host: HostRead


class HostLatestMetrics(BaseModel):
    """The newest sample per metric family, as ``GET /hosts/{id}`` reports them.

    A typed record rather than a mapping of floats: the newest sample also has a
    collection time — ``collected_at`` is a timestamp, not a number — and every
    metric is ``None`` until the host's first accepted report, which a mapping
    of floats could not carry. The members are the report's headline values
    (plan 0.4.2): ``cpu_percent`` is ``100 - usage_idle``, ``mem_percent`` is
    ``mem.used_percent``, ``disk_percent`` is the fullest filesystem's
    ``used_percent``, and the two rates are the sums over interfaces.
    """

    model_config = ConfigDict(extra="forbid")

    collected_at: UtcDatetime | None = None
    cpu_percent: float | None = None
    mem_percent: float | None = None
    disk_percent: float | None = None
    net_recv_bps: float | None = None
    net_sent_bps: float | None = None


# The three states of a host's last ``config.sync`` push: the agent admitted every
# entry, it admitted the push and refused at least one entry, or the push itself
# failed (``app.services.config_sync``). The agent's own answer is what fills
# them, so a refused entry is never spelled as one not yet read.
ConfigSyncState = Literal["applied", "partial", "failed"]


class ConfigSyncRejection(BaseModel):
    """One entry of a pushed configuration the host's agent refused.

    The agent anchors every pushed path to what the host's local ``agent.yaml``
    grants and drops only the entries outside those grants (plan 0.4.3), so a
    refusal names where the entry sat in the push and why it was refused. ``list``
    is the pushed list (``log_sources``, ``deployment_targets`` or
    ``service_checks``), ``index`` its position in that list, ``id`` the entry's own
    id as the push named it, and ``reason`` the agent's own sentence. The agent
    never sends a payload or a credential, so nothing here can carry one
    (plan 0.14.1).
    """

    model_config = ConfigDict(extra="forbid")

    list: str
    index: int | None = None
    id: str
    reason: str


class ConfigSyncStatus(BaseModel):
    """The outcome of a host's last ``config.sync`` push, as its agent answered it.

    ``status`` is one of :data:`ConfigSyncState`'s three values, ``at`` is when the
    control plane recorded the outcome, ``rejected`` holds one entry per refused
    pushed entry (empty unless the status is ``partial``), and ``error`` is the
    bounded line of a push that failed whole. A host that has been pushed and
    answered cleanly carries ``applied``, so ``null`` on
    :attr:`HostDetail.config_sync` means no push outcome was recorded for the host
    in this backend process rather than that the host accepted its configuration.
    """

    model_config = ConfigDict(extra="forbid")

    status: ConfigSyncState
    at: UtcDatetime
    rejected: list[ConfigSyncRejection] = Field(default_factory=list)
    error: str | None = None


class HostDetail(BaseModel):
    """Body of ``GET /hosts/{id}``: the host, its counts and its newest metrics.

    ``counts`` is assembled by the handler and carries the keys the host header
    shows — ``open_alerts``, ``services``, ``deployments`` and ``log_sources``.
    Container count is deliberately absent: containers are read live from the
    agent and never stored (plan 0.4.4), so a stored count would be stale by the
    time it rendered.

    ``config_sync`` is the outcome of the host's last ``config.sync`` push as its
    agent answered it: the three managed lists travel as one frame, and the agent
    drops and reports the entries it refuses while applying the rest, so this is
    where a refusal that is not the whole push stays visible beside the counts it
    did not include. It is ``null`` before any push outcome was recorded in this
    backend process; the member is additive to plan 0.7.3's
    ``{host, counts, latest_metrics}`` and is documented in ``docs/api.md``.
    """

    model_config = ConfigDict(extra="forbid")

    host: HostRead
    counts: dict[str, int] = Field(default_factory=dict)
    latest_metrics: HostLatestMetrics = Field(default_factory=HostLatestMetrics)
    config_sync: ConfigSyncStatus | None = None


class HostSummaryMetrics(BaseModel):
    """One host's newest metric samples and CPU trend, as ``GET /hosts/summary`` reports them.

    The fleet overview reads these for every host in one request, so the row's
    consumer bars and its sparkline come from the same aggregate read rather than
    from a per-host fan-out. ``cpu_percent`` is the newest raw sample's
    ``100 - usage_idle`` over the last ten minutes — the derivation
    :class:`HostLatestMetrics` applies — ``mem_percent`` the newest
    ``used_percent`` and ``disk_percent`` the fullest filesystem's newest
    ``used_percent``; ``collected_at`` is the newest sample time any of those
    three came from. ``cpu_trend`` is the whole-host CPU utilisation
    ``100 - usage_idle`` over the window the caller asked for, ordered by time.

    A host with no sample in the window carries nulls and an empty trend: it is
    a host that has reported nothing yet, which the dashboard draws as an absent
    bar and a ``no data`` sparkline rather than as zero.
    """

    model_config = ConfigDict(extra="forbid")

    collected_at: UtcDatetime | None = None
    cpu_percent: float | None = None
    mem_percent: float | None = None
    disk_percent: float | None = None
    cpu_trend: list[SeriesPoint] = Field(default_factory=list)


class HostSummaryRow(BaseModel):
    """One row of ``GET /hosts/summary``: a host and the metric summary beside it.

    ``host`` is the same :class:`HostRead` the fleet list returns, so a summary
    row and a list row describe one host identically; ``metrics`` is the
    per-host reduction of the fleet-wide time-series reads the handler issued.
    """

    model_config = ConfigDict(extra="forbid")

    host: HostRead
    metrics: HostSummaryMetrics = Field(default_factory=HostSummaryMetrics)


class HostSummaryList(BaseModel):
    """Body of ``GET /hosts/summary``: the filtered fleet and its unfiltered size.

    ``hosts`` holds one :class:`HostSummaryRow` per host the label and status
    filters matched, in the fleet list's ``name, id`` order. ``total`` is the
    number of hosts in the fleet *before* those filters, so the header can state
    both "3 of 4 hosts" without a second request; it is the same number on every
    row's response however many rows the filter left, and ``0`` for an empty
    fleet.
    """

    model_config = ConfigDict(extra="forbid")

    total: int
    hosts: list[HostSummaryRow] = Field(default_factory=list)


class HostCreated(BaseModel):
    """Body of ``POST /hosts``: the new host and its agent token.

    The only response in the API that ever carries an agent token; it is
    returned exactly once and cannot be recovered — rotation is the only way to
    obtain another.
    """

    model_config = ConfigDict(extra="forbid")

    host: HostRead
    # repr=False keeps the plaintext token out of logs and tracebacks; it
    # changes neither validation nor serialisation, and the response still
    # carries the token because the caller has no other way to read it.
    agent_token: str = Field(repr=False)


class AgentTokenResponse(BaseModel):
    """Body of ``POST /hosts/{id}/token``: the rotated agent token, shown once.

    Rotation replaces the host's token digest, so the previous token stops being
    accepted at the next request; the new token is returned here and nowhere
    else, exactly as on creation (plan 0.4.2).
    """

    model_config = ConfigDict(extra="forbid")

    # Same repr exclusion as `HostCreated.agent_token`: the rotated token is the
    # same kind of credential and stays out of logs and tracebacks.
    agent_token: str = Field(repr=False)


class LogSourceCreate(BaseModel):
    """Body of ``POST /hosts/{id}/log-sources``: a file the host's agent may follow.

    ``path`` must be absolute and inside ``allowed_root`` (plan 0.7.2). The
    containment test is ``app.security.allowlist.validate_log_path``, which
    judges it on a path boundary and again on the resolved paths, so neither a
    shared prefix (``/var/log-evil`` for a root of ``/var/log``) nor a symlink
    leaving the root passes. The stored value is the path that function
    normalises, never the raw request text.

    This is the first gate. The source is pushed to the agent as a
    ``config.sync`` frame (plan 0.4.2), and the agent re-validates the path
    against its local ``allowed_roots`` before it opens anything.

    ``name`` is free text written verbatim into ``log_sources.name``, so it is
    held to the characters that PostgreSQL ``text`` column can hold
    (``app.schemas.common.validated_text``): a NUL byte the driver refuses — or a
    lone surrogate no UTF-8 encoding can carry — answers ``422`` naming ``name``
    instead of failing the ``INSERT`` as a ``500``.

    ``path`` and ``allowed_root`` are stored verbatim in
    ``log_sources.path`` / ``log_sources.allowed_root`` and rendered back in the
    dashboard and in the agent's ``config.sync`` frame, so they carry the same
    character rule: the allowlist judges the path's containment alone, and the
    control characters and unpaired surrogates it accepts would otherwise reach
    the stored value and the operator's screen.
    """

    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1, max_length=64)
    path: str
    allowed_root: str
    enabled: bool = True

    @field_validator("name")
    @classmethod
    def _check_name_text(cls, value: str) -> str:
        """Refuse a name carrying a control character or an unpaired surrogate."""
        return validated_text(value, _LOG_SOURCE_NAME_TEXT_RULE)

    @field_validator("path")
    @classmethod
    def _check_path_text(cls, value: str) -> str:
        """Refuse a path carrying a control character or an unpaired surrogate."""
        return validated_text(value, _LOG_PATH_TEXT_RULE)

    @field_validator("allowed_root")
    @classmethod
    def _check_allowed_root_text(cls, value: str) -> str:
        """Refuse a root carrying a control character or an unpaired surrogate."""
        return validated_text(value, _ALLOWED_ROOT_TEXT_RULE)

    @model_validator(mode="after")
    def _check_path(self) -> LogSourceCreate:
        if not self.allowed_root.startswith("/"):
            raise ValueError(_ALLOWED_ROOT_ABSOLUTE_RULE)
        if not self.path.startswith("/"):
            raise ValueError(_LOG_PATH_ABSOLUTE_RULE)
        self.path = _validate_log_path(self.path, self.allowed_root)
        return self


class LogSourceUpdate(BaseModel):
    """Body of ``PATCH /hosts/{id}/log-sources/{sid}``: enable, disable or repath.

    The request carries no ``allowed_root`` (plan 0.7.3), so this model can judge
    the path's shape alone: absolute, and no ``..`` segment once normalised. The
    handler keeps the source's stored ``allowed_root`` and re-validates the
    normalised path against it with the same allowlist function before it
    writes, so repointing a source cannot walk it out of the root the
    administrator granted.

    A replacement ``path`` is written verbatim into ``log_sources.path``, so it is
    held to the characters that column can hold (``app.schemas.common.validated_text``)
    as the create model holds its path: a control character or an unpaired surrogate
    answers ``422`` naming ``path`` instead of being stored and rendered back.
    """

    model_config = ConfigDict(extra="forbid")

    enabled: bool | None = None
    path: str | None = None

    @field_validator("path")
    @classmethod
    def _check_path_text(cls, value: str | None) -> str | None:
        """Refuse a replacement path carrying a control character or an unpaired surrogate."""
        if value is None:
            return value
        return validated_text(value, _LOG_PATH_TEXT_RULE)

    @model_validator(mode="after")
    def _check_path(self) -> LogSourceUpdate:
        if self.path is None:
            return self
        if not self.path.startswith("/"):
            raise ValueError(_LOG_PATH_ABSOLUTE_RULE)
        # The stored root is not in the request, so containment stays the
        # handler's check. The shape rules still run through the allowlist, with
        # "/" as the root — every absolute path lies inside it — which keeps one
        # implementation of absolute, no-'..' and no-NUL and normalises the path.
        self.path = _validate_log_path(self.path, "/")
        return self


class LogSourceRead(BaseModel):
    """One configured log source as the log-source endpoints return it.

    ``allowed_root`` is the ``log_sources.allowed_root`` column the agent
    re-checks before opening ``path``, echoed so the dashboard's edit form can
    show the root a source is confined to.

    ``last_seen_size`` has no database column: the handler fills it from the
    size the agent reported for the source in its latest inventory, and it is
    ``None`` for a host that has not reported since the source was configured.

    ``rejection_reason`` is the agent's refusal text when the host's last
    ``config.sync`` push refused this source — its path lies outside the roots the
    host's local ``agent.yaml`` grants — and ``None`` when the agent refused
    nothing. It is what distinguishes a refused source from one that has simply not
    been read yet, because both render ``last_seen_size`` as ``null``.
    """

    model_config = ConfigDict(extra="forbid", from_attributes=True)

    id: int
    name: str
    path: str
    allowed_root: str
    enabled: bool
    last_seen_size: int | None = None
    rejection_reason: str | None = None


class LogSourceResponse(BaseModel):
    """Response of ``POST /hosts/{id}/log-sources`` and
    ``PATCH /hosts/{id}/log-sources/{sid}``: the affected source under ``source``.

    Plan 0.7.3 publishes both mutations as ``{source}`` — the wrapper its other
    single-object responses use — and the dashboard client reads ``body.source``,
    so the source is nested under that key instead of returned flat. The wrapper
    adds no field: ``source`` is the same :class:`LogSourceRead` the list route
    returns, so ``last_seen_size`` reaches the wire exactly as it does there.
    """

    model_config = ConfigDict(extra="forbid")

    source: LogSourceRead


# The kind of an administrator-defined health check (``service_checks.kind``,
# plan 0.7.2): a TCP connect, an HTTP GET or the presence of a process.
ServiceCheckKind = Literal["tcp", "http", "process"]


class ServiceCheckCreate(BaseModel):
    """Body of ``POST /hosts/{id}/service-checks``: one administrator-defined check.

    The kind fixes which of the remaining members are meaningful, so the
    cross-field rules of plan 0.7.2's contract are enforced together: a ``tcp``
    check needs a ``port`` and takes no ``path``; an ``http`` check takes an
    optional ``path`` (which must start with ``/``) and an optional ``port``,
    defaulting to the scheme's when absent; a ``process`` check names a process
    and takes neither a ``port`` nor a ``path``.

    These objects are pushed to the agent as a ``config.sync`` frame (plan
    0.4.2) and the agent re-validates them before probing. Every member is a
    bounded value — a port range, a length, a path shape with no whitespace or
    control character — and never a command line, so a check can only ever ask
    the agent to open a socket or an HTTP request to a name it was given.
    """

    model_config = ConfigDict(extra="forbid")

    kind: ServiceCheckKind
    target: str = Field(min_length=1, max_length=255)
    port: int | None = Field(default=None, ge=1, le=65535)
    path: str | None = Field(default=None, max_length=_MAX_CHECK_PATH_LENGTH)
    interval_seconds: int = Field(default=60, ge=10, le=3600)

    @field_validator("target")
    @classmethod
    def _check_target(cls, value: str) -> str:
        if _FORBIDDEN_TARGET_RE.search(value):
            raise ValueError(_TARGET_RULE)
        return value

    @model_validator(mode="after")
    def _check_kind_members(self) -> ServiceCheckCreate:
        if self.kind == "tcp":
            if self.port is None:
                raise ValueError(_TCP_PORT_RULE)
            if self.path is not None:
                raise ValueError(_TCP_PATH_RULE)
        elif self.kind == "http":
            if self.path is not None and not _HTTP_PATH_RE.fullmatch(self.path):
                raise ValueError(_HTTP_PATH_RULE)
        else:
            if self.port is not None:
                raise ValueError(_PROCESS_PORT_RULE)
            if self.path is not None:
                raise ValueError(_PROCESS_PATH_RULE)
        return self


class ServiceCheckUpdate(BaseModel):
    """Body of ``PATCH /hosts/{id}/service-checks/{cid}``: a partial edit of one check.

    Every member is optional, and a ``null`` member is told apart from an absent
    one by ``model_dump(exclude_unset=True)``: ``{"port": null}`` clears a
    nullable column while a body that does not mention ``port`` leaves it alone.
    The cross-field rules cannot be judged here, because a partial body names
    only the members it changes — the handler merges the request onto the stored
    row and re-validates the result through :class:`ServiceCheckCreate` before
    it writes, so a check can never end up ``tcp`` without a port.
    """

    model_config = ConfigDict(extra="forbid")

    kind: ServiceCheckKind | None = None
    target: str | None = Field(default=None, min_length=1, max_length=255)
    port: int | None = Field(default=None, ge=1, le=65535)
    path: str | None = Field(default=None, max_length=_MAX_CHECK_PATH_LENGTH)
    interval_seconds: int | None = Field(default=None, ge=10, le=3600)

    @field_validator("target")
    @classmethod
    def _check_target(cls, value: str | None) -> str | None:
        if value is not None and _FORBIDDEN_TARGET_RE.search(value):
            raise ValueError(_TARGET_RULE)
        return value

    @field_validator("path")
    @classmethod
    def _check_path(cls, value: str | None) -> str | None:
        if value is not None and not _HTTP_PATH_RE.fullmatch(value):
            raise ValueError(_HTTP_PATH_RULE)
        return value


class ServiceCheckRead(BaseModel):
    """One administrator-defined check as the service-check endpoints return it.

    The stored row maps one-for-one onto these members: ``kind`` is one of the
    three check kinds, ``port`` and ``path`` are nullable because a ``process``
    check has neither and an ``http`` check may name no port. The agent
    re-validates the same object when the check is pushed to it in a
    ``config.sync`` frame (plan 0.4.2).
    """

    model_config = ConfigDict(extra="forbid", from_attributes=True)

    id: int
    kind: ServiceCheckKind
    target: str
    port: int | None = None
    path: str | None = None
    interval_seconds: int


class ServiceCheckResponse(BaseModel):
    """Response of ``POST /hosts/{id}/service-checks`` and
    ``PATCH /hosts/{id}/service-checks/{cid}``: the affected check under ``check``.

    Plan 0.7.3 publishes both mutations as ``{check}`` — the wrapper its other
    single-object responses use — and the dashboard client reads ``body.check``,
    so the check is nested under that key instead of returned flat. The wrapper
    adds no field: ``check`` is the same :class:`ServiceCheckRead` the list route
    returns.
    """

    model_config = ConfigDict(extra="forbid")

    check: ServiceCheckRead
