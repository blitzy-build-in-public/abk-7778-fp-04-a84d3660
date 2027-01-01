"""Alert-rule, per-host override, alert-instance and operator-action contracts.

These models are the whole body surface of the alert endpoints of plan 0.7.3:
``POST /alert-rules`` takes :class:`AlertRuleCreate`, ``PATCH /alert-rules/{id}``
takes :class:`AlertRuleUpdate`, both answer :class:`AlertRuleResponse`,
``PUT /alert-rules/{id}/overrides/{host_id}`` takes
:class:`AlertRuleOverridePut`, ``GET /alert-rules`` answers
:class:`AlertRuleWithOverrides`, ``GET /alerts`` answers :class:`AlertWithContext`,
and the three operator actions take :class:`AlertAckRequest`,
:class:`AlertResolveRequest` and :class:`AlertSilenceRequest`.

The rule semantics of plan 0.4.6 are enforced here rather than left to the
evaluator, so a rule the product cannot evaluate is refused at save time instead
of being stored and silently never firing:

* ``metric`` is one of the four rule types this control plane evaluates, and
  ``cpu.usage_total`` is the spelling of ``100 - usage_idle`` — derived at
  evaluation time and never stored as a series of its own (plan 0.7.2).
* ``comparison == "absent"`` is the presence check on ``process.present``: its
  ``target`` names the process or systemd unit, and it carries no numeric bound.
* ``channels`` containing ``email`` needs ``channel_config.recipients``, because
  a channel nobody can be addressed on never delivers.
* the threshold, the breach count and the repeat interval are bounded by
  ``app.security.allowlist`` — the one implementation of plan 0.7.2's bounds —
  never by a second copy of the numbers here.
* the free-text members written verbatim into PostgreSQL text columns — a rule's
  ``name``, ``target`` and ``unit``, the per-host override's ``target`` and the
  silence ``reason`` — are held to the characters those columns can hold
  (``app.schemas.common.validated_text``): a NUL byte PostgreSQL refuses — and a
  lone surrogate no UTF-8 encoding can carry — answers ``422`` naming the field
  instead of failing the INSERT or UPDATE as a ``500``, and the C0 controls other
  than TAB and ESC, and DEL, are refused with them because the stored value is
  rendered back in the rules table, the override editor and the alerts list,
  where a newline or a carriage return rewrites what the operator reads. TAB and
  ESC pass because the shared rule in ``app.schemas.common.validated_text`` is
  the one definition of the text the column may hold, and a log line's tab and
  ANSI escape are ordinary content.

No model in this module can carry a credential. :class:`ChannelConfig` holds
recipients only: the SMTP relay's endpoint and its credentials, and the Slack
endpoint URL, are process environment (plan 0.4.7) and are deliberately absent
from every request and response body. There is likewise no model for a
notification delivery (no endpoint lists one), none for a rule's internal breach
state (it belongs to ``app.services.alerting``), and none for escalation,
inhibition or grouping policy, which plan 0.9.2 places out of scope.

:class:`ChannelConfig` is also the request shape, and the addresses in it are
personal data that only the role able to edit a rule needs — the rules table
renders their number and nothing more. The read model therefore admits
:class:`ChannelConfigSummary`, which carries that count and no address, and
:func:`hide_recipients` restates a rule in it for a caller below ``admin``. Which
caller receives which shape is the router's decision; no model here reads a role.

``app.security.allowlist`` is imported **inside** the validator helpers below
rather than at module scope. It imports :class:`app.schemas.common.AppError`, so
a module-level import here would make ``app.schemas`` depend on ``app.security``
at import time and could close a cycle; the deferred import keeps this module
importable on its own — ``import app.schemas.alerts`` reads no environment and
builds no security primitive. A rejected value arrives as ``AppError``, whose
message names the rule that failed and never echoes the input; each helper
re-raises that message as a ``ValueError`` so FastAPI renders it as this API's
``validation_error`` instead of letting a service-layer exception escape a
request body.
"""

from __future__ import annotations

import math
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Annotated, Final, Literal, Self

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, field_validator, model_validator

from app.schemas.common import ULID, AppError, UtcDatetime, validate_email_address, validated_text
from app.schemas.hosts import HostRead

__all__ = [
    "AlertAckRequest",
    "AlertChannel",
    "AlertComparison",
    "AlertInstanceRead",
    "AlertInstanceResponse",
    "AlertMetric",
    "AlertRecipient",
    "AlertResolveRequest",
    "AlertRuleCreate",
    "AlertRuleMetric",
    "AlertRuleOverridePut",
    "AlertRuleOverrideRead",
    "AlertRuleOverrideResponse",
    "AlertRuleRead",
    "AlertRuleResponse",
    "AlertRuleUpdate",
    "AlertRuleWithOverrides",
    "AlertSeverity",
    "AlertSilenceRequest",
    "AlertState",
    "AlertWithContext",
    "ChannelConfig",
    "ChannelConfigSummary",
    "hide_recipients",
]

# The four rule types a client may name through ``POST /alert-rules`` and
# ``PATCH /alert-rules/{id}`` (plan 0.4.6), and the whole vocabulary an operator
# rule can hold. ``cpu.usage_total`` is ``100 - usage_idle``, derived at
# evaluation and never stored (plan 0.7.2), so a rule names it by this spelling
# and no sample carries it. A metric outside this set is not a rule this control
# plane can evaluate from a report, which is why the type is a Literal and not a
# string: the evaluator never has to guess what an unknown name means.
AlertMetric = Literal[
    "cpu.usage_total",
    "mem.used_percent",
    "disk.used_percent",
    "process.present",
]

# The whole vocabulary ``alert_rules.metric`` can hold as read back: the four
# operator rule metrics plus ``host.alive``, the liveness metric the liveness
# worker owns and opens the synthetic host_down alert under (plan 0.4.6). No
# request body may set it — :class:`AlertRuleCreate` and :class:`AlertRuleUpdate`
# stay typed :data:`AlertMetric` — and it is here so a stored host_down rule
# validates on the read path instead of turning ``GET /alert-rules`` and
# ``GET /alerts`` into a 500.
AlertRuleMetric = Literal[
    "cpu.usage_total",
    "mem.used_percent",
    "disk.used_percent",
    "process.present",
    "host.alive",
]

# How a rule compares what it observed: above a threshold, below one, or — only
# for ``process.present`` — that the watched process or systemd unit is gone.
AlertComparison = Literal["gt", "lt", "absent"]

# Rule severity, carried onto the instances a rule opens (plan 0.7.2). It selects
# the badge tone and the fleet banner; it does not change delivery.
AlertSeverity = Literal["warning", "critical"]

# The two notification channels a rule may deliver to (plan 0.4.6). The channels
# themselves are environment configuration; a rule names only which of them it
# uses, so no per-rule value can redraw a channel's endpoint.
AlertChannel = Literal["email", "slack"]

# The alert instance state machine (plan 0.4.6): ``pending`` while the breach
# count is still under the rule's ``consecutive_breaches``, then ``firing``,
# then ``acknowledged`` or ``resolved``. ``silenced_until`` is an orthogonal
# overlay on any of them — a silenced instance stays visible and sends nothing.
AlertState = Literal["pending", "firing", "acknowledged", "resolved"]

# A recipient address is validated with ``app.schemas.common.validate_email_address``
# rather than pydantic's ``EmailStr``: that function is the one definition of the
# reserved-domain waiver the rest of this package and ``app.settings`` use, and the
# local stack addresses its seeded administrator at ``admin@fleetview.local``. A
# rule that notifies that account has to be accepted and echoed back byte for
# byte, and a stored recipient on a reserved domain must not make
# :class:`AlertRuleRead` fail and turn ``GET /alert-rules`` into a 500. Malformed
# addresses are still refused, with the same wording every other address in this
# API is refused with.
AlertRecipient = Annotated[str, AfterValidator(validate_email_address)]

# Cross-field rule messages. Each names the field that has to change; none
# interpolates a value, because a target or a name can itself carry a
# credential-shaped string and the message reaches both the response and the log
# (the rule app.security.allowlist states).
_ABSENT_TARGET_RULE: Final[str] = "target is required when comparison is 'absent'"
_EMAIL_RECIPIENTS_RULE: Final[str] = (
    "channel_config.recipients is required when channels contains 'email'"
)
_DUPLICATE_CHANNEL_RULE: Final[str] = "channels must not contain duplicates"
_THRESHOLD_REQUIRED_RULE: Final[str] = "threshold is required when comparison is 'gt' or 'lt'"
_ABSENT_COMPARISON_METRIC_RULE: Final[str] = (
    "comparison 'absent' applies only to the process.present metric"
)
_PROCESS_PRESENT_COMPARISON_RULE: Final[str] = (
    "the process.present metric compares presence and takes comparison 'absent'"
)
_THRESHOLD_FLOOR_RULE: Final[str] = "threshold must be a finite number, zero or greater"
_SILENCE_UNTIL_RULE: Final[str] = "until must be in the future"
_SILENCE_REASON_RULE: Final[str] = "reason must not be blank"

# Free-text rule messages. Every free-text member of a request body here —
# ``alert_rules.name``, ``alert_rules.unit``, ``alert_rules.target``, the
# per-host ``alert_rule_overrides.target`` and the silence
# ``alert_instances.silence_reason`` — is written verbatim into a PostgreSQL text
# column, so each is held to the characters such a column can carry: a NUL byte
# the driver refuses outright — or a lone surrogate no UTF-8 encoding can hold —
# reached the database and failed the INSERT/UPDATE as an unhandled 500 instead
# of being refused at the boundary. The C0 controls other than TAB and ESC, and
# DEL, are refused with them, because the stored value is rendered back in the
# rules table, the override editor and the alerts list, where a newline or a
# carriage return rewrites what the operator reads; TAB and ESC pass through the
# shared rule in ``app.schemas.common.validated_text``. Fixed text, like every
# rule here: none interpolates the refused value, which reaches both the
# response body and the log.
_NAME_TEXT_RULE: Final[str] = "name must not contain control characters or unpaired surrogates"
_UNIT_TEXT_RULE: Final[str] = "unit must not contain control characters or unpaired surrogates"
_TARGET_TEXT_RULE: Final[str] = "target must not contain control characters or unpaired surrogates"
_REASON_TEXT_RULE: Final[str] = "reason must not contain control characters or unpaired surrogates"

# The patch members that correspond to a column which cannot hold NULL. A
# request that explicitly sends ``null`` for one of them is refused rather than
# passed on to fail on the update, which would surface as a 500; ``threshold``
# and ``channel_config`` are absent from this tuple because their columns are
# nullable and ``null`` is the value they are cleared with (plan 0.7.2).
_NOT_NULLABLE_IN_PATCH: Final[tuple[str, ...]] = (
    "name",
    "metric",
    "comparison",
    "unit",
    "target",
    "consecutive_breaches",
    "severity",
    "channels",
    "repeat_interval_seconds",
    "enabled",
)


def _validate_threshold(metric: str, value: float) -> float:
    """Return ``value`` as a legal threshold for ``metric``, else raise.

    ``app.security.allowlist`` applies the per-metric bound of plan 0.7.2 —
    percent metrics 0-100, byte, count and presence metrics zero or greater — and
    refuses a metric it has no bound for. ``app.security.allowlist`` is imported
    inside the body for the reason the module docstring gives.
    """
    from app.security.allowlist import validate_threshold

    try:
        return validate_threshold(metric, value)
    except AppError as error:
        raise ValueError(error.message) from error


def _validate_shared_threshold(value: float) -> float:
    """Bound a threshold whose metric is not known yet: finite, zero or greater.

    Plan 0.7.2 bounds a threshold by the unit of its metric, so the one floor
    every metric with a numeric threshold shares is zero. An override body and a
    patch that changes only the threshold name no metric, so this is all that can
    be judged here; the caller that knows the metric — the router, once it has
    merged the value with the rule being changed — applies the metric's own bound
    through :func:`_validate_threshold`.
    """
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(_THRESHOLD_FLOOR_RULE)
    threshold = float(value)
    if not math.isfinite(threshold) or threshold < 0.0:
        raise ValueError(_THRESHOLD_FLOOR_RULE)
    return threshold


def _validate_breach_count(value: int) -> int:
    """Return ``value`` when it is a legal ``consecutive_breaches`` count.

    The range and its refusal message are ``app.security.allowlist``'s, so the
    alert-rule editor, the override and the evaluator's window cannot disagree
    about what a legal count is (plan 0.7.2).
    """
    from app.security.allowlist import validate_breach_count

    try:
        return validate_breach_count(value)
    except AppError as error:
        raise ValueError(error.message) from error


def _validate_repeat_interval(value: int) -> int:
    """Return ``value`` when it is a legal ``repeat_interval_seconds``.

    The range and its refusal message are ``app.security.allowlist``'s (plan
    0.7.2), the same one the notification deduplication is bounded by.
    """
    from app.security.allowlist import validate_repeat_interval

    try:
        return validate_repeat_interval(value)
    except AppError as error:
        raise ValueError(error.message) from error


def _check_metric_comparison(metric: str | None, comparison: str | None) -> None:
    """Refuse a metric and comparison pair this control plane has no rule for.

    ``process.present`` is the presence metric and compares only ``absent``, and
    ``absent`` is defined only for it: every other metric is a number the
    evaluator compares against a threshold (plan 0.4.6). Either half may be
    ``None`` in a patch that supplies one of the two; the pair is then completed
    by the stored rule and judged by the router once it has merged.
    """
    if comparison == "absent" and metric is not None and metric != "process.present":
        raise ValueError(_ABSENT_COMPARISON_METRIC_RULE)
    if metric == "process.present" and comparison is not None and comparison != "absent":
        raise ValueError(_PROCESS_PRESENT_COMPARISON_RULE)


def _check_channel_set(channels: Sequence[str]) -> None:
    """Refuse a repeated channel: each channel notifies once per rule.

    ``channels`` is stored as a text array (plan 0.7.2), which would keep a
    repeat happily and leave the dispatcher to send the same message twice.
    """
    seen: set[str] = set()
    for channel in channels:
        if channel in seen:
            raise ValueError(_DUPLICATE_CHANNEL_RULE)
        seen.add(channel)


def _require_email_recipients(channels: Sequence[str], config: ChannelConfig | None) -> None:
    """Refuse the email channel when no recipient is configured for it.

    An email rule with an empty recipient list is a rule that fires, pages
    nobody and looks healthy in the rules table, so it is refused here at save
    time (plan 0.7.3). A Slack-only rule needs no ``channel_config`` at all.
    """
    if "email" not in channels:
        return
    if config is None or not config.recipients:
        raise ValueError(_EMAIL_RECIPIENTS_RULE)


class ChannelConfig(BaseModel):
    """The email recipients one rule notifies.

    This is the only notification-endpoint configuration stored in the database
    (``alert_rules.channel_config``, plan 0.7.2). The SMTP relay's host, port and
    credentials and the Slack endpoint URL are process environment (plan 0.4.7)
    and are deliberately absent here: a rule names who is told, never how the
    message is sent, so nothing this model holds can carry a credential or be
    replayed as an outbound request on its own.

    The model is closed, so a body that also carries an SMTP host, a sender or an
    endpoint URL is a validation error rather than a silently dropped field: an
    operator who pasted one in has to learn that the endpoint is configured for
    the channel, not per rule.
    """

    model_config = ConfigDict(extra="forbid")

    recipients: list[AlertRecipient] = Field(default_factory=list)


class ChannelConfigSummary(BaseModel):
    """The rule's channel configuration as a caller below ``admin`` receives it.

    ``channel_config.recipients`` is a distribution list of personal email
    addresses, and only the role that can create or edit a rule — an admin —
    needs the addresses themselves. The rules table renders the number of
    recipients and names no address (plan 0.4.7), so a viewer or an operator is
    answered a count: this model is the whole of what such a caller receives for
    ``channel_config``, which is why it declares no field that could hold an
    address.

    It is closed for the same reason :class:`ChannelConfig` is: an object carrying
    anything else is a validation error, never a field silently dropped. It is an
    answer shape only — ``POST`` and ``PATCH`` bodies take
    :class:`ChannelConfig` — and ``recipient_count`` is ``ge=0`` because a rule
    with no recipient has a count of zero, never a negative one.
    """

    model_config = ConfigDict(extra="forbid")

    recipient_count: int = Field(ge=0)


class AlertRuleCreate(BaseModel):
    """Body of ``POST /alert-rules``: an administrator defines one threshold rule.

    The defaults are plan 0.4.6's: two consecutive breaches (about 60 s of
    sustained breach at the 30 s report cadence), severity ``critical``, the
    percent unit, a repeat interval of an hour and the rule enabled. ``target`` is
    ``''`` for the host-level CPU and memory rules, and the process name or
    systemd unit for an ``absent`` rule, where a blank target is refused because
    a presence check with nothing to look for could never be evaluated.

    ``threshold`` is optional because an ``absent`` rule has no numeric bound —
    the column is nullable for that comparison alone (plan 0.7.2) — and required
    for ``gt`` and ``lt``, where a missing bound would compare every sample
    against nothing. When one is supplied it is validated against the metric's
    unit by ``app.security.allowlist.validate_threshold`` whatever the
    comparison, so a number no sample of that metric could take is still refused.
    """

    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1, max_length=128)
    metric: AlertMetric
    comparison: AlertComparison
    threshold: float | None = None
    unit: str = Field(default="%", max_length=16)
    target: str = Field(default="", max_length=255)
    consecutive_breaches: int = 2
    severity: AlertSeverity = "critical"
    channels: list[AlertChannel] = Field(default_factory=list)
    channel_config: ChannelConfig | None = None
    repeat_interval_seconds: int = 3600
    enabled: bool = True

    @field_validator("name")
    @classmethod
    def _check_name_text(cls, value: str) -> str:
        """Refuse a name carrying a control character or an unpaired surrogate."""
        return validated_text(value, _NAME_TEXT_RULE)

    @field_validator("unit")
    @classmethod
    def _check_unit_text(cls, value: str) -> str:
        """Refuse a unit carrying a control character or an unpaired surrogate."""
        return validated_text(value, _UNIT_TEXT_RULE)

    @field_validator("target")
    @classmethod
    def _check_target_text(cls, value: str) -> str:
        """Refuse a target carrying a control character or an unpaired surrogate."""
        return validated_text(value, _TARGET_TEXT_RULE)

    @model_validator(mode="after")
    def _check_rule_semantics(self) -> Self:
        """Enforce the cross-field rules of plan 0.4.6 and 0.7.3 on a new rule.

        Every check names the field it is about. The bounds themselves are
        delegated to ``app.security.allowlist`` (inside the helpers above), so a
        change to a bound reaches the evaluator's window, the editor and the
        override together.
        """
        _check_metric_comparison(self.metric, self.comparison)
        if self.comparison == "absent" and not self.target.strip():
            raise ValueError(_ABSENT_TARGET_RULE)
        if self.threshold is None:
            if self.comparison != "absent":
                raise ValueError(_THRESHOLD_REQUIRED_RULE)
        else:
            _validate_threshold(self.metric, self.threshold)
        _check_channel_set(self.channels)
        _require_email_recipients(self.channels, self.channel_config)
        _validate_breach_count(self.consecutive_breaches)
        _validate_repeat_interval(self.repeat_interval_seconds)
        return self


class AlertRuleUpdate(BaseModel):
    """Body of ``PATCH /alert-rules/{id}``: a partial edit of one rule.

    An omitted member leaves its column alone, and an explicit ``null`` clears
    the two members whose columns are nullable (``threshold`` for an ``absent``
    rule, ``channel_config`` for a rule that no longer uses email). A ``null``
    for any of the ten members whose column cannot hold one is refused here with
    the field's name, rather than reaching the update and failing there.

    **Where the cross-field rules land.** This model sees only the fields the
    patch supplies, so it can judge a rule whose two halves are both in the patch
    and nothing more. The update path (:func:`app.services.alerting.update_rule`)
    merges the patch onto the stored rule first and validates the merged rule
    through the checks :class:`AlertRuleCreate` enforces, which is where a patch
    that sets ``comparison = "absent"`` without a target, or
    ``channels = ["email"]`` without recipients, is rejected. What is
    checked here is what the patch decides by itself: no repeated channel, a
    supplied channel set that still addresses email when it also supplies the
    channel configuration, a supplied metric and comparison that belong together,
    and every supplied number inside its bound.
    """

    model_config = ConfigDict(extra="forbid")

    name: str | None = Field(default=None, min_length=1, max_length=128)
    metric: AlertMetric | None = None
    comparison: AlertComparison | None = None
    threshold: float | None = None
    unit: str | None = Field(default=None, max_length=16)
    target: str | None = Field(default=None, max_length=255)
    consecutive_breaches: int | None = None
    severity: AlertSeverity | None = None
    channels: list[AlertChannel] | None = None
    channel_config: ChannelConfig | None = None
    repeat_interval_seconds: int | None = None
    enabled: bool | None = None

    @field_validator("name")
    @classmethod
    def _check_name_text(cls, value: str | None) -> str | None:
        """Refuse a name carrying a control character or an unpaired surrogate.

        An explicit ``null`` is left to :meth:`_check_supplied_fields`, which
        refuses it with the field's own "may not be null" rule.
        """
        if value is None:
            return None
        return validated_text(value, _NAME_TEXT_RULE)

    @field_validator("unit")
    @classmethod
    def _check_unit_text(cls, value: str | None) -> str | None:
        """Refuse a unit carrying a control character or an unpaired surrogate.

        An explicit ``null`` is left to :meth:`_check_supplied_fields`, which
        refuses it with the field's own "may not be null" rule.
        """
        if value is None:
            return None
        return validated_text(value, _UNIT_TEXT_RULE)

    @field_validator("target")
    @classmethod
    def _check_target_text(cls, value: str | None) -> str | None:
        """Refuse a target carrying a control character or an unpaired surrogate.

        An explicit ``null`` is left to :meth:`_check_supplied_fields`, which
        refuses it with the field's own "may not be null" rule.
        """
        if value is None:
            return None
        return validated_text(value, _TARGET_TEXT_RULE)

    @model_validator(mode="after")
    def _check_supplied_fields(self) -> Self:
        """Check the members this patch supplies, and only those."""
        supplied = self.model_fields_set
        for field in _NOT_NULLABLE_IN_PATCH:
            if field in supplied and getattr(self, field) is None:
                raise ValueError(f"{field} may not be null; omit it to leave the value unchanged")

        if self.channels is not None:
            _check_channel_set(self.channels)
            if "channel_config" in supplied:
                _require_email_recipients(self.channels, self.channel_config)

        _check_metric_comparison(self.metric, self.comparison)
        if self.comparison == "absent" and "target" in supplied and not (self.target or "").strip():
            raise ValueError(_ABSENT_TARGET_RULE)

        if "threshold" in supplied:
            if self.threshold is None:
                if self.comparison is not None and self.comparison != "absent":
                    raise ValueError(_THRESHOLD_REQUIRED_RULE)
            elif self.metric is not None:
                _validate_threshold(self.metric, self.threshold)
            else:
                _validate_shared_threshold(self.threshold)

        if self.consecutive_breaches is not None:
            _validate_breach_count(self.consecutive_breaches)
        if self.repeat_interval_seconds is not None:
            _validate_repeat_interval(self.repeat_interval_seconds)
        return self


class AlertRuleRead(BaseModel):
    """One alert rule as ``GET /alert-rules`` and the ``rule`` member of
    ``GET /alerts`` return it.

    ``from_attributes=True`` lets ``AlertRuleRead.model_validate(rule_row)`` read
    an ``alert_rules`` row directly. The members are the entity's columns and
    nothing else: the table has no ``created_at``, so this contract has none
    either, and a member the table does not hold would be a field that could only
    ever be null.

    ``threshold`` is nullable because an ``absent`` rule compares presence and
    stores no number (plan 0.7.2); for every other comparison the column's CHECK
    requires one. ``channel_config`` is returned because the operator edits it,
    so it is either the stored :class:`ChannelConfig` or the
    :class:`ChannelConfigSummary` that :func:`hide_recipients` restates it as for
    a caller below ``admin``; a credential can reach it through neither, because
    neither model declares a field that could hold one.

    ``metric`` is typed :data:`AlertRuleMetric` rather than :data:`AlertMetric`,
    so the system-owned ``host.alive`` rule behind the synthetic host-down alert
    (plan 0.4.6) is read back whole; no request body can create or set it.
    """

    model_config = ConfigDict(extra="forbid", from_attributes=True)

    id: int
    name: str
    metric: AlertRuleMetric
    comparison: AlertComparison
    threshold: float | None = None
    unit: str
    target: str
    consecutive_breaches: int
    severity: AlertSeverity
    channels: list[AlertChannel]
    channel_config: ChannelConfig | ChannelConfigSummary | None = None
    repeat_interval_seconds: int
    enabled: bool


def hide_recipients(rule: AlertRuleRead) -> AlertRuleRead:
    """Return ``rule`` with its recipient addresses restated as their count.

    This is the read-side half of the field's protection: a caller below
    ``admin`` needs to know how many addresses a rule notifies, never who they
    are, and the addresses are personal data only the role that edits a rule is
    entitled to read. A rule carrying a :class:`ChannelConfig` comes back with a
    :class:`ChannelConfigSummary` of the same list's length, so nothing about the
    rule's identity, condition or channels changes and the rules table still
    counts its recipients.

    A rule whose ``channel_config`` is already ``None`` — or already a summary —
    is returned unchanged, which makes the function safe to apply twice and
    keeps a rule with no channel configuration answering ``null`` for every role.
    """
    config = rule.channel_config
    if not isinstance(config, ChannelConfig):
        return rule
    summary = ChannelConfigSummary(recipient_count=len(config.recipients))
    return rule.model_copy(update={"channel_config": summary})


class AlertRuleResponse(BaseModel):
    """Response of ``POST /alert-rules`` and ``PATCH /alert-rules/{id}``: the rule under ``rule``.

    Plan 0.7.3 publishes both mutations as ``{rule}`` — the wrapper its other
    single-object responses use — and the dashboard client reads ``body.rule``, so
    the affected rule is nested under that key instead of returned flat. The
    wrapper adds no field and validates nothing of its own: ``rule`` is the same
    :class:`AlertRuleRead` the ``GET /alert-rules`` rows carry. Both routes are
    admin-only, so the rule is always answered whole and its ``channel_config``
    is the stored :class:`ChannelConfig` — the addresses the editor has just
    written — and no credential has a path into the response through either.
    """

    model_config = ConfigDict(extra="forbid")

    rule: AlertRuleRead


class AlertRuleOverridePut(BaseModel):
    """Body of ``PUT /alert-rules/{id}/overrides/{host_id}``.

    An override replaces only what it sets: ``null`` for ``threshold`` or
    ``consecutive_breaches`` means "inherit the global rule", and ``null`` for
    ``enabled`` means "not overridden" — which is why every member's absent value
    is the same ``None`` the dashboard type uses for it and the handler writes
    the columns it received with ``model_dump(exclude_unset=True)``.

    ``threshold`` is bounded here only by the floor every metric with a numeric
    threshold shares (zero, per plan 0.7.2). The body names no metric, so the
    metric's own bound is applied by the router, which merges the value with the
    rule being overridden and validates it with that rule's metric.
    """

    model_config = ConfigDict(extra="forbid")

    threshold: float | None = None
    consecutive_breaches: int | None = None
    target: str | None = Field(default=None, max_length=255)
    enabled: bool | None = None

    @field_validator("threshold")
    @classmethod
    def _check_threshold(cls, value: float | None) -> float | None:
        if value is None:
            return None
        return _validate_shared_threshold(value)

    @field_validator("consecutive_breaches")
    @classmethod
    def _check_consecutive_breaches(cls, value: int | None) -> int | None:
        if value is None:
            return None
        return _validate_breach_count(value)

    @field_validator("target")
    @classmethod
    def _check_target_text(cls, value: str | None) -> str | None:
        """Refuse an override target carrying a control character or an unpaired surrogate.

        ``target`` is optional on an override — ``null`` means the host inherits
        the rule's own target — so an absent value passes through untouched.
        """
        if value is None:
            return None
        return validated_text(value, _TARGET_TEXT_RULE)


class AlertRuleOverrideRead(BaseModel):
    """One per-host override, as ``GET /alert-rules`` returns each of them.

    Validated straight from an ``alert_rule_overrides`` row; a ``null`` member is
    the row's own way of saying "this host inherits the rule's value".
    """

    model_config = ConfigDict(extra="forbid", from_attributes=True)

    rule_id: int
    host_id: ULID
    threshold: float | None = None
    consecutive_breaches: int | None = None
    target: str | None = None
    enabled: bool | None = None


class AlertRuleOverrideResponse(BaseModel):
    """Response of ``PUT /alert-rules/{id}/overrides/{host_id}``: the override under ``override``.

    Plan 0.7.3 publishes the override write as ``{override}`` — the same
    single-object wrapper every other write of this API answers with — and the
    dashboard client reads ``body.override``, so the affected row travels nested
    under that key instead of flat. The wrapper adds no field and validates
    nothing of its own: ``override`` is the same :class:`AlertRuleOverrideRead`
    the ``GET /alert-rules`` rows carry, whose only members are the four
    override columns, so no credential can reach a response through it.
    """

    model_config = ConfigDict(extra="forbid")

    override: AlertRuleOverrideRead


class AlertRuleWithOverrides(BaseModel):
    """Element type of ``GET /alert-rules``: a rule and its per-host overrides.

    The overrides travel with the rule because the editor shows one effective
    threshold per host, and a second request per row would be one round trip per
    host on every load of the rules screen.
    """

    model_config = ConfigDict(extra="forbid")

    rule: AlertRuleRead
    overrides: list[AlertRuleOverrideRead] = Field(default_factory=list)


class AlertInstanceRead(BaseModel):
    """One alert instance, validated straight from an ``alert_instances`` row.

    ``target`` completes the instance's identity with ``host_id`` and ``rule_id``:
    the mount path for a disk rule, the process name or systemd unit for an
    ``absent`` rule, ``''`` for the host-level CPU and memory rules (plan 0.4.6).
    At most one non-resolved instance exists per ``(host_id, rule_id, target)``,
    which is what makes a repeated breach update one instance instead of opening
    another.

    ``silenced_until`` and ``silence_reason`` are an orthogonal overlay on the
    state machine: a silenced instance is still listed, still counts as open and
    still counts in the SLA report, and only stops sending notifications until
    the recorded time passes.

    ``value`` is not a column of this table. The service fills it from
    ``alert_rule_state.last_value`` — the sample that mattered, the breaching
    value while the alert is open — and it is ``None`` when the instance was
    resolved and the state row has moved on to a later evaluation, because a
    number copied from a row that has since changed would be a stale reading
    presented as this instance's.

    ``breach_count`` is not a column of this table either. The service fills it
    from ``alert_rule_state.breach_count`` — the count of consecutive breaching
    evaluations the evaluator has recorded for this instance's triple while the
    instance is open (plan 0.4.6) — and it is ``None`` when the instance is
    resolved, because the recovery that closed it reset the count to 0, and when
    no state row exists for the triple, because no count was ever recorded for
    it.
    """

    model_config = ConfigDict(extra="forbid", from_attributes=True)

    id: int
    host_id: ULID
    rule_id: int
    target: str
    state: AlertState
    severity: AlertSeverity
    started_at: UtcDatetime
    acknowledged_at: UtcDatetime | None = None
    acknowledged_by: int | None = None
    resolved_at: UtcDatetime | None = None
    silenced_until: UtcDatetime | None = None
    silence_reason: str | None = None
    value: float | None = None
    breach_count: int | None = None


class AlertInstanceResponse(BaseModel):
    """Response of the three ``POST /alerts/{id}`` actions: the instance under ``instance``.

    Plan 0.7.3 names ``{instance}`` as the answer of all three operator actions
    and the dashboard client reads ``body.instance``, so the instance after the
    transition is nested under that key rather than returned flat. The three
    actions accept and answer the same shape — the silence request's own body is
    the only difference — so one client form handles them all. The wrapper adds
    no field: ``instance`` is the same :class:`AlertInstanceRead` the
    ``GET /alerts`` rows carry, with the acting user recorded as
    ``acknowledged_by`` and no credential of any kind among its members.
    """

    model_config = ConfigDict(extra="forbid")

    instance: AlertInstanceRead


class AlertWithContext(BaseModel):
    """One row of ``GET /alerts``: the instance with its rule and its host.

    ``host`` is a :class:`app.schemas.hosts.HostRead` so the alert banner can show
    the host's name and status without a second request, and ``rule`` makes the
    rule's name, severity and threshold readable on the same row. The alert
    screen renders this shape directly, so no client has to join three responses
    to say which host is in trouble.
    """

    model_config = ConfigDict(extra="forbid")

    instance: AlertInstanceRead
    rule: AlertRuleRead
    host: HostRead


class AlertAckRequest(BaseModel):
    """Body of ``POST /alerts/{id}/ack``: an optional note on the acknowledgement.

    ``note`` is bounded so a pasted log does not become the event's text; the
    transition itself is recorded in ``alert_events`` with the acting user and
    its time, which is what the incident timeline shows.
    """

    model_config = ConfigDict(extra="forbid")

    note: str | None = Field(default=None, max_length=1000)


class AlertResolveRequest(BaseModel):
    """Body of ``POST /alerts/{id}/resolve``: an optional note on closing it.

    Deliberately the same shape as :class:`AlertAckRequest`, so the two actions
    accept and return the same fields and the dashboard sends one form for both.
    """

    model_config = ConfigDict(extra="forbid")

    note: str | None = Field(default=None, max_length=1000)


class AlertSilenceRequest(BaseModel):
    """Body of ``POST /alerts/{id}/silence``: suppress delivery until a time.

    ``until`` must be in the future and ``reason`` must not be blank. The check
    here compares against the process clock, because a pydantic validator has no
    injectable one; the service re-checks with its own clock at the moment it
    writes, which is the check that decides, and rejects an expiry that has passed
    in the meantime the same way.

    Silencing is an overlay on the instance, never a resolution: a silenced
    instance stays visible, keeps its state and keeps counting in the SLA report
    (plan 0.4.6, 0.10.2), and only stops sending notifications until ``until``.
    """

    model_config = ConfigDict(extra="forbid")

    until: UtcDatetime
    reason: str = Field(min_length=1, max_length=500)

    @field_validator("until")
    @classmethod
    def _check_until(cls, value: datetime) -> datetime:
        if value <= datetime.now(tz=UTC):
            raise ValueError(_SILENCE_UNTIL_RULE)
        return value

    @field_validator("reason")
    @classmethod
    def _check_reason(cls, value: str) -> str:
        validated_text(value, _REASON_TEXT_RULE)
        if not value.strip():
            raise ValueError(_SILENCE_REASON_RULE)
        return value
