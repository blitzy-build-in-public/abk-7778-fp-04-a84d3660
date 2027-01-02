"""The alert-rule, per-host override and alert-instance endpoints (plan 0.7.3).

Eight routes make the threshold-alerting feature of plan 0.4.6 usable by an
operator, and every one of them is a thin shell over ``app.services.alerting``:

* **Rules.** ``GET /api/v1/alert-rules`` lists every rule with its per-host
  overrides, ``POST /api/v1/alert-rules`` creates one and
  ``PATCH /api/v1/alert-rules/{id}`` edits it. All three are role-gated on
  ``app.api.deps``: a viewer reads, an administrator writes.
* **Overrides.** ``PUT /api/v1/alert-rules/{id}/overrides/{host_id}`` sets one
  host's replacement of a rule's threshold, breach count, target or enablement.
* **Instances and operator actions.** ``GET /api/v1/alerts`` lists instances with
  their rule and their host, and ``POST /api/v1/alerts/{id}/ack``, ``/resolve``
  and ``/silence`` are the three operator actions. The reads need ``viewer``, the
  actions need ``operator``.

Where the work lives
--------------------
Breach counting, the ``pending`` → ``firing`` → ``acknowledged`` → ``resolved``
state machine, the ``alert_events`` rows, the notification enqueue and the
realtime publish all belong to ``app.services.alerting``, which is the single
place a threshold decision is made (plan 0.7.1). Nothing here evaluates a rule,
writes an alert row, publishes to the hub or assembles a notification. The
service flushes; **this router commits** each write at the boundary its handler
chooses, which is also what releases a queued notification's ``after_commit``
hand-off (plan 0.4.6).

Two validations are the router's because only the request knows the whole of
what they need, and each names the field it refuses (plan 0.7.2):

* **A merged rule on ``PATCH``.** ``app.schemas.alerts.AlertRuleUpdate`` sees only
  the members the patch supplies, so the cross-field rules — an ``absent`` rule
  needs a target, the ``email`` channel needs recipients, a numeric comparison
  needs a threshold bounded by its metric's unit — are judged on the merged rule
  by ``app.services.alerting.update_rule``, which raises ``422`` with the field
  name in ``details["fields"]``, the shape ``app.main`` renders for a rejected
  body.
* **An override's threshold.** The override body names no metric, so only the
  router can apply the rule's own bound: before the override is written the
  rule's ``metric`` is read and ``app.security.allowlist.validate_threshold``
  bounds the supplied number against it. A refusal is ``422`` with the field's
  message under ``details["fields"]["threshold"]``, and nothing the caller sent
  is echoed back.

Reading ``GET /api/v1/alerts``
------------------------------
* ``state`` is one of the four machine states; a value outside them is refused
  ``422`` rather than silently matching nothing.
* ``host_id`` is an exact match passed through as given: an id no host has
  answers ``200`` with an empty list, exactly as the services list does, because
  a host that never alerted is a valid answer.
* ``from`` and ``to`` bound the window. With **neither** supplied the handler
  applies no window at all, so the alerts page sees every retained instance —
  the six-hour default of ``app.influx.queries.parse_window`` belongs to the
  chart reads, not to an alert history. With at least one supplied, the pair is
  resolved by ``parse_window`` itself, which owns the ISO-8601 and relative
  look-back parsing, the UTC reading, and the ``422 invalid_range`` refusal for a
  window that is inverted, unparseable or wider than the store retains.
* A blank or whitespace-only filter is read as absent: ``?state=`` is what an
  HTML form emits for a field left unset, and answering it with an empty list
  would tell an operator the fleet has no alerts when the query named none.

Errors are the uniform :class:`app.schemas.common.AppError` envelope and nothing
else: ``404 not_found`` for an id that names no rule, host or alert, ``409
conflict`` for a duplicate rule name and for an action on an instance already
resolved, and ``422`` for a refused filter, a path id outside the signed 64-bit
range the id columns hold, a body or a merged rule. Service errors pass through
unchanged; no handler catches one to rewrite it. The one thing a handler does
catch is the unique-index violation a concurrent duplicate-name write raises at
its commit — the path a name collides on when two requests pass the service's
pre-check together — which becomes the same ``409`` the pre-check answers with,
as ``app.api.routes_users`` and ``app.api.routes_hosts`` do for their own unique
columns. No response carries a credential: ``channel_config`` holds email
recipients only, and the SMTP relay and the Slack webhook URL are process
configuration that no model here can carry (plan 0.4.7).

What a caller is told about recipients
--------------------------------------
The two rule reads answer every role from ``viewer`` up, and the addresses in
``channel_config.recipients`` are personal data only the role that can edit a
rule needs — the rules table renders their number and names no address. So the
answers are shaped by the caller ``ViewerDep`` resolved: an admin receives each
rule's ``channel_config`` whole, because the editor it opens edits the list, and
a caller below admin receives it as an
:class:`app.schemas.alerts.ChannelConfigSummary` — a recipient count — on both
``GET /api/v1/alert-rules`` and the ``rule`` of every row of ``GET /api/v1/alerts``.
A rule with no channel configuration answers ``null`` for every role, and the
admin-only ``POST``/``PATCH`` answers keep the whole list. This shapes an answer
and is not a role gate: which roles may call a route is still decided in
``app.api.deps`` alone.

No user rules govern this file (plan 0.12 records that none were provided).
"""

from __future__ import annotations

import logging
from datetime import datetime
from typing import Annotated, Any, Final, get_args

from fastapi import APIRouter, Path, Query
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import AdminDep, OperatorDep, SessionDep, ViewerDep, role_satisfies
from app.db.models import AlertRule, User
from app.influx.queries import parse_window
from app.schemas.alerts import (
    AlertAckRequest,
    AlertInstanceResponse,
    AlertResolveRequest,
    AlertRuleCreate,
    AlertRuleOverridePut,
    AlertRuleOverrideResponse,
    AlertRuleRead,
    AlertRuleResponse,
    AlertRuleUpdate,
    AlertRuleWithOverrides,
    AlertSilenceRequest,
    AlertState,
    AlertWithContext,
    hide_recipients,
)
from app.schemas.common import AppError, ErrorCode, ErrorEnvelope
from app.security.allowlist import validate_threshold
from app.services import alerting

__all__ = ["router"]

logger = logging.getLogger(__name__)

router = APIRouter(tags=["alerts"])

# The four machine states, read from the literal ``AlertState`` the model declares rather
# than copied: a state the schema cannot hold is also a state no filter may name.
_ALLOWED_STATES: Final[frozenset[str]] = frozenset(get_args(AlertState))

# The largest id the id columns of this feature hold: ``alert_rules.id``,
# ``alert_rule_overrides.rule_id`` and ``alert_instances.id`` are signed 64-bit ``BIGINT``,
# so a larger number cannot be bound for a comparison without a driver error, and an id at
# or below zero names no row an identity column assigned. A path id outside the range is a
# caller's mistake, so it is refused at the boundary as ``422`` rather than reaching the
# query and answering ``500 internal_error``.
_MAX_ID: Final[int] = 2**63 - 1

# Rule statements. None of them interpolates a caller's value: a rejected filter is request
# text, and the API never echoes one (plan 0.14.1, the allowlist rule).
_RULE_NOT_FOUND_MESSAGE: Final[str] = "alert rule not found"
_STATE_FILTER_RULE: Final[str] = f"state must be one of: {', '.join(sorted(_ALLOWED_STATES))}"

# The wording ``app.main`` renders for a rejected body. Restated here because the
# application module imports this router, so importing the constant back from it would be
# a cycle; the two must read the same to a client that shows ``error.message``.
_VALIDATION_ERROR_MESSAGE: Final[str] = "the request failed validation"

# The refusal a taken rule name answers with. ``app.services.alerting`` raises it from its
# own pre-check and keeps the wording private, so the same sentence is restated here for
# the second path by which a name can collide: the unique index. A client switching on
# ``error.code`` sees ``conflict`` either way, and both must read the same.
_DUPLICATE_NAME_MESSAGE: Final[str] = "an alert rule with this name already exists"

# PostgreSQL's SQLSTATE for a unique-index violation, the only integrity error these two
# writes turn into a ``409``. ``app.api.routes_users`` and ``app.api.routes_hosts`` test the
# same code for the same reason: any other integrity error is re-raised rather than
# reported as a duplicate the caller would then hunt for in vain.
_UNIQUE_VIOLATION: Final[str] = "23505"

# What each documented failure status means, for the OpenAPI operation object.
_ERROR_DESCRIPTIONS: Final[dict[int, str]] = {
    401: "No live access token was presented with the request.",
    403: "The caller's role does not allow this route: rule writes need an admin.",
    404: "The id names no row: the alert rule, the host or the alert instance does not exist.",
    409: (
        "The write collides with existing state: the rule name is taken, or the alert "
        "instance is already resolved."
    ),
    422: (
        "A path parameter, query parameter or the request body failed validation. The "
        "uniform error envelope carries the detail in `details`."
    ),
}


def _error_responses(*codes: int) -> dict[int | str, dict[str, Any]]:
    """Return the ``responses`` map documenting the uniform envelope for ``codes``.

    Built per route rather than shared as a module constant because FastAPI updates the
    mapping it is handed in place, so one dict reused across routes would accumulate
    another route's entries.
    """
    return {
        code: {"model": ErrorEnvelope, "description": _ERROR_DESCRIPTIONS[code]} for code in codes
    }


def _filter_value(raw: str | None) -> str | None:
    """Return ``raw`` as a filter value, or ``None`` when the parameter carries nothing.

    An empty or whitespace-only value is read as an absent filter rather than as a value
    to match: ``?host_id=`` is what an HTML form and several HTTP clients emit for a field
    left unset, and answering it with an empty list would tell an operator the fleet has
    no alerts when the query simply named none.
    """
    if raw is None:
        return None
    value = raw.strip()
    return value or None


def _parse_state_filter(raw: str | None) -> str | None:
    """Return the state filter, or refuse a value outside the four machine states.

    A state nothing can hold is a caller mistake worth telling: answering it with an empty
    list would read like a quiet queue rather than a misspelt filter. The refusal names
    the field and repeats no supplied value.
    """
    value = _filter_value(raw)
    if value is None:
        return None
    if value not in _ALLOWED_STATES:
        raise AppError(
            code=ErrorCode.validation_error,
            message=_STATE_FILTER_RULE,
            status_code=422,
            details={"fields": {"state": _STATE_FILTER_RULE}},
        )
    return value


def _resolve_window(from_: str | None, to: str | None) -> tuple[datetime | None, datetime | None]:
    """Resolve the alerts window: none at all, or what ``parse_window`` decides.

    With neither bound supplied the pair is ``(None, None)`` — no window filter, so the
    alerts page lists every retained instance. The six-hour default of
    ``app.influx.queries.parse_window`` belongs to the chart reads, not to an alert
    history, so it is deliberately not applied here. As soon as one bound is present the
    pair is parsed by that function: it owns the ISO-8601 and relative look-back forms,
    the UTC reading of a naive timestamp, the anchoring a ``to``-only window gets and the
    ``422 invalid_range`` refusal for a window that is inverted, unparseable or wider
    than the store retains.
    """
    start_raw = _filter_value(from_)
    stop_raw = _filter_value(to)
    if start_raw is None and stop_raw is None:
        return None, None
    start, stop = parse_window(start_raw, stop_raw)
    return start, stop


async def _rule_metric(session: AsyncSession, rule_id: int) -> str:
    """Return the metric of rule ``rule_id``, or raise the 404 the service raises.

    Only ``PUT /alert-rules/{id}/overrides/{host_id}`` needs it: the override body names
    no metric, so the router reads the rule's own to bound the threshold it carries. An
    id no rule has answers the same ``404 not_found`` that
    ``app.services.alerting.put_override`` would raise, so the order of the two checks is
    not observable to a caller.
    """
    metric = await session.scalar(select(AlertRule.metric).where(AlertRule.id == rule_id))
    if metric is None:
        raise AppError(
            code=ErrorCode.not_found,
            message=_RULE_NOT_FOUND_MESSAGE,
            status_code=404,
            details={"rule_id": rule_id},
        )
    return str(metric)


def _is_unique_violation(error: IntegrityError) -> bool:
    """Return ``True`` when ``error`` is PostgreSQL's unique violation (SQLSTATE 23505).

    Only that code becomes a ``409``: any other integrity error belongs to a constraint
    these handlers have no business meeting, and reporting it as a duplicate name would
    send an operator looking for a rule that does not exist. The driver's message is never
    repeated — it carries the offending key value.
    """
    return getattr(error.orig, "pgcode", None) == _UNIQUE_VIOLATION


def _rule_for_caller(rule: AlertRuleRead, viewer: User) -> AlertRuleRead:
    """Return ``rule`` as ``viewer`` may read it: whole for an admin, counted below.

    ``channel_config.recipients`` is a distribution list of personal addresses and
    only the role that creates or edits a rule needs it; the rules table renders
    the number of recipients and names no address. So an administrator receives
    the rule as stored, and every caller below admin — viewer and operator alike —
    receives :func:`app.schemas.alerts.hide_recipients`'s restatement of it.

    This shapes an answer; it is not a role gate. Who may call the route at all is
    decided by the ``ViewerDep`` dependency the handler is given, and this only
    reads the role that dependency has already resolved.
    """
    return rule if role_satisfies(viewer.role, "admin") else hide_recipients(rule)


def _duplicate_name(name: str) -> AppError:
    """Return the ``409 conflict`` a taken rule name answers with.

    The same refusal ``app.services.alerting`` raises from its pre-check, so the two paths
    by which one name can collide — the pre-check and the unique index — are
    indistinguishable to a client. ``details`` carries the name the caller sent, which is
    not a credential: it is the field the message tells an operator to change.
    """
    return AppError(
        code=ErrorCode.conflict,
        message=_DUPLICATE_NAME_MESSAGE,
        status_code=409,
        details={"name": name},
    )


# ------------------------------------------------------------------------- rule routes


@router.get(
    "/alert-rules",
    response_model=list[AlertRuleWithOverrides],
    summary="List alert rules with their per-host overrides",
    responses=_error_responses(401, 403),
)
async def list_alert_rules(
    session: SessionDep,
    viewer: ViewerDep,
) -> list[AlertRuleWithOverrides]:
    """Return every alert rule with its per-host overrides, ordered by rule id.

    Each row carries its overrides because the rules screen shows one effective threshold
    per host, and a second request per rule would be one round trip per row on every load
    (plan 0.7.3). A rule nobody overrode answers ``200`` with an empty ``overrides`` list,
    and an empty table is ``[]`` rather than an error: a fresh installation has no rule
    until an administrator creates one.

    Each ``rule`` is shaped by the caller's role through :func:`_rule_for_caller`: an
    admin receives the stored recipient list, because the editor it opens edits it, and a
    caller below admin receives the recipient count in its place.
    """
    rules = await alerting.list_rules(session)
    return [
        AlertRuleWithOverrides(rule=_rule_for_caller(entry.rule, viewer), overrides=entry.overrides)
        for entry in rules
    ]


@router.post(
    "/alert-rules",
    response_model=AlertRuleResponse,
    status_code=201,
    summary="Create an alert rule",
    responses=_error_responses(401, 403, 409, 422),
)
async def create_alert_rule(
    body: AlertRuleCreate,
    session: SessionDep,
    _actor: AdminDep,
) -> AlertRuleResponse:
    """Store one threshold rule and answer it under ``rule``.

    ``AlertRuleCreate`` has already enforced the cross-field rules of plan 0.4.6 — an
    ``absent`` rule names a target, the ``email`` channel carries recipients, a numeric
    comparison carries a threshold bounded by its metric's unit, the breach count and the
    repeat interval sit inside their bounds — so the row holds a rule the evaluator can
    actually run. ``409 conflict`` answers a name another rule already holds. The created
    rule comes back under ``rule``, the wrapper plan 0.7.3 publishes.

    Two concurrent creates of one name can both pass the service's pre-check, so the
    insert's own unique-index violation is mapped to that same ``409`` rather than
    surfacing as a ``500``.
    """
    try:
        rule = await alerting.create_rule(session, body)
        await session.commit()
    except IntegrityError as error:
        # Rolled back before the refusal is raised: a session whose flush failed cannot run
        # another statement, and the request's teardown would otherwise be the first to deal
        # with a transaction left in that state.
        await session.rollback()
        if not _is_unique_violation(error):
            raise
        raise _duplicate_name(body.name) from error
    return AlertRuleResponse(rule=rule)


@router.patch(
    "/alert-rules/{id}",
    response_model=AlertRuleResponse,
    summary="Edit an alert rule",
    responses=_error_responses(401, 403, 404, 409, 422),
)
async def edit_alert_rule(
    id: Annotated[int, Path(ge=1, le=_MAX_ID)],
    body: AlertRuleUpdate,
    session: SessionDep,
    _actor: AdminDep,
) -> AlertRuleResponse:
    """Apply a partial edit to one rule and answer it under ``rule``.

    The patch is merged onto the stored rule and the merged rule is validated through the
    checks a create enforces, inside ``app.services.alerting.update_rule``: a patch that
    leaves the rule in a state it could not have been created in — ``comparison=absent``
    with no target, the ``email`` channel with no recipients, a threshold outside its
    metric's bound — is refused ``422`` with the field named in ``details["fields"]`` and
    nothing is written. A stored member the patch leaves alone is judged for those checks
    only, so a rule saved before a member's character rule landed still accepts an edit of
    another member and keeps its stored text as it stands. An omitted member keeps its
    column; an explicit ``null`` clears the two nullable ones. A threshold edit takes effect
    on the next evaluation, not retroactively (plan 0.4.8, feature 4).

    A rename collides with another rule's name twice over: the service's pre-check answers
    ``409`` in the ordinary case, and a concurrent rename that wins the race the pre-check
    passed is a unique-index violation on this commit, answered with the same ``409``. The
    only unique index an update of a rule can meet is the one on ``name``, so that is the
    collision the refusal names.
    """
    try:
        rule = await alerting.update_rule(session, id, body)
        await session.commit()
    except IntegrityError as error:
        await session.rollback()
        if not _is_unique_violation(error):
            raise
        raise _duplicate_name(str(body.name)) from error
    return AlertRuleResponse(rule=rule)


@router.put(
    "/alert-rules/{id}/overrides/{host_id}",
    response_model=AlertRuleOverrideResponse,
    summary="Set a rule's per-host override",
    responses=_error_responses(401, 403, 404, 422),
)
async def put_alert_rule_override(
    id: Annotated[int, Path(ge=1, le=_MAX_ID)],
    host_id: str,
    body: AlertRuleOverridePut,
    session: SessionDep,
    _actor: AdminDep,
) -> AlertRuleOverrideResponse:
    """Store one host's override of a rule and answer it under ``override``.

    The override body names no metric, so the rule's own is read here and the supplied
    threshold is bounded against it by ``app.security.allowlist.validate_threshold`` — a
    percent rule refuses ``101`` at ``422`` with the field named, exactly as a rule body
    would. The upsert itself is ``app.services.alerting.put_override``: it writes only the
    members the body supplies, so a second call that sets one member leaves the others as
    they stand, and an explicit ``null`` returns a member to the rule's own value. A host
    id no host has answers ``404``, because an override for nothing would never apply.
    """
    if body.threshold is not None:
        metric = await _rule_metric(session, id)
        try:
            validate_threshold(metric, body.threshold)
        except AppError as error:
            raise AppError(
                code=ErrorCode.validation_error,
                message=_VALIDATION_ERROR_MESSAGE,
                status_code=422,
                details={"fields": {"threshold": error.message}},
            ) from error
    override = await alerting.put_override(session, id, host_id, body)
    await session.commit()
    return AlertRuleOverrideResponse(override=override)


# ---------------------------------------------------------------------- alert routes


@router.get(
    "/alerts",
    response_model=list[AlertWithContext],
    summary="List alert instances with their rule and host",
    responses=_error_responses(401, 403, 422),
)
async def list_alerts(
    session: SessionDep,
    viewer: ViewerDep,
    state: Annotated[
        str | None,
        Query(description="Restrict the list to one state of the alert state machine."),
    ] = None,
    host_id: Annotated[
        str | None,
        Query(description="Restrict the list to one host (a host ULID)."),
    ] = None,
    from_: Annotated[
        str | None,
        Query(
            alias="from",
            description="Window start: an ISO-8601 timestamp or a look-back such as -1h.",
        ),
    ] = None,
    to: Annotated[
        str | None,
        Query(description="Window end as an ISO-8601 timestamp; defaults to now."),
    ] = None,
) -> list[AlertWithContext]:
    """Return alert instances newest first, each with its rule and its host.

    Every row is the instance plus the two records it is read beside — the rule that
    opened it and the host it belongs to — so the alerts screen renders it without joining
    three responses (plan 0.7.3). ``value`` is the observed reading that mattered, filled
    while the instance is open and ``null`` once it is resolved.

    The filters combine: ``state`` is one of the four machine states and anything else is
    refused ``422``; ``host_id`` is an exact match whose miss is an empty list; and
    ``from``/``to`` bound the window at the instances that overlap it, so an alert that
    opened before the window and is still firing is part of it. With neither bound
    supplied no window is applied and every retained instance is listed — the alerts page
    lists history, and the six-hour default belongs to the charts. Ordering is newest
    first, by start and then by id, so the list does not move between reads.

    Each row's ``rule`` is shaped by the caller's role through :func:`_rule_for_caller`,
    exactly as ``GET /alert-rules`` shapes its rows — including the system-owned "Host
    down" rule, whose stored recipient list reaches an admin alone and reads as a
    recipient count to a caller below admin.
    """
    start, stop = _resolve_window(from_, to)
    alerts = await alerting.list_alerts(
        session,
        state=_parse_state_filter(state),
        host_id=_filter_value(host_id),
        start=start,
        stop=stop,
    )
    return [
        AlertWithContext(
            instance=row.instance,
            rule=_rule_for_caller(row.rule, viewer),
            host=row.host,
        )
        for row in alerts
    ]


@router.post(
    "/alerts/{id}/ack",
    response_model=AlertInstanceResponse,
    summary="Acknowledge an alert instance",
    responses=_error_responses(401, 403, 404, 409, 422),
)
async def acknowledge_alert(
    id: Annotated[int, Path(ge=1, le=_MAX_ID)],
    session: SessionDep,
    actor: OperatorDep,
    body: AlertAckRequest | None = None,
) -> AlertInstanceResponse:
    """Acknowledge one instance as ``actor`` and answer it under ``instance``.

    The transition is the state machine's ``acknowledged``: the instance records who
    acknowledged it and when, an ``alert_events`` row joins the incident timeline with
    that actor, and an alert already acknowledged is left exactly as it was rather than
    stamped twice. An instance that is already ``resolved`` is refused ``409``: there is
    nothing left to acknowledge. ``note`` is accepted, bounded and not stored — no alert
    table holds one, and the transition itself is the record. The body is optional: a
    button that acknowledges without a note sends nothing, which is the ``{note?}``
    plan 0.7.3 publishes.
    """
    instance = await alerting.acknowledge(
        session, id, actor.id, note=body.note if body is not None else None
    )
    await session.commit()
    return AlertInstanceResponse(instance=instance)


@router.post(
    "/alerts/{id}/resolve",
    response_model=AlertInstanceResponse,
    summary="Resolve an alert instance manually",
    responses=_error_responses(401, 403, 404, 409, 422),
)
async def resolve_alert(
    id: Annotated[int, Path(ge=1, le=_MAX_ID)],
    session: SessionDep,
    actor: OperatorDep,
    body: AlertResolveRequest | None = None,
) -> AlertInstanceResponse:
    """Close one instance by hand and answer it under ``instance``.

    An operator closing an alert that no longer matters writes the state machine's
    ``resolved`` transition: ``resolved_at`` is stamped, an ``alert_resolved`` event joins
    the timeline with the acting user, and the silence overlay, if any, stays as recorded.
    The instance stays listed as history. An instance that is already ``resolved`` is
    refused ``409``. A manual resolution records the close; only the recovery the
    evaluator observes sends the ``[RESOLVED]`` notification, because the operator who
    closed the alert is the one acting and a pending alert closed by hand never sent a
    firing in the first place. The body is optional, as it is for ``/ack``.
    """
    instance = await alerting.resolve(
        session, id, actor.id, note=body.note if body is not None else None
    )
    await session.commit()
    return AlertInstanceResponse(instance=instance)


@router.post(
    "/alerts/{id}/silence",
    response_model=AlertInstanceResponse,
    summary="Silence an alert instance until a timestamp",
    responses=_error_responses(401, 403, 404, 409, 422),
)
async def silence_alert(
    id: Annotated[int, Path(ge=1, le=_MAX_ID)],
    body: AlertSilenceRequest,
    session: SessionDep,
    actor: OperatorDep,
) -> AlertInstanceResponse:
    """Silence one instance until ``until`` and answer it under ``instance``.

    Silencing is an overlay on the instance, never a resolution: the instance keeps its
    state, stays visible and keeps counting in the SLA report, and only stops notifying
    until the recorded time passes (plan 0.4.6). ``until`` is re-checked against the
    service's own clock at the moment it writes and an expiry already past is refused
    ``422``, the same refusal the request model gives; ``reason`` is stored in
    ``silence_reason`` and an ``alert_silenced`` event joins the timeline. An instance
    already ``resolved`` is refused ``409`` — a closed alert has nothing to suppress.
    """
    instance = await alerting.silence(session, id, body.until, body.reason, actor.id)
    await session.commit()
    return AlertInstanceResponse(instance=instance)
