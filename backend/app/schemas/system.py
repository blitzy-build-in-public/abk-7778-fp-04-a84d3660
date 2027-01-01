"""Component health and notification-channel status: the control plane's own read-only views.

Two endpoints report on the backend itself. ``GET /api/v1/system/health`` names every
dependency and every background loop, each reported separately, and
``GET /api/v1/settings/channels`` says whether the email and Slack channels are
configured without echoing any of their credentials (plan 0.7.3, plan 0.4.7).

The module imports only :mod:`app.schemas.common` and third-party validation code, so a
router, a worker or a test can build these bodies without importing a store or a service
layer. No field here can carry a secret: every model forbids unknown keys, and the
channel status carries configuration flags and the envelope sender alone.
"""

from __future__ import annotations

from typing import Annotated

from pydantic import AfterValidator, AliasChoices, BaseModel, ConfigDict, Field

from app.schemas.common import HealthComponent, UtcDatetime, validate_email_address

__all__ = [
    "ChannelStatus",
    "EmailChannelStatus",
    "HealthReport",
    "SlackChannelStatus",
    "WorkerStatus",
    "WorkersHealth",
]

# The envelope-sender type: a validated address whose surrounding whitespace is trimmed
# and whose case is kept as given, so the settings screen shows the configured sender
# verbatim.
# ``app.settings`` waives the reserved-domain rule for ``FLEETVIEW_SMTP_FROM`` — the
# local stack sends mail as ``alerts@fleetview.local`` — and the status body echoes the
# address startup already accepted, so it must not reject it. Both apply the one
# definition, :func:`app.schemas.common.validate_email_address`, imported here because
# schemas sit below ``app.settings`` in the import graph and may not import it.
_RelayAddress = Annotated[str, AfterValidator(validate_email_address)]


class WorkerStatus(BaseModel):
    """Last outcome of one background job, as ``GET /api/v1/system/health`` reports it.

    ``job`` is the job's name — the scheduler's nine loops ``liveness``, ``evaluation``,
    ``topology``, ``log_partitions``, ``retention``, ``influx_tasks``, ``agent_channels``,
    ``housekeeping`` and ``uptime_closer``, the two ingest stages ``ingest_evaluation`` and
    ``ingest_discovery`` that run inside each accepted report rather than on a tick, or
    ``notifications`` for the continuous notification dispatcher that
    :func:`app.workers.scheduler.status` publishes beside them (plan 0.7.4, 0.14.2). The
    dashboard contract names the field ``job`` (``frontend/src/api/types.ts``), so that is
    what the wire carries; ``name`` is accepted as an input alias so code that speaks of a
    job's name validates against the same model.

    ``last_run_at`` is the last successful tick of a periodic loop. For ``notifications``,
    which is a queue consumer with no tick, it is the dispatcher's most recent failure
    time and stays ``None`` until the first delivery failure. ``last_error`` is the last
    failure text with credentials already redacted by the redaction filter in
    :mod:`app.settings`, so a worker that failed against a credential-bearing URL shows
    the reason and never the credential; for ``notifications`` it is the dispatcher's
    detail sentence, naming every problem found (a channel with no running worker, an open
    circuit breaker, a failed delivery). ``app.workers.scheduler.status()`` returns
    ``list[WorkerStatus]``.
    """

    model_config = ConfigDict(extra="forbid")

    job: str = Field(validation_alias=AliasChoices("job", "name"))
    last_run_at: UtcDatetime | None = None
    last_error: str | None = None


class WorkersHealth(HealthComponent):
    """The workers component together with the last outcome of every job.

    Plan 0.7.3 types the ``workers`` member as a :class:`HealthComponent`, and plan
    0.7.4 requires every background job's failure to be visible in the same response.
    This subclass is both: ``ok`` is ``False`` whenever any job's ``last_error`` is set,
    ``detail`` says in a sentence what is wrong and names the failing jobs, and ``jobs``
    carries every job's last outcome — the nine scheduled loops, the two ingest stages
    and the ``notifications`` dispatcher job. A dispatcher that is not running, an open
    circuit breaker, a failed delivery or an ingest stage failing inside its savepoint
    therefore marks this component ``ok=False`` with the failing jobs named in
    ``detail``. The authenticated
    ``GET /api/v1/system/health`` publishes that list; the unauthenticated ``GET /healthz``
    reports the same ``ok``, ``detail`` and ``jobs`` members with ``jobs`` empty, because a
    job's ``last_error`` is driver or client text that can name a DSN, a table or a path
    (see :mod:`app.services.health`).
    Unknown keys are forbidden through :class:`HealthComponent`'s closed configuration.
    """

    jobs: list[WorkerStatus] = Field(default_factory=list)


class HealthReport(BaseModel):
    """Body of ``GET /api/v1/system/health``: one component per dependency, reported apart.

    Reporting each dependency separately is what lets an operator read the state that
    matters for the incident in front of them. Alert evaluation runs on the report in
    hand and delivery is queued per channel, so alerting keeps working while the
    time-series store is down, and this body shows exactly that: ``influx`` with
    ``ok=False`` and ``detail="storage_unavailable"`` beside a ``database`` and
    ``workers`` that are ``ok=True`` (plan 0.3.3). ``GET /healthz`` uses the same
    per-component shape so its readiness probe reports database and storage reachability
    separately (plan 0.4.1, plan 0.10.1).

    - ``database``: PostgreSQL reachability.
    - ``influx``: time-series reachability, and the reason when a bucket or a rollup
      task is missing.
    - ``agent_channels``: the control-channel registry; on ``GET /api/v1/system/health``
      ``detail`` carries a count such as ``"3 connected"``, and ``ok`` is ``False`` with
      ``"channel sweep failed"`` appended when the registry's last channel sweep failed.
      The unauthenticated ``GET /healthz`` carries no count: ``detail`` is ``None`` while
      healthy and the fixed ``"channel sweep failed"`` sentence alone when the sweep
      failed.
    - ``workers``: the background loops, the two ingest stages and the ``notifications``
      dispatcher, ``ok=False`` when any job's ``last_error`` is set, with the per-job
      detail in ``jobs``.
    - ``static_bundle``: whether the built dashboard was found — in the runtime image at
      ``/app/static``, or in the checkout's ``frontend/dist`` for a backend run natively
      from the repository.

    All five are required: a component a client had to treat as optional would read as
    healthy when it is simply missing.
    """

    model_config = ConfigDict(extra="forbid")

    database: HealthComponent
    influx: HealthComponent
    agent_channels: HealthComponent
    workers: WorkersHealth
    static_bundle: HealthComponent


class EmailChannelStatus(BaseModel):
    """Whether alert email can be sent, and the envelope sender it would use.

    ``from`` is the one reserved word this package puts on the wire. It is a Python
    keyword, so the attribute is ``from_`` and both ``alias`` and ``serialization_alias``
    are ``"from"``; FastAPI serialises response models with ``response_model_by_alias``
    enabled, so the JSON body is exactly ``{"enabled": true, "from": "alerts@example.com"}``
    as plan 0.4.7 requires, and the tests assert the serialised keys are exactly those
    two.

    The rest of the SMTP configuration stays in the environment: there is no host, port,
    username or password field, and none may be added, because plan 0.4.7 fixes this
    body at the two fields below and any of them would be a credential on the wire.
    """

    model_config = ConfigDict(extra="forbid", populate_by_name=True)

    enabled: bool
    from_: _RelayAddress | None = Field(default=None, alias="from", serialization_alias="from")


class SlackChannelStatus(BaseModel):
    """Whether the Slack notification channel is configured.

    Exactly one field by plan 0.4.7. The webhook URL is itself the credential: it is
    never returned by an endpoint, never written to a log and never echoed in an alert
    payload, so the status carries the flag and nothing else. Do not add a ``url``,
    ``channel`` or ``configured`` field, and do not derive one from the environment
    anywhere near this model.
    """

    model_config = ConfigDict(extra="forbid")

    enabled: bool


class ChannelStatus(BaseModel):
    """Body of ``GET /api/v1/settings/channels`` (admin only): status, never settings.

    Notification channels are configured from the environment and are not editable
    through the API (plan 0.4.7), so there is no write model for them here and nothing in
    this body could carry a credential back to the caller. A disabled channel is a
    warning state the settings screen renders as a prompt to configure the environment,
    not an error: both members are always present and their flags are the whole story.
    """

    model_config = ConfigDict(extra="forbid")

    email: EmailChannelStatus
    slack: SlackChannelStatus
