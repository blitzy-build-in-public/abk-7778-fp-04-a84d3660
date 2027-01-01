"""The two Flux rollup tasks that downsample Fleetview's metric buckets.

Plan 0.4.4 fixes the shape of the time-series rollups: ``raw_to_5m`` copies
the four metric families from the raw bucket into the 5-minute bucket with
``aggregateWindow(every: 5m, fn: mean, timeSrc: "_start", createEmpty: false)``,
and ``5m_to_1h`` rolls the 5-minute bucket up to the hourly one the same way.
Both definitions live here once, and ``app.influx.client.ensure_tasks()``
renders them to create or repair the tasks, so a fresh database converges
without a manual step (plan 0.7.4).

Two properties of a rendered body keep every stored rollup point honest: it has
to summarise exactly the window its timestamp names, and it has to carry that
window's start as its timestamp. Both come from how Flux ranges and windows a
task body:

* **The range starts on the grid.** ``range(start: -{lookback})`` reads
  ``[now() - lookback, now())``, and inside a Flux task ``now()`` is the
  scheduled instant ``T``, which sits on an ``every`` boundary. Holding
  ``lookback`` equal to ``every`` therefore ranges over the one complete window
  ending at ``T``: ``[T-5m, T)`` for ``raw_to_5m`` and ``[T-1h, T)`` for
  ``5m_to_1h``. A wider look-back would begin inside the window before it — a
  ``-6m`` range starts one minute into ``[T-10m, T-5m)`` — and ``aggregateWindow``
  would truncate that earlier window to the partial slice and overwrite the
  complete point the previous run wrote there.
* **The point is labelled by its window's start.** ``aggregateWindow`` stamps
  each result with the window's stop unless ``timeSrc`` says otherwise, so
  ``timeSrc: "_start"`` stores the mean of ``[s, s+5m)`` at ``s``. That is what
  lets ``5m_to_1h`` read one clean hour: its window ``[H, T)`` covers the twelve
  5-minute points at ``H, H+5m, ..., H+55m``, every level partitions the
  timeline with no gap and no overlap, and a chart reading a rollup bucket gets
  each point stamped with the time its window began.

The module is pure: it performs no I/O, opens no client, reads no environment
variable and imports neither ``app.settings`` nor ``influxdb_client``. Bucket
names and the organisation arrive as arguments, so nothing in a rendered body
is hard-coded and no token, URL or credential can reach one (plan 0.4.7). The
organisation rule is imported inside :meth:`TaskDefinition.render`, exactly as
``app.influx.queries.bucket_for`` imports the settings provider, so importing
this module still pulls in neither ``app.settings`` nor ``influxdb_client``.

``every`` and ``offset`` are rendered into the Flux ``option task`` record
because ``TaskCreateRequest`` of ``influxdb-client==1.50.0`` takes only
``org_id``, ``org``, ``status``, ``flux`` and ``description``.
``TasksApi.create_task_every()`` is deliberately not used: it prepends its own
``option task`` line, which would leave the body with two invalid option
declarations.

The look-back is rendered as one duration literal per definition, held in
``lookback`` and equal to ``every``: Flux supports neither duration + duration
nor duration - duration, so ``range(start: -task.every - 1m)`` fails every run
with "duration is not Subtractable", and a literal wider than ``every`` would
start off the grid inside the previous window. The offset keeps its purpose — it
leaves room for a late report without widening the window (plan 0.4.4): the task
executes ``offset`` after its scheduled instant ``T`` while ``now()`` stays ``T``,
so ``raw_to_5m`` runs at ``T+1m`` and still summarises ``[T-5m, T)``, and
``5m_to_1h`` runs at ``T+5m``, by which time the five-minute point for ``T-5m``
was written at ``T-4m``.

The unit suite in ``backend/tests/unit`` mirrors these assertions against this
module:

1. importing it succeeds with no ``FLEETVIEW_*`` variable set, and it pulls in
   no ``influxdb_client`` symbol and no ``app.settings``;
2. ``TASK_DEFINITIONS`` holds exactly two entries, ``raw_to_5m`` then
   ``5m_to_1h``, with the ``every``, ``offset`` and ``window`` values plan
   0.4.4 fixes;
3. rendering each entry produces its exact Flux body, whose pipeline holds the
   single look-back literal of ``lookback`` (``range(start: -5m)`` for
   ``raw_to_5m``, ``range(start: -1h)`` for ``5m_to_1h`` — equal to ``every``,
   so the range starts on the epoch grid), labels every result with its window's
   start (``timeSrc: "_start"``), and never the invalid ``-task.every``
   arithmetic Flux cannot evaluate;
4. rendering with other bucket names reproduces them verbatim, proving no
   bucket name is baked in;
5. every rendered body holds exactly one ``to(`` and one ``option task = {``,
   holds ``createEmpty: false`` and never ``true``, and mentions each of the
   four measurements;
6. ``render({}, org=...)`` raises :class:`AppError` carrying
   :attr:`ErrorCode.validation_error` and naming the missing key;
7. every rendered body has balanced braces and starts with
   ``option task = {`` — the regression guard for the brace hazard noted on
   :meth:`TaskDefinition.render`;
8. rendering with an organisation Flux cannot carry — a quote, a backslash,
   whitespace or more than 64 characters — raises :class:`AppError` carrying
   :attr:`ErrorCode.validation_error` and naming the task, never echoing the
   value and never producing a malformed body; a whitespace-only organisation is
   refused the same way.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass

from app.schemas.common import AppError, ErrorCode

__all__ = [
    "FIVE_MINUTES_TO_1H",
    "MEASUREMENTS",
    "RAW_TO_5M",
    "TASK_DEFINITIONS",
    "TaskDefinition",
]

# The four metric families of plan 0.4.4, in the plan's order. The rendered
# filter admits exactly these measurements, so nothing else in a bucket is
# copied into a rollup.
MEASUREMENTS: tuple[str, ...] = ("cpu", "mem", "disk", "net")

# Task names are a contract with app.influx.client.ensure_tasks(), which finds
# an existing task by name before deciding whether it needs repair.
RAW_TO_5M = "raw_to_5m"
FIVE_MINUTES_TO_1H = "5m_to_1h"

# The variable the organisation comes from (plan 0.4.7), named by the validation
# error so an operator knows which one to correct.
_ORG_ENV_KEY = "FLEETVIEW_INFLUX_ORG"


@dataclass(frozen=True, slots=True)
class TaskDefinition:
    """One downsampling task: its schedule, its direction and its Flux shape.

    ``every``, ``offset`` and ``window`` are Flux duration literals, not Python
    durations, because they are rendered into the task body verbatim.
    ``lookback`` is the one duration literal the pipeline's ``range`` reads and
    it equals ``every``, so the range covers the last complete window on the
    epoch grid: ``now()`` inside a task is its scheduled instant ``T``, which
    sits on the ``every`` boundary, and ``offset`` alone supplies the late-report
    grace without widening the window. It is one literal because Flux supports
    neither duration + duration nor duration - duration.
    ``source_key`` and ``target_key`` are the resolution keys of the bucket
    mapping (``"raw"``, ``"5m"``, ``"1h"``), never bucket names: the names come
    from settings through :meth:`render`, so no bucket name exists in this
    module.
    """

    name: str
    every: str
    offset: str
    lookback: str
    source_key: str
    target_key: str
    window: str

    def render(self, buckets: Mapping[str, str], *, org: str) -> str:
        """Return the complete Flux task body for this definition.

        ``buckets`` maps the resolution keys to bucket names and ``org`` is the
        InfluxDB organisation the task writes under. A missing or blank bucket
        entry raises :class:`AppError` with
        :attr:`ErrorCode.validation_error` naming the key, because settings
        guarantee all three names are configured and a bare ``KeyError`` would
        otherwise surface from a background job without saying which bucket
        was unset. A blank organisation raises the same error, and an
        organisation Flux cannot carry — a quote, a backslash, whitespace or
        more than 64 characters — is refused by
        ``app.settings.validate_influx_org_name`` and re-raised as that error
        without echoing the value: it sits in the unescaped ``to(org: ...)``
        literal exactly as a bucket name does, so a malformed one would create
        a task that fails every run and leaves the rollup buckets empty.

        The body is assembled by concatenation rather than an f-string over the
        whole template: Flux writes its options as a ``{name: ..., every: ...,
        offset: ...}`` record, and an f-string reads those braces as replacement
        fields, either raising or silently dropping them. The rendered body is
        exactly one ``option task`` record, the ``from`` pipeline reading the
        source bucket, a range starting :attr:`lookback` before the scheduled
        instant — one duration literal equal to ``every``, so it covers the last
        complete window on the epoch grid while the offset leaves room for a
        late report — a filter on :data:`MEASUREMENTS`, a ``mean``
        ``aggregateWindow`` that labels every result with its window's start
        (``timeSrc: "_start"``) and emits no empty windows, and one ``to`` into
        the target bucket. No ``keep``, ``drop`` or ``rename`` is applied: a
        rollup carries the tags and fields of the raw schema so every bucket
        answers the same queries.
        """
        if not org.strip():
            raise AppError(
                code=ErrorCode.validation_error,
                message=f"cannot render Flux task {self.name!r}: the organisation is empty",
                details={"task": self.name},
            )
        # Imported inside the function so importing this module pulls in neither
        # app.settings nor influxdb_client, the same reason
        # app.influx.queries.bucket_for imports its settings provider here.
        from app.settings import validate_influx_org_name

        try:
            org = validate_influx_org_name(org, _ORG_ENV_KEY)
        except ValueError as error:
            # The validator's message names the variable and never echoes the
            # rejected organisation, which is operator input.
            raise AppError(
                code=ErrorCode.validation_error,
                message=str(error),
                details={"task": self.name},
            ) from error
        source = self._bucket(buckets, self.source_key)
        target = self._bucket(buckets, self.target_key)

        option_line = (
            'option task = {name: "'
            + self.name
            + '", every: '
            + self.every
            + ", offset: "
            + self.offset
            + "}"
        )
        measurement_filter = " or ".join(
            f'r._measurement == "{measurement}"' for measurement in MEASUREMENTS
        )
        return "\n".join(
            [
                option_line,
                "",
                f'from(bucket: "{source}")',
                f"    |> range(start: -{self.lookback})",
                f"    |> filter(fn: (r) => {measurement_filter})",
                (
                    f"    |> aggregateWindow(every: {self.window}, fn: mean, "
                    'timeSrc: "_start", createEmpty: false)'
                ),
                f'    |> to(bucket: "{target}", org: "{org}")',
            ]
        )

    def _bucket(self, buckets: Mapping[str, str], key: str) -> str:
        """Return the bucket name registered under ``key``, or raise a validation error."""
        name = buckets.get(key)
        if name is None or not name.strip():
            raise AppError(
                code=ErrorCode.validation_error,
                message=(
                    f"cannot render Flux task {self.name!r}: "
                    f"the bucket mapping has no usable {key!r} entry"
                ),
                details={"task": self.name, "bucket_key": key},
            )
        return name


# Order matters: client.ensure_tasks() iterates this tuple, and raw_to_5m has
# to exist before 5m_to_1h has anything in the 5m bucket to read.
TASK_DEFINITIONS: tuple[TaskDefinition, ...] = (
    TaskDefinition(
        name=RAW_TO_5M,
        every="5m",
        offset="1m",
        lookback="5m",
        source_key="raw",
        target_key="5m",
        window="5m",
    ),
    TaskDefinition(
        name=FIVE_MINUTES_TO_1H,
        every="1h",
        offset="5m",
        lookback="1h",
        source_key="5m",
        target_key="1h",
        window="1h",
    ),
)
