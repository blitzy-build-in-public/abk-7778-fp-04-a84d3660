# Fleetview operations

This document records how long Fleetview keeps what it stores, what is lost when a store
is wiped, and the operational decisions and documented deviations of the control-plane
PostgreSQL schema that Fleetview applies through its Alembic migrations.

## Retention windows

Every store in Fleetview has a stated retention window and a mechanism that enforces it.
The three InfluxDB buckets age themselves out; the PostgreSQL tables are pruned by the
hourly retention worker (`backend/app/workers/retention.py`), except `log_entries`, whose
whole-day partitions the hourly log-partition worker
(`backend/app/workers/log_partitions.py`) drops through
`app.services.logs.drop_expired`. The windows are a documented guarantee: changing one is
a change to the operational contract, not a tuning knob.

### InfluxDB buckets

| Bucket | Retention | Shard group |
|---|---|---|
| `fleetview_raw` | 30 days | 1 day |
| `fleetview_5m` | 180 days | 7 days |
| `fleetview_1h` | 730 days | 7 days |

Each bucket enforces its own retention. The backend creates a missing bucket with these
values at startup and patches an existing bucket whose retention or shard group differs,
so a fresh database converges without manual steps. The two rollup tasks (`raw_to_5m`
every 5 minutes, `5m_to_1h` every hour) fill the downsampled buckets, and the hourly
bucket's 730-day retention caps every metric query.

### PostgreSQL tables

| Table | Window | What the window keeps |
|---|---|---|
| `alert_instances` | 400 days | Resolved rows (`state = 'resolved'`); an open instance is live state and survives at any age |
| `alert_events` | 400 days | The whole table — the contractual record the SLA reports read |
| `host_status_events` | 400 days | Closed intervals (`ended_at IS NOT NULL`); an open interval is the host's current state |
| `notification_deliveries` | 30 days | Rows stamped with `sent_at`; a row with a NULL `sent_at` ages out with its instance at 400 days |
| `notification_state` | 30 days | Rows stamped with `last_sent_at`; a dedup row older than the window can no longer suppress anything, and a NULL row ages out with its instance |
| `services_health_events` | 30 days | The whole table |
| `job_runs` | 30 days | The whole table, including the retention worker's own progress rows |
| `host_actions` | 180 days | The whole table |
| `deployments` | 180 days | Every row except the latest successful deployment of each host and target, which is kept at any age because it is the rollback target |
| `log_entries` | 14 days by default (`FLEETVIEW_LOG_RETENTION_DAYS`, 1–3650) | Whole day partitions: a partition is dropped once its day precedes `today − window`, so rows are never deleted individually and the boundary day is kept |

These tables never expire, and the retention worker declares each with no window so the
never-expiring half of the contract is stated rather than implied: `users`, `sessions`,
`hosts`, `host_tokens`, `host_labels`, `log_sources`, `deployment_targets`,
`service_checks`, `alert_rules`, `alert_rule_overrides` and `alert_rule_state`. `sessions`
is on that list deliberately: an expired refresh row is refused at verification whether or
not the row is still present, so the worker leaves session rows to the operator. The
discovered-service inventory (`services`) is never pruned by age either: the retention
worker has no window for it and no code path deletes its rows — they leave only with the
host they belong to.

### How retention is enforced

- **One hourly loop for every row window.** `backend/app/workers/retention.py` runs each
  hour (`INTERVAL_SECONDS = 3600.0`).
- **Bounded batches.** Rows are deleted in a loop of
  `DELETE ... WHERE <key> IN (SELECT <key> ... LIMIT 10000)` statements until one deletes
  fewer than 10,000 rows, so no single delete holds a table-wide lock or grows an unbounded
  WAL record.
- **One savepoint per table.** Each table's work sits in its own `session.begin_nested()`;
  a failing delete rolls back only that table, is logged and recorded as `failed`, and the
  loop goes on. The worker takes no table lock and runs no `VACUUM`, so retention never
  blocks inserts.
- **Failure is visible and retried.** The worker records one `job_runs` row per pruned
  table per UTC hour (a never-expiring table is skipped without a row); a table that
  failed surfaces as the `retention` job's `last_error` in `GET /api/v1/system/health`,
  and the next hourly tick retries.
- **Log partitions.** `backend/app/workers/log_partitions.py` runs hourly: it creates
  tomorrow's partition ahead of midnight, drops the partitions whose day has fallen past
  `FLEETVIEW_LOG_RETENTION_DAYS`, and repairs today's partition when it has gone missing.
  Every child name is checked against `^log_entries_[0-9]{8}$` before it is dropped. The
  tick records `job_runs.run_key = 'partition:<date>'`, so a repeat within the same UTC day
  is a no-op.
- **Metric buckets.** The three InfluxDB buckets enforce their own retention and shard
  groups; no worker deletes metric points.

### What is lost when a store is wiped

Wiping **InfluxDB** loses metric history and the rollups: charts and the availability
reconciliation are lost for the retention windows, while alert history, incidents, audit
and configuration survive and alerting keeps working. Wiping **PostgreSQL** loses identity,
configuration, alert state and history, service health history, availability intervals,
deployments, audit and every stored log line; metrics survive but become unattributable to
names because their only host reference is `host_id`. PostgreSQL is therefore the store
that must be backed up, and recovery is a restore of PostgreSQL plus a re-issuance of agent
tokens.

## Database schema decisions

The schema is defined in `backend/app/db/models.py` (SQLAlchemy declarative models) and
applied by the Alembic revisions under `backend/alembic/versions/`, which form one
linear chain:

| Revision | File | What it creates |
|---|---|---|
| `0001` | `0001_initial.py` | the 21 non-log tables with their constraints and base indexes — including both tables described below |
| `0002` | `0002_log_partitions.py` | the day-partitioned `log_entries` parent, its GIN and paging indexes, the `log_partition_name`/`ensure_log_partition` helpers, the `ts_search` trigger and today's partition |
| `0003` | `0003_indexes.py` | `uq_alert_instances_open`, `ix_hosts_last_report_at` and `ix_alert_events_created_at` |
| `0004` | `0004_query_indexes.py` | the eight query-shaped indexes on `services_health_events`, `host_status_events`, `host_actions` and `deployments` |
| `0005` | `0005_hosts_ulid_check.py` | the ULID-format check `ck_hosts_id_ulid` on `hosts.id` |
| `0006` | `0006_fleet_read_indexes.py` | `ix_log_entries_ts_id` for the fleet-wide log page and `ix_host_status_events_started` for the fleet-wide availability reads |
| `0007` | `0007_agent_version_width.py` | widens `hosts.agent_version` to `varchar(64)`, the width the agent report contract publishes |

A change to either table is a new Alembic migration — editing a model without a
matching revision (or a revision without the matching model) is caught by
`alembic check`. The two decisions below are deliberate deviations: do not "correct"
them back to the written column list.

### `job_runs`: surrogate identity primary key `id`

**What the schema holds.** The `job_runs` table stores the documented columns `job`,
`run_key`, `started_at`, `finished_at` and `result` — `job VARCHAR(64) NOT NULL`,
`run_key VARCHAR(128) NOT NULL`, `started_at TIMESTAMPTZ NOT NULL DEFAULT now()`,
`finished_at TIMESTAMPTZ NULL`, `result TEXT NULL` — plus a sixth column that the
column list does not name: `id BIGINT GENERATED BY DEFAULT AS IDENTITY NOT NULL`. That
`id` is the primary key, constraint `pk_job_runs`, declared on `JobRun` in
`backend/app/db/models.py` and created in `backend/alembic/versions/0001_initial.py`.
The table also carries the unique constraint `uq_job_runs_job_run_key` on
`(job, run_key)`.

**Why it is there.** The surrogate key exists for retention. Rows past the 30-day
`job_runs` retention window are deleted in bounded batches by the hourly retention
worker (`app/workers/retention.py`) with a statement of the form
`DELETE FROM job_runs WHERE id IN (SELECT id FROM job_runs ... LIMIT 10000)`. That batch
form needs a single-column key; the natural key `(job, run_key)` is composite and
cannot be addressed by one value. The `JobRun` docstring in `backend/app/db/models.py`
and the comment above the `job_runs` table in
`backend/alembic/versions/0001_initial.py` document the same reason.

**What an operator or developer must know.**

- Do not remove `id` to make the table match the written column list. Retention depends
  on it, and dropping the primary key is a schema migration, not a cleanup.
- `(job, run_key)` and its constraint `uq_job_runs_job_run_key` remain the idempotency
  key: a periodic job claims a run with the same `(job, run_key)` and the unique
  constraint rejects a duplicate. `id` is a storage key only and must not be used to
  decide whether a job has already run.
- `id` is generated by the database (`GENERATED BY DEFAULT AS IDENTITY`); application
  code does not supply it.

### `alert_rules.threshold`: `DOUBLE PRECISION`, not `NUMERIC`

**What the schema holds.** The `alert_rules.threshold` column is `DOUBLE PRECISION`,
nullable. In `backend/app/db/models.py`, `AlertRule.threshold` is `sa.Float`; in
`backend/alembic/versions/0001_initial.py` the column is created as `sa.Float()`, which
PostgreSQL renders as `FLOAT` (an alias for `DOUBLE PRECISION`). The column-level data
model words the column as "numeric", which in PostgreSQL would be `NUMERIC`; the stored
type is deliberately `DOUBLE PRECISION` instead. The per-host override column
`alert_rule_overrides.threshold` uses the same type.

**Why it is that way.** A threshold is compared against metric samples read from
InfluxDB, whose fields are all floats, and it travels the HTTP API as a JSON number. A
`NUMERIC` column would round-trip through SQLAlchemy/asyncpg as `decimal.Decimal`:

- mixing `Decimal` and `float` raises `TypeError` (`Decimal("90") * 1.0` yields
  `unsupported operand type(s) for *: 'decimal.Decimal' and 'float'`), so comparing a
  threshold against an InfluxDB float sample would fail;
- equality is not preserved: `Decimal("90.1") == 90.1` is `False`, so a threshold would
  not equal the value the API wrote and read back.

`DOUBLE PRECISION` holds every integer a percent threshold (0–100) or a byte threshold
can name exactly, and its comparison semantics match the float samples it is evaluated
against.

**What an operator or developer must know.**

- Do not change `threshold` to `NUMERIC` to match the column list; the float type is
  the decision, and changing it would break the alert evaluator and the API
  round-trip.
- The column is nullable only for an `absent` rule (`comparison = 'absent'`, used by
  `process.present`), which compares presence and has no numeric threshold. The check
  constraint `ck_alert_rules_threshold_required_unless_absent`
  (`comparison = 'absent' OR threshold IS NOT NULL`) confines the null to that
  comparison, so every `gt`/`lt` rule has a threshold and a missing threshold is never
  coerced to zero. Value bounds are validated per metric at the API boundary (percent
  0–100, bytes ≥ 0).
- Read and write the value as a float, never as `Decimal`.
