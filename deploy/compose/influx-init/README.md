# Why bucket and task creation lives in the backend, not in an init script

This directory holds no `docker-entrypoint-initdb.d` mount, no shell script, no `.flux` file
and no sidecar. The three InfluxDB buckets and the two Flux rollup tasks are created by the
backend at start-up, through `ensure_buckets()` and `ensure_tasks()` in
`backend/app/influx/client.py`, both idempotent and neither raising; the `backend` service in
`deploy/compose/docker-compose.yml` leaves the image entrypoint untouched. InfluxDB's setup
step creates the organisation, the admin token and `fleetview_raw`, and the backend adds the
other two buckets seconds later, so three buckets exist after the first start either way.

## Why InfluxDB's setup environment is not enough

The `influxdb` service in that file runs `influxdb:2.10.3` in setup mode
(`DOCKER_INFLUXDB_INIT_MODE`), taking the organisation, admin token, initial bucket and its
retention from `.env` (`DOCKER_INFLUXDB_INIT_ORG`, `DOCKER_INFLUXDB_INIT_ADMIN_TOKEN`,
`DOCKER_INFLUXDB_INIT_BUCKET`, `DOCKER_INFLUXDB_INIT_RETENTION`). That setup creates
exactly one bucket, once, against an empty volume, and never runs again: on a volume that
already exists, a changed `.env` silently keeps the organisation, token and bucket the
volume was created with. Nothing beyond that single bucket can be expressed there.

## Why the backend is the right owner

The derived buckets and both tasks need the token and bucket names the backend holds — it
is the only process given `FLEETVIEW_INFLUX_TOKEN` — and the backend must converge a wiped
or partially restored InfluxDB, not only a fresh one. `ensure_buckets()` and
`ensure_tasks()` run in the lifespan of `backend/app/main.py` and again on the `influx_tasks`
job every ten minutes in `backend/app/workers/scheduler.py`, so a bucket or task deleted by
hand comes back unaided and a failure only degrades storage in `GET /api/v1/system/health`.
A separate script would run twice — first boot and every restore — duplicating `BUCKET_SPECS`
in `backend/app/influx/client.py` and `backend/app/influx/tasks.py`.

## The buckets

| Bucket | Retention | Shard group |
|---|---|---|
| `fleetview_raw` | 30 days | 1 day |
| `fleetview_5m` | 180 days | 7 days |
| `fleetview_1h` | 730 days | 7 days |

At the 30-second cadence a series produces about 2,880 points a day, so one-day shards on
the raw bucket sit well clear of the 1,000-points-per-series guidance. The names come from
`FLEETVIEW_INFLUX_BUCKET_RAW`, `FLEETVIEW_INFLUX_BUCKET_5M` and
`FLEETVIEW_INFLUX_BUCKET_1H` through `backend/app/settings.py`, never hard-coded in the
client or the tasks.

## The rollup tasks

| Task | Schedule | Range | Aggregation | Direction |
|---|---|---|---|---|
| `raw_to_5m` | `every: 5m`, `offset: 1m` | `range(start: -5m)` | `aggregateWindow(every: 5m, fn: mean, timeSrc: "_start", createEmpty: false)` | raw to 5m |
| `5m_to_1h` | `every: 1h`, `offset: 5m` | `range(start: -1h)` | `aggregateWindow(every: 1h, fn: mean, timeSrc: "_start", createEmpty: false)` | 5m to 1h |

Each range covers the task's own `every` — inside a task `now()` is the scheduled instant,
which sits on the grid, so the range is the one complete window ending there and never the
partial slice of the window before it. `timeSrc: "_start"` stamps each stored point with the
start of the window it summarises, which is what lets `5m_to_1h` read one whole hour of
five-minute points. The offsets leave room for a late agent report without widening the
window: the task executes its offset after the scheduled instant while `now()` and the range
still end there. `raw_to_5m` is ensured before `5m_to_1h`, which has nothing to read until
the five-minute task has written.

## What start-up does to a volume that already exists

It creates what is missing and repairs what it can read: a missing bucket is created with
the retention and shard group above, an existing bucket whose readable retention or
shard-group seconds differ is patched to them in one update with a warning, a rollup task
whose body differs is rewritten, and one found paused is reactivated. A bucket name changed
in `.env` becomes a new, empty bucket — the old one and its points stay where they are,
because start-up never renames a bucket or moves data. Retention and shard-group values are
fixed in `BUCKET_SPECS`, not read from `.env`.

## What a wipe costs, and how recovery works

Removing the `influxdb-data` volume (compose prefixes it with the project name) loses the
metric history and the rollups and nothing else: alert history, incidents, audit,
configuration and every PostgreSQL-resident record survive, and alerting keeps working
because a report is evaluated before it is written. `make down` keeps the volume; dropping
every project volume takes `postgres-data` and `seed-data` with it. Locally the fixtures
regenerate metric history in minutes; after a restore the backend recreates what is missing.

The operator runbook, and the retention table it repeats, is in
[docs/operations.md](../../../docs/operations.md).
