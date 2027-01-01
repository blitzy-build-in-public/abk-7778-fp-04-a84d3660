# Fleetview operations

This document is the operator runbook for a running Fleetview control plane. It records
how long each store keeps what it holds and what is lost when a store is wiped
(`## Retention windows`), what must be backed up and how a restore is performed
(`## Backups and restore`), what to do for each failure an operator can meet
(`## Failure playbooks`), the procedures an operator runs day to day
(`## Routine procedures`), where the secrets live and how they stay out of exposure
(`## Secrets and exposure`), the scale the deployment is sized for and the limits that
bound it (`## Scale limits`), the capabilities deliberately left out of the product
(`## Out-of-scope limitations`), and the operational decisions and documented deviations
of the control-plane PostgreSQL schema that Fleetview applies through its Alembic
migrations (`## Database schema decisions`).

It deliberately does not describe automated backups, TLS termination or horizontal
scaling, because the product delivers none of them. Each is named where a reader would
otherwise expect it, and each appears in `## Out-of-scope limitations`.

## Related documents

- [docs/architecture.md](architecture.md) — the component topology, the trust boundary, the
  store split and why each concept lives in the store it does, the time-series model, the
  resolution rule that decides which bucket a chart read touches, and the background
  workers.
- [docs/api.md](api.md) — every endpoint, the error envelope, the WebSocket ticket flow
  with its heartbeat and close codes, the rate limits and the incident-window ceilings.
- [docs/agent.md](agent.md) — installing, configuring, upgrading and removing the agent,
  its token file, its spool under `state_dir`, the host privileges it requires and its own
  troubleshooting.
- [docs/acceptance.md](acceptance.md) — how to bring the composed stack up and reproduce
  every acceptance check, with the evidence each one leaves.
- [README.md](../README.md) — what the product is, the quick start and the map from each
  requested feature to what delivers it.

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
every 5 minutes, `5m_to_1h` every hour) fill the downsampled buckets. No worker deletes
metric points: a sample leaves the store when the bucket's own retention passes, and a
task that finds a missing bucket or task is re-ensured from the same definitions.

### PostgreSQL tables

| Table | Window | What the window keeps |
|---|---|---|
| `alert_instances` | 400 days | Resolved rows (`state = 'resolved'`); an open instance is live state and survives at any age |
| `alert_events` | 400 days | The whole table — the contractual record the SLA reports read |
| `host_status_events` | 400 days | Closed intervals (`ended_at IS NOT NULL`), measured from `ended_at`: an interval is kept until 400 days after it closed, because the SLA report reads the intervals overlapping its window and a long-lived interval that closed inside the window must survive; an open interval is the host's current state |
| `notification_deliveries` | 30 days | Rows stamped with `sent_at`; a row with a NULL `sent_at` ages out with its instance at 400 days |
| `notification_state` | 30 days | Rows stamped with `last_sent_at`; a dedup row older than the window can no longer suppress anything, and a NULL row ages out with its instance |
| `services_health_events` | 30 days | Older transitions only: the newest event of every service is kept at any age because it carries the service's current status, which `GET /services` reads from that row alone |
| `job_runs` | 30 days | The whole table, including the retention worker's own progress rows |
| `host_actions` | 180 days | The whole table |
| `deployments` | 180 days | Every row except the latest successful deployment of each host and target, which is kept at any age because it is the rollback target |
| `log_entries` | 14 days by default (`FLEETVIEW_LOG_RETENTION_DAYS`, 1–3650) | Whole day partitions: a partition is dropped once its day precedes `today − window`, so rows are never deleted individually and the boundary day is kept |

The shortest of the windows behind the incident timeline is the `deployments` one in the
table above — failed deployments are a timeline source — so `GET /api/v1/incidents`
refuses a window wider than that rather than answer with a timeline silently missing them,
and `GET /api/v1/reports/sla` keeps its wider window for availability and incident figures
while its `incidents` array — the same merge — covers only the newest span every timeline
source is retained for. The ceilings and the refusal's `max_days` detail are in
[docs/api.md](api.md).

These tables never expire, and the retention worker declares each with no window so the
never-expiring half of the contract is stated rather than implied: `users`, `sessions`,
`hosts`, `host_tokens`, `host_labels`, `log_sources`, `deployment_targets`,
`service_checks`, `alert_rules`, `alert_rule_overrides`, `alert_rule_state` and `services`.
`sessions` is on that list deliberately: an expired refresh row is refused at verification
whether or not the row is still present, so the worker leaves session rows to the operator.
The discovered-service inventory (`services`) is there for the same reason: a row is
current inventory rather than history, no code path deletes it by age, and it leaves the
database only with the host it belongs to (`ON DELETE CASCADE`).

**What the windows bound at read time.** The windows are also the ceilings on every read.
A chart read cannot reach past the bucket it reads, so the longest chart range is the
oldest bucket's window in the table above; a log query cannot reach past the configured
log-retention window, because the partition holding that day has been dropped; and the
report and timeline endpoints refuse a window wider than the tables they read retain.
Which bucket a chart read touches for a given range is the resolution rule in
[docs/architecture.md](architecture.md) (`### Read path: charts and the resolution rule`).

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
  tick records `job_runs.run_key = 'partition:<date>'` for the UTC day it acts on, so a
  repeat within the same UTC day does no create/drop work except repairing a day
  partition found missing beside the recorded row.
- **Metric buckets.** The three InfluxDB buckets enforce their own retention and shard
  groups; no worker deletes metric points.

### What is lost when a store is wiped

Why each concept lives in the store it does is the store-split argument in
[docs/architecture.md](architecture.md) (`## The store split`); this subsection states only
what is lost.

Wiping **InfluxDB** loses metric history and the rollups: charts and the availability
reconciliation are lost for the retention windows, while alert history, incidents, audit
and configuration survive and alerting keeps working because a report is evaluated before
it is written. The buckets and the two rollup tasks are recreated at the next backend
start by `ensure_buckets()` and `ensure_tasks()`, so the store converges without manual
steps and metric history resumes from the next report.

Wiping **PostgreSQL** loses identity, configuration, alert state and history, service
health history, availability intervals, deployments, audit and every stored log line;
metrics survive but become unattributable to names because their only host reference is
`host_id`. PostgreSQL is therefore the store that must be backed up, and recovery is a
restore of PostgreSQL plus a re-issuance of agent tokens; `## Backups and restore` gives
the procedure and says exactly when a token must be re-issued.

Wiping **both** leaves the state of a fresh checkout. The composed stack's deterministic
fixtures regenerate metric history in minutes, which is why the local environment can be
rebuilt from nothing — [docs/acceptance.md](acceptance.md) states what the fixtures write
and how a rebuild is verified.

## Backups and restore

Nothing in Fleetview performs backups. There is no schedule, no snapshot job and no
restore command in the product; the steps below are what an operator runs, and
`## Out-of-scope limitations` records the boundary.

### What must be backed up

**PostgreSQL is the store that must be backed up.** Everything that cannot be rebuilt
from the fleet lives there: identity and configuration, alert state and history, service
health history, availability intervals, deployments, audit and every stored log line
(`### What is lost when a store is wiped` above states what each store loses). One
logical dump of the `fleetview` database captures all of it:

| Part of the database | Why it is irreplaceable |
|---|---|
| `users`, `sessions`, `hosts`, `host_tokens`, `host_labels`, `log_sources`, `deployment_targets`, `service_checks`, `alert_rules`, `alert_rule_overrides`, `alert_rule_state`, `services` | Identity, configuration and alert state. These never expire, so nothing re-creates them. |
| `alert_instances`, `alert_events`, `host_status_events`, `notification_state`, `notification_deliveries`, `services_health_events`, `deployments`, `host_actions`, `job_runs` | Alert history and the contractual SLA record, deployment history, audit trail and worker progress (`job_runs` also carries the deployment idempotency rows). |
| `log_entries` (day partitions) | Every stored log line. In a normal deployment this is the largest part of a dump, bounded by `FLEETVIEW_LOG_RETENTION_DAYS`. |

**The secrets are in the environment, not the database.** `backend/app/settings.py`
reads every credential from the environment (`.env` under the composed stack) and none is
stored in PostgreSQL, so a dump alone cannot bring the control plane back. Keep the
environment file, or the deployment's secret store, beside the database backup:

- `FLEETVIEW_AGENT_TOKEN_PEPPER` is mixed into every agent token hash
  (`argon2id(pepper + token)`, stored in `host_tokens.token_hash`). Restoring with the
  same pepper keeps every issued agent token valid, so agents reconnect without
  re-enrolment. Restoring with a different pepper, or into an environment rebuilt without
  it, makes every stored hash fail verification: each host's token must then be re-issued
  (see `### Re-issuing an agent token` below).
- `FLEETVIEW_JWT_SECRET` signs the 15-minute access tokens. A different value invalidates
  every access token already issued; a client holding a live refresh cookie obtains a new
  one on its next refresh, and everyone else signs in again. The refresh sessions
  themselves live in `sessions` and come back with the dump.
- `FLEETVIEW_INFLUX_URL`, `FLEETVIEW_INFLUX_TOKEN`, `FLEETVIEW_INFLUX_ORG` and the three
  bucket names must match the InfluxDB the restored control plane will talk to; a token
  that no longer matches answers every write and query with `401`.
- `FLEETVIEW_DATABASE_URL` and the `POSTGRES_USER` / `POSTGRES_PASSWORD` / `POSTGRES_DB`
  values it must agree with; the SMTP settings (`FLEETVIEW_SMTP_HOST`, `_PORT`,
  `_STARTTLS`, `_USERNAME`, `_PASSWORD`, `_FROM`) and `FLEETVIEW_SLACK_WEBHOOK_URL`, which
  is itself the credential; `FLEETVIEW_LOG_RETENTION_DAYS`; and `FLEETVIEW_PUBLIC_URL`,
  which alert emails and Slack messages build their deep links from.
- The bootstrap administrator (`FLEETVIEW_BOOTSTRAP_ADMIN_EMAIL` and
  `FLEETVIEW_BOOTSTRAP_ADMIN_PASSWORD`) is read by the seed CLI only. It is not needed to
  restore a dump that already holds the administrator's row.

**Agent tokens live on the hosts.** The plaintext of each host's token exists only in the
agent's `/etc/fleetview/agent.token` (mode `0600`); the control plane holds the hash and
the last four characters. The token files are part of the fleet's configuration and stay
valid as long as the restored database and the same pepper are in force.

**InfluxDB need not be backed up.** It holds only metric samples and their rollups, which
age out within the windows above and are rebuilt from new reports: the backend recreates
missing buckets and both Flux rollup tasks at startup and every 10 minutes, and agents
refill the raw bucket within a report interval. Restoring InfluxDB is worth doing only to
keep metric history and the availability reconciliation; alert history, incidents, audit
and configuration are all in PostgreSQL.

### Taking a backup

The supported backup is a logical dump of the database. Under
`deploy/compose/docker-compose.yml` the database is the `postgres` service, its data lives
in the `postgres-data` volume, and the commands below use the same environment file as the
stack:

```bash
docker compose -f deploy/compose/docker-compose.yml --env-file .env \
  exec -T postgres pg_dump -U fleetview -d fleetview --format=custom \
  > fleetview-$(date -u +%Y%m%dT%H%M%SZ).dump
```

- `pg_dump` takes a consistent snapshot while the control plane keeps running; there is no
  need to stop the backend.
- `--format=custom` writes the compressed archive `pg_restore` reads below. Dumping the
  whole database rather than selected tables keeps foreign-key order and the partitioned
  `log_entries` table with its day partitions intact.
- The user and database are `POSTGRES_USER` and `POSTGRES_DB` (`fleetview` for both in
  `.env.example`), which must match the user and database in `FLEETVIEW_DATABASE_URL`.
- A filesystem snapshot of the `postgres-data` volume is only safe with PostgreSQL
  stopped; a logical dump is taken online and is the form the restore below expects.
- A dump holds every credential hash and every stored log line, so store it with the same
  care as the environment file. It does not contain the environment itself, which must be
  backed up separately.

### Restoring

1. **Stop the control plane.** `docker compose -f deploy/compose/docker-compose.yml
   --env-file .env stop backend`. Agents keep running and spool their reports (64 MB per
   host, oldest dropped first) while the backend is down; the same applies to the
   simulated hosts in the composed stack.
2. **Restore the database.** Start only the database and wait for it to report healthy
   (`docker compose ... up -d postgres`), then clear the schema and load the dump as the
   database's owner (`POSTGRES_USER`):

   ```bash
   docker compose -f deploy/compose/docker-compose.yml --env-file .env \
     exec -T postgres psql -U fleetview -d fleetview \
     -c 'DROP SCHEMA public CASCADE' -c 'CREATE SCHEMA public'
   docker compose -f deploy/compose/docker-compose.yml --env-file .env \
     exec -T postgres pg_restore -U fleetview -d fleetview --no-owner \
     < fleetview-<timestamp>.dump
   ```

   Dropping and recreating the `public` schema clears whatever the database still holds —
   a partly lost volume, or the empty schema the `postgres` image creates on first boot —
   without dropping the database itself, and the restore then runs with no `--clean` pass.
   `--clean --if-exists` over a populated database is not equivalent: PostgreSQL refuses to
   drop a partition's inherited primary-key constraint, so `pg_restore` reports that error
   even though the rows land. Run the restore before the backend starts: the backend
   migrates and serves on its own startup.
3. **Restore the environment.** Put back the `.env` values (or the deployment's secret
   store) that were in force when the dump was taken — above all
   `FLEETVIEW_AGENT_TOKEN_PEPPER`, `FLEETVIEW_JWT_SECRET`, `FLEETVIEW_DATABASE_URL` and
   the `FLEETVIEW_INFLUX_*` group. A changed pepper turns every host's valid token into an
   authentication failure, and a changed JWT secret invalidates every access token already
   issued (a client with a live refresh cookie refreshes on its own; everyone else signs
   in again).
4. **Start the control plane.** `docker compose ... up -d backend`. On start the backend:

   - runs `alembic upgrade head` in its image entrypoint, so a dump taken at an older
     schema revision is migrated to the running code's head before the API serves. A dump
     whose recorded revision is newer than the running image cannot be upgraded: restore
     it with the image that produced it;
   - probes PostgreSQL and creates any missing InfluxDB bucket and Flux rollup task, so a
     fresh InfluxDB converges without a manual step;
   - reconciles open uptime intervals that the outage left open against `hosts.status`;
   - starts the notification workers and the scheduler, whose jobs each run their first
     tick immediately.
5. **Verify.**
   - `curl -s http://localhost:8000/healthz` answers `200` with `database.ok: true` and
     `workers.ok: true` (`503` with `detail: "database unreachable"` while PostgreSQL is
     still unreachable; see `## Failure playbooks`).
   - `GET /api/v1/system/health` (any signed-in user) reports the same five components —
     `database`, `influx`, `agent_channels`, `workers`, `static_bundle`.
   - `GET /api/v1/hosts` shows the hosts reporting again. Agents reconnect on their own
     and flush the spool oldest-first; a retried report is a duplicate on
     `(host_id, sequence)`, so it is not evaluated again and its samples still land at
     their original `collected_at`.
6. **Re-issue agent tokens only where the old ones can no longer verify** — the pepper
   changed or was lost, or a host's `host_tokens` row is missing (see `### Re-issuing an
   agent token`).

**What a restore does not bring back.** Everything written after the dump was taken:
reports, alerts, log lines, deployments, audit rows, and any change to users, hosts or
rules since. Metric points are back only if the InfluxDB volumes were restored too;
otherwise the buckets are recreated and metric history starts from the next report. The
in-process state listed in `## Failure playbooks` (`### What a control-plane restart loses
and keeps`) is not in the dump either — a restore is a restart.

### Re-issuing an agent token

1. `POST /api/v1/hosts/{id}/token` (admin) mints a new 32-byte token, rewrites the host's
   single `host_tokens` row in place (new hash, new last four characters, `revoked_at`
   cleared), resets the host's authentication-failure count and returns
   `{"agent_token": "..."}` exactly once — the plaintext is never readable again. A host
   the revocation left `auth_failed` returns to `pending` — where a new host starts and
   its next accepted report takes it to `up` — while a `disabled` host stays `disabled`
   until `PATCH /api/v1/hosts/{id}` with `disabled: false`.
2. Write the plaintext into the host's `/etc/fleetview/agent.token` (mode `0600`) with
   whatever host-side tooling owns that file, then bring the agent back:
   `systemctl reset-failed fleetview-agent && systemctl start fleetview-agent`. The agent
   exited 1 on the refused token, so its crash loop has normally reached the unit's start
   limit — 5 starts in 60 s — which a plain `systemctl restart` cannot pass until the
   minute has elapsed; [docs/agent.md](agent.md) carries the same procedure. In the
   composed stack a simulated host installs its token from `/seed/<host-name>.token` in
   the `seed-data` volume, which is read-only inside the container, so a token re-issued
   for a simulated host is minted and written there in one run by the CLI in the `seed`
   service — the service that mounts the volume — instead of by step 1:
   `python -m app.cli rotate-token sim-host-a --seed-dir /seed`. Restart the host's
   container afterwards to install it; `### Rotate an agent token` carries both commands
   in full.
3. Until the host presents the new token, its requests answer `401`; five consecutive
   failures revoke the row again (`revoked_at` set, host marked `auth_failed`).

## Failure playbooks

Each playbook names what an operator sees, what the control plane does meanwhile, and what
to do. The signals are the same in any deployment: `GET /healthz` for readiness,
`GET /api/v1/system/health` for a signed-in caller, the dashboard's screens, the rows in
PostgreSQL and the backend's JSON log lines. No failure is silent: every background job's
failure — the nine scheduled loops and the notification dispatcher —
is reported in `GET /api/v1/system/health`, every delivery failure is recorded in
`notification_deliveries`, every store failure has its own health detail, and an
unreachable store, host or daemon reads differently on the dashboard.

### PostgreSQL is unreachable

**Symptoms.** `GET /healthz` — the one endpoint that needs no sign-in — answers `503` with
`database: {"ok": false, "detail": "database unreachable"}`, which is what fails the
backend container's healthcheck. Every authenticated request, `GET /api/v1/system/health`
included, answers the uniform error envelope with `503` and code `storage_unavailable`,
because the user row the authentication dependency reads lives in PostgreSQL too; the two
agent ingest routes (`POST /api/v1/agent/reports`, `POST /api/v1/agent/logs`) answer the
same `503` so the agent keeps its report or batch and retries, and the dashboard shows
those failures. The two unauthenticated auth routes (`POST /api/v1/auth/login`,
`POST /api/v1/auth/refresh`) answer the same `503` with code `storage_unavailable`: each
classifies an unreachable store around its own lookups and session write, so a store outage
leaves every route with the same answer and no route answers `500 internal_error` for it.

**What the control plane does meanwhile.** A backend that starts with PostgreSQL
unreachable stays up so the readiness probe can say why: it skips only the startup uptime
reconciliation, starts the notification workers regardless — the dispatcher touches no store
until it has a delivery to attempt, so it delivers on its own once PostgreSQL answers and
never needs a restart — and starts the scheduler, whose database-backed jobs record a
`last_error` when a tick fails and clear it on the first tick that succeeds. No report is
ingested, so no alert is evaluated and no availability interval changes; agents receive
errors and spool their reports (64 MB per host, oldest dropped first) while retrying with
backoff.

**Action.**
1. Check the store: `docker compose -f deploy/compose/docker-compose.yml --env-file .env ps
   postgres`, then `docker compose ... exec postgres pg_isready -U fleetview -d fleetview`.
2. If the container is down, read its log (`docker compose ... logs postgres`), check that
   the `postgres-data` volume has space, and confirm `POSTGRES_USER`,
   `POSTGRES_PASSWORD` and `POSTGRES_DB` agree with `FLEETVIEW_DATABASE_URL`.
3. If the volume is lost, follow `## Backups and restore`. A restore taken after the
   outage began loses everything written since the dump.
4. When PostgreSQL answers again, the backend's connection pool reconnects without a
   restart, the `uptime_closer` and notification workers recover on their own, and every
   job's `last_error` clears on its next successful tick. If the container was replaced,
   restart the backend so the startup pass runs again — InfluxDB bootstrap and the startup
   uptime reconciliation: `docker compose ... restart backend`.
5. Agents flush their spool oldest-first. A retried report is a duplicate on
   `(host_id, sequence)`: it is not re-evaluated — so a retry cannot advance a breach count
   twice — and its samples are still written at their original `collected_at`.

**Afterwards.** A host silent for three report intervals was marked `down` (90 s at the
default 30 s interval), with its `down` interval opening at
`last_report_at + 3 × interval`; the incident timeline shows `host_down`, and the same
transition opened the synthetic `host_down` alert instance for the outage, which the
alerts page lists and whose notification the alert channels delivered. The next accepted
report marks the host `up`, closes the interval and resolves that alert instance.

### InfluxDB is unreachable

**Symptoms.** `GET /api/v1/system/health` and `GET /healthz` report
`influx: {"ok": false, "detail": "storage_unavailable"}`; chart and metric requests answer
the `storage_unavailable` error code and `POST /api/v1/agent/reports` answers `503`;
`/healthz` still answers `200`, because readiness gates on PostgreSQL alone. Alerting,
notifications, logs, audit and configuration are unaffected.

**What the control plane does meanwhile.** Ingest evaluates the report in hand and commits
the evaluation, discovery, host row and availability interval before it writes the
samples, so alerts and notifications continue through the outage; the write fails, ingest
answers `503`, and the agent spools and retries the same report. A bucket or rollup task
that could not be ensured reports storage degraded the same way, even while the server
itself answers its health check.

**Action.**
1. Check the store: `docker compose ... ps influxdb`, then `curl -s
   http://127.0.0.1:8086/health` on the host (inside the compose network,
   `http://influxdb:8086/health`), which answers `{"status":"pass"}` when the server is up.
2. Confirm `FLEETVIEW_INFLUX_URL`, `FLEETVIEW_INFLUX_TOKEN` and `FLEETVIEW_INFLUX_ORG`
   match the instance (`DOCKER_INFLUXDB_INIT_ORG` and `DOCKER_INFLUXDB_INIT_ADMIN_TOKEN`
   in the local stack), and that the `influxdb-data` and `influxdb-config` volumes exist.
3. Once the server answers, the `influx_tasks` job (at startup and every 10 minutes)
   recreates any missing bucket and both Flux rollup tasks, and the next successful
   bootstrap clears the recorded failure; `docker compose ... restart backend` runs the
   startup pass immediately.
4. Spooled reports drain on their retry and their samples land at the original
   `collected_at`. Metric points that fell outside the bucket retentions are gone.

**Data loss.** Metric history and the rollups for the retention windows, as
`### What is lost when a store is wiped` states. If InfluxDB was wiped, buckets and tasks
are recreated and metric history starts again from the next report: the 5m and 1h rollups
only cover points written after the wipe.

### A host is degraded or down

**Symptoms.** The host shows `degraded` after 1.5 report intervals without an accepted
report (45 s at the default 30 s), then `down` at three intervals (90 s);
`host_status_events` gets a closed `up` interval and an open `down` interval starting at
`last_report_at + 3 × interval`; `GET /api/v1/incidents` shows `host_down`. The same
transition opens a synthetic `host_down` alert instance (`alert_instances` and its
`alert_firing` event) against the system-owned `Host down` rule, which is why the Alerts
page and the banner show it, the configured channels are notified, and the SLA report
counts one incident for the outage; a control-channel disconnect that finds the reports
already silent past the threshold opens the interval and the alert the same way, with
`agent_disconnected` as the interval's recorded cause. A host whose token was revoked
reads `auth_failed`.

**Diagnosis.**
1. On the host: `systemctl status fleetview-agent` and `journalctl -u fleetview-agent -n
   100`; the composed stack runs the same binary in its simulated hosts, so `docker
   compose ... logs sim-host-a` applies there.
2. The backend's answer to the agent's requests: `401` is an authentication failure. Five
   consecutive failures revoke the host's `host_tokens` row (`revoked_at` set) and mark
   the host `auth_failed`; the revocation is durable, so restarting the backend does not
   clear it.
3. `GET /api/v1/system/health` reports `agent_channels.detail` as the number of connected
   control channels (for example `3 connected`). A host missing from that count has no
   control channel: terminal, container actions and deploys answer `agent_offline` while
   its metrics may still flow (next playbook).
4. Check the agent's configuration on the host (`/etc/fleetview/agent.yaml`):
   `backend_url`, `host_id`, `token_file` and `report_interval`.

**Action.**
1. Fix the host's reachability or the agent process and restart the agent
   (`systemctl restart fleetview-agent`). A unit whose crash loop has already reached the
   start limit refuses that restart, so clear the failed state first:
   `systemctl reset-failed fleetview-agent && systemctl start fleetview-agent`.
2. If the token was revoked or lost, re-issue it: `POST /api/v1/hosts/{id}/token` returns
   the new `agent_token` once; write it to the host's `/etc/fleetview/agent.token`, then
   `systemctl reset-failed fleetview-agent && systemctl start fleetview-agent`, because
   the agent exits 1 on the refused token and its crash loop has normally reached the
   start limit.
3. The next accepted report marks the host `up`, closes the `down` interval and resolves
   the synthetic `host_down` alert instance, and its alert rules are evaluated again from
   that report: a silent host's metric alerts were left intact but not re-evaluated. A
   control-channel connect resolves the open host_down instance as well, so an alert
   never outlives the interval it started with.

### The control channel is down while metrics still flow

**Symptoms.** Charts and host status update, but opening a terminal, a container action
or a deploy fails with `agent_offline` (`503`), or the terminal reports that the connection
closed; `agent_channels` in `GET /api/v1/system/health` shows fewer connections than hosts.

**How the channel behaves.** The control plane pings each agent every 20 s, the
`agent_channels` job closes a connection silent for 30 s, and a dead channel is detected
within 10 s of that. The close codes and what each one means are in
[docs/api.md](api.md) (the streaming table): a backend shutdown makes the agent reconnect
with backoff, while an authentication failure makes it stop and log rather than retry in a
storm. On the agent the two channels are independent: ingest (HTTPS) keeps working while
the control channel (WSS) is down, and the dashboard shows exactly that split.

**Action.**
1. Confirm the token: a host marked `auth_failed` has a revoked token and needs
   `POST /api/v1/hosts/{id}/token` (see the previous playbook).
2. Restart the agent once the cause is fixed; it reconnects and registers its host id
   again.
3. A deployment in flight when the backend stopped is recorded `failed` with the marker
   `deployment cancelled on shutdown`; a run left `running` by a backend that crashed is
   closed `failed` with `deployment interrupted: the control plane restarted while the run
   was in flight` when its stream is read. Roll back to the previous commit with
   `POST /api/v1/deployments/{id}/rollback`, which records a new `rollback` row and
   redeploys the previously recorded commit.

### Alerts fire but no notification is delivered

**Symptoms.** An alert instance is `firing` and visible in the dashboard, but no email
reached the recipients and no Slack message arrived.

**Diagnosis.**
1. `GET /api/v1/settings/channels` (admin) reports `{email: {enabled, from}, slack:
   {enabled}}`. Email is enabled only when `FLEETVIEW_SMTP_HOST` and `FLEETVIEW_SMTP_FROM`
   are set; Slack only when `FLEETVIEW_SLACK_WEBHOOK_URL` is set. A channel left unset is
   disabled with a startup warning, and each rule's own `channels` list decides which
   channels it notifies.
2. `notification_deliveries` holds one row per delivery with `channel`, `recipient`,
   `status` (`queued`, `sent`, `failed`), `attempts`, `error`, `sent_at` and `latency_ms`;
   a suppressed repeat writes no delivery row — it only increments
   `notification_state.suppressed_count` (item 3), and the column's CHECK still permits the
   unused `suppressed` value. The backend log carries `notification delivery <id> on
   <channel> failed after N attempt(s): <error>` lines, with no secret and no recipient
   address in the text.
3. `notification_state` holds the dedup decision for each `(instance, channel)`: a repeat
   is suppressed until `last_sent_at` plus the rule's `repeat_interval_seconds` (default
   3600) passes or the instance's state changes, and `suppressed_count` rises while it is.
   Rising suppressions with `sent` rows are dedup working, not a failure.

**How delivery behaves.** Each channel has its own bounded queue (100 jobs) and its own
worker: a 10 s per-attempt timeout, up to 3 attempts with 1 s / 2 s / 4 s backoff plus
jitter, `429` answers honoured through `Retry-After`, Slack posts serialised, and a
circuit breaker that opens after 5 consecutive failures for 60 s. A delivery attempted
while the breaker is open is recorded `failed` with `circuit_open`; a delivery whose
channel queue is full is recorded `failed` with `queue_full`. An HTTP 4xx refusal other
than `429` (a bad recipient or payload) and an SMTP 5xx answer are permanent and are not
retried; a timeout, `429`, an HTTP 5xx and an SMTP 4xx are retried. A failing SMTP relay
never delays Slack or the other
way round, and evaluation never waits for delivery. On a clean shutdown the queued
deliveries are marked `failed` with `shutdown`, so an operator sees what was not sent.

**Action.**
1. Correct the channel configuration in the environment (`.env`) and restart the backend:
   settings are validated once at startup.
2. A failed row is not sent again automatically; the next state change, or the next
   repeat once `repeat_interval_seconds` has elapsed, notifies again.
3. In the local stack, Mailpit exposes captured messages at `http://localhost:8025` and
   the Slack stub records posts on port 8099.

### A background job is failing

**Symptoms.** `GET /api/v1/system/health` reports `workers.ok: false` with `detail`
naming the failing jobs (for example `failing jobs: retention`), and each failing job's
`last_error` carries the failure text with credentials already redacted and cut at 300
characters; `GET /healthz` reports the same `workers` `ok` and `detail` with an empty
`jobs` list, so a failing job is still named in the unauthenticated probe's detail while
no job's error text leaves the process without a token. The backend log carries a
`Background job <name> failed: ...` line for each failing tick.

**How a job behaves.** A failing tick never stops its loop: the error is recorded, the
loop sleeps until its next tick and retries, and the next successful tick clears
`last_error` and moves `last_run_at`. One job cannot delay or cancel another. Each of the
nine scheduled loops runs its first tick immediately at startup.

The `notifications` row is one of the jobs with no tick of its own: it is the
notification dispatcher, whose per-channel workers `app.services.notifications.start()`
owns and which the backend starts at startup whether or not PostgreSQL answered, because
the dispatcher's per-channel loops retry their queue reads until the store returns. Its
`last_error` is the dispatcher's detail sentence naming every problem found, and its
`last_run_at` is the most recent failure time — `null` until the dispatcher has failed —
because a queue consumer has no tick to stamp. The other two are the ingest stages
`ingest_evaluation` and `ingest_discovery`, which run inside each accepted report's own
savepoint; their `last_run_at` is the last report the stage completed and their
`last_error` is the redacted text of the last savepoint failure, published for three
minutes after it and `null` once it has passed.

| Job | Cadence or trigger | What a failure means and what to do |
|---|---|---|
| `liveness` | 15 s | A host's status transition failed; its own savepoint rolled back, so the rest of the fleet was still classified and that host keeps its previous status. The next 15 s tick retries it. The cause is almost always PostgreSQL; fix the store named in `last_error`. |
| `evaluation` | 15 s | The alert sweep over stored rule state is not running; on-ingest evaluation still runs. Fix the cause named in `last_error`. |
| `topology` | 30 s | The snapshot could not be rebuilt. The previous snapshot is kept and `GET /api/v1/topology` reports `stale: true`; nothing is lost. Fix the cause named in `last_error`. |
| `log_partitions` | 1 h | See `### Logs stop landing or search is missing today's lines`. |
| `retention` | 1 h | A table's delete failed; its own savepoint rolled back, so the other tables were still pruned. The failed table is recorded `failed` in `job_runs` and the next hourly tick retries it. |
| `influx_tasks` | 10 min | Bucket or rollup-task bootstrap failed; storage is reported degraded (`influx.detail: "storage_unavailable"`) rather than the job failing. Fix InfluxDB. |
| `agent_channels` | 10 s | Dead control channels are not being reaped. Fix the cause named in `last_error`. |
| `housekeeping` | 1 min | Expired stream tickets are not purged and idle terminal sessions are not closed. Fix the cause named in `last_error`. |
| `uptime_closer` | 1 min | Orphaned open availability intervals are not being repaired, so a status change whose report was lost can count availability wrongly until the next restart. The next 60 s tick retries it; fix the cause named in `last_error`. |
| `ingest_evaluation` | Inside each accepted report (no tick) | Alert evaluation is failing inside its savepoint: breach counts do not advance and alerts on the reports in hand do not fire, while ingest still answers `202`. The burst is in `job_runs` (`job='ingest_evaluation'`) and the log carries one `ERROR` record per minute naming the job. Fix the cause named in `last_error`; the entry clears three minutes after the last failure. |
| `ingest_discovery` | Inside each accepted report (no tick) | Service discovery is failing inside its savepoint: the discovered-service inventory and health history stop updating for the reports whose discovery failed, while ingest still answers `202`. The burst is in `job_runs` (`job='ingest_discovery'`) and the log carries one `ERROR` record per minute naming the job. Fix the cause named in `last_error`; the entry clears three minutes after the last failure. |
| `notifications` | Queue consumer, continuous | The notification dispatcher is degraded: an enabled channel has no running worker (the dispatcher was never started or its task ended), a channel's circuit breaker is open after five consecutive failures, or a delivery failed. `last_error` names which. Read the failed rows in `notification_deliveries`, fix the cause — usually the SMTP relay or the Slack webhook — and restart the backend if a channel's worker is not running. |

A job that fails because PostgreSQL is unreachable clears its `last_error` on the first
tick that succeeds after the store returns. `notifications` clears on the next successful
delivery on each failing channel, because the dispatcher's last-failure record is per
channel.

### Logs stop landing or search is missing today's lines

**Symptoms.** The agent is tailing a configured source and shipping batches, but
`GET /api/v1/logs` shows no new lines for the day; or the `log_partitions` job carries a
`last_error`.

**Cause and behaviour.** `log_entries` is partitioned by day and a line can only land in
a partition that exists. The `log_partitions` worker runs hourly: it creates tomorrow's
partition ahead of midnight, drops the partitions whose day has fallen past
`FLEETVIEW_LOG_RETENTION_DAYS`, and repairs today's partition when it has gone missing —
a repair is logged loudly. It records `job_runs.run_key = 'partition:<date>'` for the UTC
day it acts on, so a repeat inside the same UTC day does no create/drop work except
repairing a day partition found missing beside the recorded row. A tick that fails
part-way rolls its partition change back, commits a redacted `failed step=… day=…` marker
in that row, and retries on the next hourly tick. Rows for a day whose partition has been
dropped by retention cannot be inserted again: the drop is the retention enforcement, not
a fault.

**Action.**
1. Read the failing job's `last_error` in `GET /api/v1/system/health`.
2. Restart the backend to run every job's first tick immediately
   (`docker compose ... restart backend`).
3. Check the host's sources (`GET /api/v1/hosts/{id}/log-sources`) and the agent's
   `allowed_roots`: the agent opens only paths inside its configured roots and follows
   rename-and-create rotation and truncation, persisting its positions so a restart
   resumes instead of re-shipping a file.

### A deploy or rollback fails

**Symptoms.** The deployment row is `failed`, with the streamed output in
`output_excerpt`; or the request itself answered `agent_offline` (`503`).

**Causes an operator meets.**
- `agent_offline`: the host has no control channel (see `### The control channel is down
  while metrics still flow`).
- `systemd_unavailable`: the target is `service_kind=systemd` but the host has no systemd
  (a container, or a non-systemd host). Configure the target as `compose`, as the
  simulated hosts are.
- `repo_path_unavailable`: the target's `repo_path` is not a directory on this host — the
  checkout is missing, its filesystem is not mounted, the path names a file, or a symlink on
  it leads nowhere. The run refused before any git work, so the checkout was left as it was;
  create the checkout, mount it, or correct the target's `repo_path`.
- A git step or the service restart failed: the failure is in the streamed output and the
  deployment is recorded `failed`; the pre-deploy commit is retained as the rollback
  target.

**Action.** Read the streamed output and fix the cause on the host (repository state,
credentials, unit). To return to the previous revision,
`POST /api/v1/deployments/{id}/rollback` — always available, because the latest
successful deployment of each host and target is kept at any age — records a new
`kind=rollback` row and redeploys the previously recorded commit. A deploy is idempotent
per request id, so a retried request cannot restart the service twice.

### A terminal session ends unexpectedly

**Behaviour.** Terminal sessions live in the backend's process memory. A backend restart
closes every session by design, and the agent's orphaned-PTY reaper closes any stream
whose pings have stopped within 30 s, so no shell is left behind. A host or agent restart
closes the browser socket and the terminal reports that the host restarted instead of
pretending to be connected. A session is closed after 15 minutes without a frame
(`PTY_IDLE_TIMEOUT_SECONDS = 900`), at its hard maximum — 8 hours by default
(`FLEETVIEW_PTY_MAX_SESSION_SECONDS`, an integer from 60 to 604800) — and by the
housekeeping tick when it finds it idle; at most two sessions may be open per host, and a
third is refused with `conflict` and `details.max_sessions = 2`.

**Action.** Open a new session. The `host_actions` audit row records the actor, host,
action, result, arguments summary and duration of the closed session; the session's
keystrokes are never recorded.

### The backend refuses to start

**Symptoms.** The process exits during startup with a message naming an environment
variable, and the container restarts in a loop.

**Cause.** `backend/app/settings.py` validates every key once at startup and refuses an
unusable one instead of failing at first use: `FLEETVIEW_JWT_SECRET` and
`FLEETVIEW_AGENT_TOKEN_PEPPER` are required and at least 32 characters;
`FLEETVIEW_DATABASE_URL` must be a `postgresql+asyncpg://` URL; `FLEETVIEW_SMTP_FROM` is
required whenever `FLEETVIEW_SMTP_HOST` is set; an unparsable `FLEETVIEW_INFLUX_URL` or
`FLEETVIEW_PUBLIC_URL`, a `FLEETVIEW_LOG_RETENTION_DAYS` outside 1–3650, a
`FLEETVIEW_PTY_MAX_SESSION_SECONDS` outside 60–604800, a
`FLEETVIEW_SLACK_WEBHOOK_URL` that is neither `https` nor a loopback or private-network
`http` URL, and one bootstrap-administrator variable set without its pair are refused the
same way. Error messages name the variable and never echo a secret value.

**Action.** Correct the value in `.env` (or the deployment's secret store) and restart the
container. A store that is merely unreachable does not stop the process — it starts and
reports the outage through `/healthz`.

### The topology graph is empty or stale

**Behaviour.** The topology snapshot is derived, memory-only state: the `topology` job
rebuilds it every 30 s from the inventories the hosts' reports carry and the `hosts` rows.
A failed refresh keeps the previous snapshot and `GET /api/v1/topology` reports
`stale: true` rather than an empty graph. Right after a backend restart the hosts appear
with their nodes marked `stale` and empty ports until they report again, and
`GET /api/v1/topology` answers `stale: true` until every reporting host's inventory has
arrived — up to one report interval plus one 30 s tick. The `topology` job records no
failure for that window: those ticks succeeded.

**Action.** If `stale` persists, or the `topology` job's `last_error` is raised (usually
PostgreSQL), the refresh itself is failing. A `stale: true` right after a restart is
expected and clears once the hosts have reported and a refresh tick has run.

### What a control-plane restart loses and keeps

The backend keeps no state on disk except through PostgreSQL and InfluxDB, so a restart —
planned, a crash or a redeploy — loses and keeps exactly this:

**Lost on restart.**
- Dashboard stream subscriptions: clients reconnect and resubscribe (the close code is in
  [docs/api.md](api.md)).
- Stream tickets (60 s, single-use) and the notification queues: a clean stop marks queued
  deliveries `failed` with `shutdown`, a crash leaves those rows `queued`.
- Terminal sessions: the agent's PTY reaper closes each one within 30 s.
- Rate-limit token buckets, and the ingest dedupe window (64 sequences per host,
  process-local).
- The topology snapshot, rebuilt by the next refresh tick once hosts report.
- In-flight deployment runner tasks: each is recorded failed (see
  `### The control channel is down while metrics still flow`).

**Kept, because it is in PostgreSQL or InfluxDB.** Alert rule state and breach counts
(`alert_rule_state`), open alert instances, availability intervals (open intervals left
behind are reconciled at startup), notification dedup (`notification_state`) and delivery
rows, deployments, audit rows, configuration, users and sessions, stored log lines, metric
samples and rollups.

## Routine procedures

Each procedure runs from the repository root and ends with a check that says whether it
worked. The endpoint examples use `$API` and `$TOKEN` as placeholders for the control
plane's base URL (`FLEETVIEW_PUBLIC_URL`) and a signed-in user's access token; request and
response shapes, roles and error codes are in [docs/api.md](api.md). Bringing the composed
stack up and reproducing the acceptance suite are in
[docs/acceptance.md](acceptance.md).

### Bring the stack up, down or re-seeded

1. Start from a clean checkout: `cp .env.example .env && make up`. `make up` creates
   `.env` from the template when it is missing, builds the agent, the SPA and the backend
   image, starts the eight long-running services and runs the one-shot seed job as part of
   that chain, so the simulated hosts start with tokens that already exist.
2. Re-run the seed job alone: `make seed`. It is idempotent, leaves the running services
   alone, and its exit code is the signal — a non-zero exit fails `make verify`
   immediately.
3. Stop the stack: `make down`. The `postgres-data`, `influxdb-data`, `influxdb-config`
   and `seed-data` volumes stay, so the next `make up` resumes instead of starting from
   nothing. Dropping the volumes is a wipe — see `### What is lost when a store is wiped`.
4. Verify the stack end to end: `make verify`. It does three things in order. It waits for
   all eight long-running services to report `running healthy` and for the seed job to have
   exited zero, failing immediately with the seed job's log when that exit was non-zero.
   It then probes the published health signals from this host — `GET /healthz` on the
   backend, `GET /api/v1/info` on Mailpit, `GET /_health` on the Slack stub, and
   `pg_isready` inside `postgres` — and fails the run when one of them does not answer
   within `STACK_WAIT` (90 s by default), so a container that is healthy inside the network
   but unpublished cannot pass. Only then does it run the end-to-end suite; `E2E_PATHS`
   narrows the run to one module.

**Check.** `curl -s $API/healthz` answers `200` with every component `ok`, and
`curl -s -H "Authorization: Bearer $TOKEN" $API/api/v1/hosts` lists the seeded hosts as
`up`.

### Confirm the deployment is healthy

1. `GET $API/healthz` — the unauthenticated readiness probe. It reports `database`,
   `influx`, `agent_channels`, `workers` and `static_bundle` separately and answers `503`
   only while PostgreSQL is unreachable.
2. `GET $API/api/v1/system/health` — the signed-in view of the same components, with
   `workers.jobs` naming every job and its `last_error`.
3. `GET $API/api/v1/hosts` — each host `up`, with a `last_report_at` no older than a
   couple of report intervals and an `open_alerts` count you can explain.

**Check.** All three answer `200`, no component reports `ok: false`, and no host is
`degraded`, `down` or `auth_failed`.

### Rotate an agent token

1. Mint the new token: the host tokens panel on the admin-only Settings screen, or
   `POST $API/api/v1/hosts/{id}/token` as an `admin`. The plaintext is returned once and is
   never readable again.
2. Write it into the host's `/etc/fleetview/agent.token` at mode `0600`, owned by
   `fleetview`, then bring the agent back:
   `systemctl reset-failed fleetview-agent && systemctl start fleetview-agent`. The agent
   exited 1 on the refused token, so its crash loop has normally reached the unit's start
   limit — 5 starts in 60 s — which a plain `systemctl restart` cannot pass until the
   minute has elapsed. The file, its owner and the restart are in [docs/agent.md](agent.md).
3. The old token stops working at the next request. A host left presenting it answers
   `401`, and five consecutive rejections revoke the token again and mark the host
   `auth_failed`.

**A simulated host.** In the composed stack a simulated host installs its token from
`/seed/<host-name>.token` in the `seed-data` volume, which is mounted read-only inside the
container, so a rotation there replaces steps 1 and 2 with one CLI run in the `seed`
service — the service that mounts the volume — and a restart of the host's container:

```bash
docker compose -f deploy/compose/docker-compose.yml --env-file .env \
  run --rm --entrypoint python seed \
  -m app.cli rotate-token sim-host-a --seed-dir /seed
docker compose -f deploy/compose/docker-compose.yml --env-file .env restart sim-host-a
```

`rotate-token` mints the new token, rewrites the host's `host_tokens` row and writes
`/seed/sim-host-a.token` in the one run, and the restarted host installs the newer seed
copy. A plaintext written into the container's `/etc/fleetview/agent.token` instead of
the seed file also survives a restart: `deploy/simhost/entrypoint.sh` keeps an installed
token file unless the seed copy is newer than it. A later `make seed` re-issues the token
whenever the seed file no longer verifies against the stored digest, rewriting the row and
the seed file together; restart the host's container to pick that value up.

**Check.** `GET $API/api/v1/hosts` shows the host back `up`; `### A host is degraded or
down` covers a host that stays `auth_failed`.

### Add, disable or remove a host

1. `POST $API/api/v1/hosts` (admin) creates the record and returns the agent token once —
   it is never readable again, so put it on the host immediately.
2. `PATCH $API/api/v1/hosts/{id}` with `{"disabled": true}` — or the disable action on the
   Settings screen's host tokens panel — takes the host out of service without deleting
   its history; `{"disabled": false}` returns it to the status its last availability
   interval records, or `pending` when it never had one.
3. `DELETE $API/api/v1/hosts/{id}` (admin) revokes the token, closes any live channel and
   cascades every host-scoped row — labels, log sources, deployment targets, service
   checks, overrides, alert state and deployments. **The metric series are not deleted:**
   they stay in InfluxDB until their bucket's retention passes (`## Retention windows`)
   and are unreachable from the API, because no host row names them any more.

**Check.** `GET $API/api/v1/hosts` no longer lists a removed host, and its agent logs an
authentication failure within one report interval.

### Change a threshold or add a per-host override

1. `PATCH $API/api/v1/alert-rules/{id}` (admin) edits a rule — threshold, breach count,
   target, channels, recipients, repeat interval or `enabled`.
2. `PUT $API/api/v1/alert-rules/{id}/overrides/{host_id}` (admin) sets that rule's
   `threshold`, `consecutive_breaches`, `target` or `enabled` for one host. Only the
   members the body carries are written, and an explicit `null` returns a member to the
   rule's own value.
3. Both take effect on the next evaluation of the rule for that host and never
   retroactively: the 15-second evaluation sweep re-judges the value it already holds
   against the rule's current definition, so a lowered threshold can promote a pending
   instance to firing and a raised one can resolve an open one, without counting a fresh
   breach.

**Check.** `GET $API/api/v1/alert-rules` returns the rule with its overrides, and the next
evaluation moves the instance as the new value implies.

### Silence an alert rather than exclude a maintenance window

1. `POST $API/api/v1/alerts/{id}/silence` with `{"until": …, "reason": …}` (operator+)
   suppresses delivery for that instance until `until` passes and records the reason. The
   instance stays visible and still transitions.
2. **A silence is not a maintenance window.** Fleetview has no maintenance-window
   exclusion (`## Out-of-scope limitations`, item 10): the host still counts its downtime
   in `GET $API/api/v1/reports/sla`, so a planned outage reads the same as an unplanned
   one. This is the most misread behaviour in the product.
3. To stop an instance notifying at all, disable its rule or empty the rule's channel
   list; the instance, its events and the downtime remain in the record either way.

**Check.** `GET $API/api/v1/alerts` shows the instance with `silenced_until` set, and no
new row appears in `notification_deliveries` while the silence is in force.

### Read the notification channel status without exposing a secret

1. `GET $API/api/v1/settings/channels` (admin) answers `{email: {enabled, from}, slack:
   {enabled}}` and nothing else: no host, no credential, no webhook URL.
2. Confirm the SMTP and Slack configuration through the environment (`.env`) or the
   deployment's secret store; the API cannot return it by design
   (`## Secrets and exposure`).

**Check.** Each `enabled` flag matches what `.env` configures — a channel whose `enabled`
is `false` has its required variable unset.

### Change the log retention window

1. Set `FLEETVIEW_LOG_RETENTION_DAYS` in `.env` to the new window, within the bounds in
   `## Retention windows`, and restart the backend so the value is validated at start-up:
   `docker compose -f deploy/compose/docker-compose.yml --env-file .env restart backend`.
2. **Lowering it is irreversible.** The next hourly `log_partitions` tick drops every day
   partition whose day has fallen outside the new window, and a dropped partition cannot
   be recreated. Raising the value again resumes retention from the days that still exist.

**Check.** `GET $API/api/v1/system/health` reports `workers.ok: true` with no `last_error`
on `log_partitions`, and `GET $API/api/v1/logs` returns no line older than the new window.

### Add a log source, service check or deployment target

1. `POST $API/api/v1/hosts/{id}/log-sources` (admin) adds a path;
   `POST $API/api/v1/hosts/{id}/service-checks` adds a health check;
   `POST $API/api/v1/hosts/{id}/deployment-targets` adds a deployment target. A log path is
   validated against the `allowed_root` the request names and refused `422` when it falls
   outside it.
2. The stored change is pushed to the agent as one `config.sync` frame carrying the host's
   whole managed configuration. The push is best-effort: a host with no control channel,
   or one that refuses the frame, leaves the stored change in place and the agent applies
   it on its next sync — a refused push is a warning in the backend log naming the host
   and the error code.
3. The agent re-checks every path against its own `allowed_roots` on each read, so a
   source the local configuration does not grant is refused `path_not_allowed` however it
   arrived. The host-side grant is in [docs/agent.md](agent.md).
4. `PATCH $API/api/v1/hosts/{id}/log-sources/{sid}` with `{"enabled": false}` stops the
   agent tailing that source; lines already stored stay until their partition is dropped.

**Check.** `GET $API/api/v1/hosts/{id}/log-sources` (or `-service-checks`, or
`-deployment-targets`) shows the new row, and lines from a new source appear in
`GET $API/api/v1/logs` within a couple of report intervals.

## Secrets and exposure

### Where the secrets live

Every secret is read from the process environment and validated once at startup by
`backend/app/settings.py`, which refuses an unusable value with a message naming the
variable and never echoing the value. The root `.env.example` enumerates every key with a
placeholder and a comment:

| Category | Environment keys | Used by |
|---|---|---|
| JWT signing key | `FLEETVIEW_JWT_SECRET` | the backend, signing access tokens |
| Agent-token pepper | `FLEETVIEW_AGENT_TOKEN_PEPPER` | the backend, mixed into every agent token hash |
| Database URL | `FLEETVIEW_DATABASE_URL` | the backend and the seed job |
| InfluxDB credentials | `FLEETVIEW_INFLUX_URL`, `FLEETVIEW_INFLUX_TOKEN`, `FLEETVIEW_INFLUX_ORG` | the backend only; no agent receives them |
| SMTP credentials | `FLEETVIEW_SMTP_HOST`, `_PORT`, `_STARTTLS`, `_USERNAME`, `_PASSWORD`, `_FROM` | the backend |
| Slack webhook | `FLEETVIEW_SLACK_WEBHOOK_URL` | the backend; the URL is itself the credential |
| Bootstrap administrator | `FLEETVIEW_BOOTSTRAP_ADMIN_EMAIL`, `FLEETVIEW_BOOTSTRAP_ADMIN_PASSWORD` | the seed CLI only, never the server process |

A value holding a `$` must be quoted in `.env`: compose's `--env-file` parser interpolates
`$` in an unquoted or double-quoted value, so a generated JWT signing key, agent-token
pepper, database password, InfluxDB token or SMTP password that contains one is rewritten
— the text after the `$` is dropped with a "variable is not set" warning, or, if what
remains is still 32 characters or longer, becomes a different key the backend starts on
with no error to say so. Write such a value single-quoted (`FLEETVIEW_JWT_SECRET='…$…'`),
which compose passes through exactly as written, or escape each `$` as `$$`, which
arrives as one literal `$`.

The one secret that lives on a managed host is the agent's own token, in
`/etc/fleetview/agent.token` at mode `0600`; the control plane holds only its argon2id hash
and last four characters. Its custody is [docs/agent.md](agent.md).

### Non-secret configuration keys

The keys below are not secrets — nothing redacts them and no endpoint withholds them — but
each changes what the deployment does, and each is set in the same `.env` (or deployment
environment) as the secrets above. `.env.example` carries every one with a comment.

| Key | Default | Effect |
|---|---|---|
| `FLEETVIEW_CORS_ORIGINS` | blank — no cross-origin browser access | Comma-separated browser origins allowed to call the API, read by `backend/app/settings.py` and applied by the CORS middleware in `backend/app/main.py`. Each entry is canonicalised at startup (`scheme://host[:port]`, no path, query or userinfo) and a malformed entry fails validation with a message naming the variable. Blank is right when the backend serves the SPA itself; a dashboard on another origin, or the Vite dev server, needs its origin listed. The local stack sets `http://localhost:8000,http://localhost:5173`, whose first entry carries `FLEETVIEW_BACKEND_HOST_PORT`. |
| `VITE_API_BASE_URL` | blank — same origin | Build-time only: the API base URL the dashboard bundle is compiled against. The compose build passes it to `backend/Dockerfile` as a build argument, and `frontend/src/api/client.ts` falls back to the page's own origin when it is blank. Set it when the bundle is served from an origin other than the API's. It is the one value compiled into the browser bundle in clear text, so it must never hold a token, a webhook URL or a store credential. Changing it takes a rebuild of the SPA (`make up`, or `npm run build`), not a backend restart. |
| `FLEETVIEW_INFLUX_BUCKET_RAW` | `fleetview_raw` | The bucket the backend writes 30 s samples into and reads charts of six hours or less from (30-day retention, 1-day shard group); the local stack's `DOCKER_INFLUXDB_INIT_BUCKET` names the same bucket, which the InfluxDB setup step creates at first boot. The backend creates a missing bucket with the retention and shard group of `## Retention windows` at startup and patches one that differs. |
| `FLEETVIEW_INFLUX_BUCKET_5M` | `fleetview_5m` | The 5-minute rollup bucket the `raw_to_5m` Flux task writes and charts spanning more than six hours and up to 30 days read (180-day retention, 7-day shard group); the backend creates and repairs it at startup like the other two. |
| `FLEETVIEW_INFLUX_BUCKET_1H` | `fleetview_1h` | The 1-hour rollup bucket the `5m_to_1h` Flux task writes, read by long-range charts and the SLA availability reconciliation (730-day retention, 7-day shard group); the backend creates and repairs it at startup like the other two. |

Each of the three bucket names is rendered into Flux queries and rollup task bodies, which
have no bind parameters, so a value outside 1 to 64 characters of letters, digits, `_`, `-`
and `.` fails validation at startup with a message naming the variable
(`app.settings.validate_influx_bucket_name`).

#### Published host ports (local stack)

`deploy/compose/docker-compose.yml` binds six ports on the host. Each key below is the host
side of one mapping; the default shown is what compose falls back to when the key is unset
or blank. Only the host side moves: the containers keep their own ports on the compose
network, so the `FLEETVIEW_*` URLs above keep the container port whatever these are set to.

| Key | Default | Effect |
|---|---|---|
| `FLEETVIEW_BACKEND_HOST_PORT` | `8000` | Host port for the backend's `8000` — the dashboard and the API, the one port an operator opens in a browser. Moving it also moves `FLEETVIEW_PUBLIC_URL` and the backend-origin entry in `FLEETVIEW_CORS_ORIGINS`, which both carry the port. |
| `FLEETVIEW_POSTGRES_HOST_PORT` | `5432` | Host port for PostgreSQL's `5432`, for a `psql` session from the host; `FLEETVIEW_DATABASE_URL` keeps `postgres:5432`. |
| `FLEETVIEW_INFLUXDB_HOST_PORT` | `8086` | Host port for InfluxDB's `8086` HTTP API and UI; `FLEETVIEW_INFLUX_URL` keeps `influxdb:8086`. |
| `FLEETVIEW_MAILPIT_SMTP_HOST_PORT` | `1025` | Host port for Mailpit's SMTP listener; `FLEETVIEW_SMTP_PORT` stays `1025`. |
| `FLEETVIEW_MAILPIT_HTTP_HOST_PORT` | `8025` | Host port for Mailpit's API and web UI, where captured alert email is read. Nothing inside the stack calls it. |
| `FLEETVIEW_SLACKSTUB_HOST_PORT` | `8099` | Host port for the Slack stub's recorder API; `FLEETVIEW_SLACK_WEBHOOK_URL` keeps `slackstub:8099`. |

A second stack on one host takes its own project name and its own six host ports
([README.md](../README.md), `## Quick start`); two stacks cannot bind one host port twice.

#### InfluxDB first-boot keys (local stack)

These are read by the `influxdb` image's own setup step against an empty volume, not by the
backend. `deploy/compose/docker-compose.yml` passes each through from `.env` with no
fallback of its own, so the value shown is the one `.env.example` ships for the local stack.

| Key | Local value | Effect |
|---|---|---|
| `DOCKER_INFLUXDB_INIT_MODE` | `setup` | Runs the initial setup once against an empty volume and then starts the server, so an untouched volume converges unattended. |
| `DOCKER_INFLUXDB_INIT_USERNAME` | `fleetview` | The initial InfluxDB operator account, used for the InfluxDB UI; the backend never authenticates with it. |
| `DOCKER_INFLUXDB_INIT_PASSWORD` | `local-dev-influx-admin-password` | That operator's password, at least 8 characters — the minimum the InfluxDB setup step accepts. A local-stack value only; a real deployment sets its own. |
| `DOCKER_INFLUXDB_INIT_ORG` | `fleetview` | The organisation the setup step creates; it must equal `FLEETVIEW_INFLUX_ORG`, or the backend's queries address an organisation that does not exist. |
| `DOCKER_INFLUXDB_INIT_BUCKET` | `fleetview_raw` | The one bucket the setup step creates, matching `FLEETVIEW_INFLUX_BUCKET_RAW`; the backend creates the two rollup buckets itself. |
| `DOCKER_INFLUXDB_INIT_RETENTION` | `30d` | The expiry the setup step gives that bucket: the 30-day raw window the backend expects (2,592,000 seconds), from which InfluxDB derives the 1-day shard group. Left unset, the bucket is created with no expiry at all and the backend has to shorten a bucket that already holds points. |
| `DOCKER_INFLUXDB_INIT_ADMIN_TOKEN` | `local-dev-influx-admin-token` | The all-access token the setup step issues; it must equal `FLEETVIEW_INFLUX_TOKEN`, because the backend presents that value and no other. A mismatch answers every write and query with `401`. |

### Exposure rules

- `.env` is git-ignored and reaches the containers only through `--env-file`, and the
  compose file passes values as container environment. No secret is in an image, a layer
  or the repository.
- No endpoint returns a secret: no response model in `backend/app/schemas/` has a field
  that can carry one, `GET /api/v1/settings/channels` answers `enabled` flags and the
  envelope sender alone, and a health `detail` names a reason rather than a DSN, URL or
  token.
- The log redaction filter strips authorization headers, bearer tokens, DSN credentials,
  stream tickets, webhook URLs and `Cookie` and `Set-Cookie` header values — the header
  name stays readable and the value becomes `***` — so a pasted log line is safe. A
  configured secret value of four characters or more is replaced wherever it appears in a
  log record; a shorter one is left alone so that a common word is not rewritten to `***`.
  uvicorn's access line omits the query string and carries the request path alone; a
  WebSocket handshake line keeps its query string, with the `ticket=` value masked.
- The operator's own rule: never paste a webhook URL, an agent token or a password into a
  ticket, a chat message or a screenshot. If an agent token is exposed, rotate it
  (`### Rotate an agent token`). If the pepper or the JWT signing key is exposed, change it
  and expect the consequence described in `### What must be backed up` — every agent token
  re-issued, or every signed-in user signed out.
- A changed environment is validated by a restart: the backend refuses to start on an
  unusable value (`### The backend refuses to start`), so the restart is the check.

### TLS

The composed stack serves plain HTTP on a trusted host network, and the agent already
accepts an `https` backend URL, so a production deployment terminates TLS outside the
stack. Fleetview manages no certificate and no reverse proxy
(`## Out-of-scope limitations`, item 16).

## Scale limits

The sizing target is **200 hosts × 4 metric families × 2 samples per minute** — the
default 30-second report interval. At that size the control plane receives about 400
reports a minute. Each host carries nine InfluxDB series: one `cpu`, one `mem`, one per
filesystem (four) and one per network interface (three). Two hundred hosts is therefore
about 1,800 series overall — 200 `cpu`, 200 `mem`, 800 `disk`, 600 `net` — and at the 30 s
cadence about 2,880 points per series per day, an order of magnitude below where a
single-node InfluxDB needs attention. Per-core CPU series, per-container series, PIDs and
log text are deliberately not tags: each multiplies the same way while adding nothing the
dashboard queries group by. The series model and the cardinality argument behind those
nine series per host are in [docs/architecture.md](architecture.md) (`### The time-series
model and its cardinality`).

This is a **stated sizing, not a benchmark**. No load or performance harness ships with
the product; behaviour above 200 hosts and two samples per minute is unmeasured.

### One backend process

The backend is a single uvicorn process that owns every server-side responsibility. Several
pieces of state live only inside it and assume there is exactly one:

| In-process state | Consequence of a second replica |
|---|---|
| Realtime hub (topic subscriptions and per-connection queues) | a browser connected to one replica never receives what the other publishes; stream routing silently splits |
| Agent channel registry (`host_id → socket`) | a host's control channel is known to one replica only, so operator actions routed to the other fail with `agent_offline` |
| Alert evaluation and its per-host single-flight guard | two replicas evaluate the same host concurrently and can advance a breach count twice |
| Ingest sequence dedupe window (`(host_id, sequence)`) | a retried report can be evaluated twice |
| Rate-limit token buckets | each replica grants its own budget for every limit |
| Stream tickets, terminal session map, notification queues | a ticket, session or queued delivery created on one replica is unknown to the other |

Running two backend replicas against one database is therefore not supported. The limit
is documented rather than half-solved: one process, scaled vertically, is the deployment
model, and horizontal scale-out is out of scope (`## Out-of-scope limitations`).

### Bounded limits

Every value below is a fixed limit, not a tuning knob. Raising one is a code change with a
test, not a configuration key — the exceptions are the keys the product publishes for the
operator: `FLEETVIEW_LOG_RETENTION_DAYS` (`## Retention windows`),
`FLEETVIEW_PTY_MAX_SESSION_SECONDS` (the terminal row below), the channel endpoints and
their credentials in the environment (`## Secrets and exposure`), and the alert
thresholds, breach counts and targets through the rule API.

| Limit | Value | Where it is enforced |
|---|---|---|
| Report interval | 30 s default, configurable per host; the agent jitters ±1 s | agent configuration, `hosts.report_interval_seconds` |
| Host liveness | `degraded` past 1.5 intervals, `down` at three intervals | `backend/app/workers/liveness.py` |
| Agent spool | 64 MB (`spool_max_bytes`), oldest dropped first; the dropped count is reported as `spool_dropped` on the next accepted report | `agent/internal/reporter/spool.go` |
| Agent memory | target resident set ≤ 50 MB (`GOMEMLIMIT=48MiB`) | the agent's systemd unit |
| Agent inventory per report | at most 512 systemd units, 1,024 listening ports, 2,048 connections, 1,024 processes, 256 containers, 64 filesystems, 64 inventory interfaces, 64 network-metric interfaces and 32 health checks (guards against a pathological host) | `agent/internal/collector/systemd.go` (systemd units), `agent/internal/collector/processes.go` (processes), `agent/internal/collector/ports_conns.go` (listening ports, connections), `agent/internal/collector/docker_inventory.go` (containers), `agent/internal/collector/snapshot.go` (filesystems, inventory interfaces, network-metric interfaces, health checks) |
| Agent log tail | 1,000-line ring buffer per source; 8 KiB of text per line | `agent/internal/tailer/tailer.go` |
| Ingest dedupe window | 64 newest sequences per host, at most 1,000 hosts, process-local | `backend/app/services/ingest.py` |
| Dashboard stream | 50 topics per connection; a 1,000-envelope queue per subscriber; overflow drops the oldest and sends `stream.lagged` | `backend/app/services/realtime.py` |
| Agent channel stream queue | 256 frames per open stream, oldest dropped beyond that | `backend/app/agent_hub/registry.py` |
| Terminal session | 2 concurrent sessions per host; 15-minute idle timeout; hard maximum 8 hours by default, configurable through `FLEETVIEW_PTY_MAX_SESSION_SECONDS` (60–604800 s); orphaned PTY reaped 30 s after pings stop; geometry 20–500 columns × 5–200 rows | `backend/app/services/actions.py` |
| Log tail stream | 500 ms batching window, at most 200 lines per frame | `backend/app/services/logs.py` |
| Notification delivery | a 100-job queue per channel; 3 attempts; 10 s per attempt; backoff 1 s / 2 s / 4 s; circuit breaker 5 failures for 60 s; Slack posts serialised | `backend/app/services/notifications.py` |
| List pages | `GET /api/v1/alerts` returns at most 2,000 rows; `GET /api/v1/logs` refuses a page size outside 1–500 rows with `422` naming `limit`, bounds the page to at most 4 MiB of message text (`MAX_PAGE_MESSAGE_BYTES`), always keeping the first row so a page makes progress, and pages with `cursor` — so the largest legal log page carries about 4 MiB of message text, plus its JSON framing | `backend/app/services/alerting.py`, `backend/app/services/logs.py`, `backend/app/api/routes_logs.py` |
| Retention | the windows in `## Retention windows` | bucket configuration, `backend/app/workers/retention.py` |
| Topology inventory cache | one trimmed projection per host for at most 1,000 hosts, process-local: the interface addresses, the exposed TCP listening ports, the established connections and the log-source sizes only — the reported processes, units, containers and the rest of the inventory block are dropped at ingest; the address-parse memo holds at most 8,192 entries | `backend/app/services/topology.py` |

### Rate limits

The published limits, the principal each is keyed on and the budget each grants are in
[docs/api.md](api.md) (`### Rate limits`) and are not repeated here. What an operator
needs from this document is that the counters are in-process token buckets: a backend
restart resets every budget, and a second replica would grant a second budget for each
limit (`### One backend process`).

### Where growth is bounded — and where it is not

- **Log storage** grows with the lines the fleet writes and is bounded by the day-partition
  window in `## Retention windows`: a fleet writing more than its disk allows needs a
  shorter `FLEETVIEW_LOG_RETENTION_DAYS` or more disk.
- **Metric history** is bounded by the bucket retentions in `## Retention windows`, which
  is also the furthest any chart or availability reconciliation can read.
- **The topology snapshot** is memory-only and process-local: the inventory cache behind it
  holds one trimmed projection per host and grows with hosts × the agent's per-host
  reporting caps (2,048 connections, 1,024 listening ports); the 1,024 processes, 512 units
  and 256 containers per host the graph never reads are dropped at ingest, so the cache does
  not follow the whole inventory block.
- **No quota rejects a host or a rule.** Nothing caps the number of host records, alert
  rules or log sources; capacity is a sizing question, checked against the table above and
  the 200-host target, not an enforced limit.
- **Host count above 200, or a report interval shorter than 30 s at that count, is
  unmeasured** — see `## Out-of-scope limitations`.

## Out-of-scope limitations

The capabilities below are deliberately not part of Fleetview. Each is a boundary the
request does not name, none removes something the request asks for, and an operator should
learn each one from this document rather than from an incident.

1. **Kubernetes, Helm, Terraform or any orchestrator deployment.** Fleetview is not
   provisioned by an orchestrator: the composed stack plus the agent installer is the
   deployment story.
2. **High availability and horizontal scale-out.** The realtime hub and the agent channel
   registry are single-process by design; running two backend replicas would silently
   split alert state and stream routing. The limit is documented rather than half-solved
   (see `### One backend process`).
3. **Multi-tenancy.** No organisation, project or tenant isolation: a single organisation,
   with roles only.
4. **SSO, OIDC, LDAP, SAML, MFA.** Local accounts only.
5. **Non-Linux managed hosts** — Windows, macOS, BSD — and container-platform agents.
6. **Mobile or native clients.** The dashboard is a browser application only.
7. **SNMP, IPMI, GPU, RAID-controller and hypervisor monitoring**, and any hardware vendor
   integration.
8. **Arbitrary command execution, cron or scheduled jobs on hosts, file browsing and file
   transfer.** The only host write paths are the allowlisted container operations, the
   deploy/rollback runner and the interactive shell.
9. **Agent auto-update.** Upgrading an agent is an explicit administrator action
   (`install.sh --upgrade`).
10. **Alert routing beyond the four channels-per-rule model.** No escalation policies,
    on-call schedules, per-user notification preferences, grouping rules, inhibition rules
    or maintenance windows. An operator can silence an alert, but a silenced host still
    counts as down in the SLA report.
11. **Log shipping to external systems** (SIEM, Loki, Elasticsearch) and log parsing beyond
    the built-in format heuristics.
12. **APM, distributed tracing, profiling**, and application-level instrumentation of the
    monitored services.
13. **Embedded Grafana or Grafana-compatible dashboards**, and user-authored dashboards:
    the views are the product's own screens.
14. **InfluxDB 3.x**, and any migration path to it.
15. **Backup and restore automation.** This document states what must be backed up and
    what is lost; nothing in the product performs a backup or a restore.
16. **TLS termination, reverse proxy and certificate management in the composed stack.** The
    local stack is plain HTTP on a trusted host network; the agent already accepts an
    `https` backend URL, so a production deployment terminates TLS externally.
17. **Load or performance testing at 200-host scale.** The sizing is stated in
    `## Scale limits`; no benchmark harness is delivered.
18. **Internationalisation, theming beyond the single dark token set, and accessibility
    conformance certification.** Accessible semantics and keyboard paths are part of the
    product; an accessibility audit is not.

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
| `0008` | `0008_retention_and_alert_indexes.py` | the seven indexes the retention deletes and `list_alerts` read by: `ix_alert_instances_started`, `ix_alert_instances_host_started`, the partial `ix_alert_instances_resolved_at`, `ix_notification_deliveries_sent_at`, `ix_notification_state_last_sent_at`, `ix_services_health_events_created_at` and `ix_job_runs_started_at` |
| `0009` | `0009_host_alive_metric.py` | widens `ck_alert_rules_metric_allowed` to admit the system-owned `host.alive` metric the synthetic `host_down` alert rule is stored under |
| `0010` | `0010_host_status_events_ended_at.py` | the partial `ix_host_status_events_ended_at` on `host_status_events (ended_at) WHERE ended_at IS NOT NULL`, which the `host_status_events` retention delete now reads by |
| `0011` | `0011_alert_event_and_delivery_indexes.py` | `ix_alert_events_instance_id` and `ix_alert_events_event_type` on `alert_events`, plus `ix_notification_deliveries_instance_id` on `notification_deliveries`: the `instance_id` indexes the `alert_instances` retention cascade deletes by and the SLA report's per-instance firing probe reads by |
| `0012` | `0012_log_level_index.py` | `ix_log_entries_level_ts_id` on `log_entries (level, ts DESC, id DESC)`: the level-filtered log search reads the matching level's rows in page order instead of scanning every row of the day partition and filtering the level out |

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

**Why it is there.** The surrogate key exists for retention. Rows past the `job_runs`
window in `## Retention windows` are deleted in bounded batches by the hourly retention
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
