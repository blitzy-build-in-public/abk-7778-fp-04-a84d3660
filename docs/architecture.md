# Fleetview architecture

Fleetview is one agent per managed host, one control-plane process, two stores and a
browser dashboard. This document states what each component is responsible for
(`## Components`), where the boundary between a managed host and the control plane lies
(`## The trust boundary`), what happens to a report, an alert, an operator action and a
browser socket (`## Data flows`), which store holds what and why
(`## The store split`), which periodic work the control plane runs (`## Background
workers`), and what bounds the deployment (`## Scale limits`).

Retention windows, backups, the failure playbooks and the out-of-scope limitations are
[operations.md](operations.md); endpoint shapes are [api.md](api.md); installing the agent
is [agent.md](agent.md).

## Components

| Component | Responsibility | Runs as | Code |
|---|---|---|---|
| `fleetview-agent` | Collects the four metric families and the host inventory, tails the configured log files, runs the health probes and executes every allowlisted host action (PTY, Docker, deploy); spools and retries when the control plane is away | One static binary per managed host, under `fleetview-agent.service` as the unprivileged `fleetview` user; in the local stack one process per simulated host | `agent/cmd/fleetview-agent`, `agent/internal/*` |
| Backend API, SPA host and workers | Agent ingest, control-channel registry, threshold evaluation, notification dispatch, the dashboard API and WebSocket hub, the built SPA, and the eight periodic jobs | One container, one uvicorn process (`python -m uvicorn app.main:app`), port 8000 | `backend/app/*`, image built by `backend/Dockerfile` |
| PostgreSQL | Identity, configuration, alert rules and state, alert instances and events, notification records, service discovery and health history, availability intervals, deployments, the audit trail, the day-partitioned log lines and worker progress | Container `postgres` (`postgres:17.12-alpine3.25`), port 5432 | `backend/app/db/models.py`, `backend/alembic/versions/` |
| InfluxDB | Metric samples and their 5-minute and 1-hour rollups | Container `influxdb` (`influxdb:2.10.3`), port 8086 | `backend/app/influx/` |
| Simulated hosts (`sim-host-a`, `sim-host-b`, `sim-host-c`) | Run the real agent binary against real services, rotating log files, a real git checkout and a container runtime | Containers built from `deploy/simhost/Dockerfile`; `tini` as PID 1 plus `deploy/simhost/entrypoint.sh` standing in for systemd | `deploy/simhost/` |
| Mailpit | SMTP capture plus an HTTP API for asserting email delivery | Container `mailpit` (`axllent/mailpit:v1.35.1`), SMTP 1025, API and UI 8025 | `deploy/compose/docker-compose.yml` |
| Slack stub | Records every Slack webhook POST and answers the health probe the stack waits on | Container `slackstub` (`python:3.12.16-slim-trixie`), port 8099 | `deploy/slackstub/main.py` |
| Seed job | Creates the bootstrap administrator, the three host records with their agent tokens, the four default alert rules and the system-owned `Host down` rule the synthetic outage alert is stored under, one service check and one deployment target and two log sources per host, and writes each host's id and token into the `seed-data` volume the simulated hosts read | One-shot container, `restart: "no"`, `python -m app.cli seed` in the backend image | `backend/app/cli.py` |

The backend routes are discovered, not listed: `app.main` mounts every `app/api/routes_*.py`
module that publishes a `router` under `/api/v1`, so a new surface reaches the application by
adding its module. The dashboard bundle is served from `/app/static` in the runtime image, or
from the checkout's `frontend/dist` for a backend run natively from the repository, with an
`index.html` fallback for client-side routes, and never shadows an API path; `GET /healthz`
is the one unauthenticated endpoint and reports database, storage, agent channels, workers
and the bundle separately.

```
        +---------------------------- managed host ----------------------------+
        | fleetview-agent                                                      |
        | collector   reporter + spool   tailer   channel   docker   probe     |
        |     |              |             |         |          |              |
        | /proc          HTTPS ingest   log files  systemd   Docker Engine API |
        +----------------------------------------------------------------------+
                           |                              ^
                           |  POST /api/v1/agent/reports     |  typed frames over WSS
                           |  POST /api/v1/agent/logs        |  /api/v1/agent/channel
                           v                              |  (the agent initiates both)
   +------------------------------ control plane -------------------------------+
   | backend: FastAPI, one uvicorn process                                      |
   |   ingest -> alerting -> notification queues -> SMTP / Slack                |
   |   discovery  topology snapshot  uptime  SLA  logs  deployments  audit      |
   |   realtime hub (WS /api/v1/stream)   agent channel registry                |
   |   scheduler: eight periodic jobs                                           |
   |      |                                                                     |
   | PostgreSQL  (config, alert state, logs, audit)                             |
   | InfluxDB    (samples, 5m and 1h rollups)                                   |
   +----------------------------------------------------------------------------+
            ^                                   |-- SMTP -----> Mailpit (captured email)
            |  HTTPS + WebSocket (?ticket=)     |-- HTTPS ---> slackstub (recorded POSTs)
 browser dashboard
```

## The trust boundary

Two sides, one crossing.

**Host side.** The agent holds exactly what the host administrator granted its user:
membership of the `docker` group for the daemon socket, read access to the log paths
listed in its configuration, permission to restart the units or compose services named in
its deployment targets, and a login shell for the terminal. It is the only component with
host privilege, and its privileged surface is three fixed allowlists: the seven Docker
daemon calls compiled into the binary (`agent/internal/docker/allowlist.go`), the log
sources and their `allowed_roots` (`agent/internal/config`), and the deployment targets
(`agent/internal/channel/deploy.go`).

**Control plane side.** PostgreSQL, InfluxDB, the dashboard, alert evaluation, the
notification credentials and the job scheduler. The control plane holds no SSH key, no host
password, no Docker certificate and no host-side secret of any kind: the agent token exists
in plaintext only in `/etc/fleetview/agent.token` on the host and as an argon2id hash in
`host_tokens`.

**What crosses.** Outbound only, and only these three channels:

| Crossing | Direction | Authenticated by |
|---|---|---|
| `POST /api/v1/agent/reports` | agent to control plane | `Authorization: Bearer <agent token>` plus `X-Fleetview-Host-Id` |
| `POST /api/v1/agent/logs` | agent to control plane | the same two headers |
| `WSS /api/v1/agent/channel` | agent to control plane, one socket per host | the same two headers on the handshake |

Nothing in the control plane opens a connection to a managed host, and no host credential
exists on the control-plane side to make that possible. The only operator authority that
crosses the boundary is a typed frame naming a configured object id (a container id the
host just listed, a log source id, a deployment target id, a resolved commit sha, a
terminal session id); the agent re-validates every one against its own configuration
before acting, so a compromised control plane cannot turn an agent into an arbitrary file
reader or command runner.

Agent authentication and dashboard authentication are separate schemes: separate table
(`host_tokens` against `users` and `sessions`), separate verifier in `app/api/deps.py`,
separate rate limits and separate routes. An agent token cannot call a dashboard endpoint
and a dashboard JWT cannot call an agent endpoint; five consecutive agent authentication
failures revoke the token and mark the host `auth_failed`.

Secrets stay in the environment. `backend/app/settings.py` validates every `FLEETVIEW_*`
key at process start, only the backend holds the InfluxDB token, and a redaction filter
strips authorization headers and webhook URLs from log records; no response model in
`backend/app/schemas` has a field that can carry a secret.

## Data flows

### A report: ingest, evaluation, storage, discovery and liveness

1. The agent's reporter posts one report to `POST /api/v1/agent/reports`. The route
   authenticates the host, applies the per-host rate limit (10 reports per minute) and
   hands the payload to `app.services.ingest.ingest_report`.
2. `ingest_report` refuses a report naming another host, then claims `(host_id, sequence)`
   against a process-local window of the 64 newest sequences per host. A claim that is
   already taken means a duplicate: evaluation and discovery are skipped, so a retry cannot
   advance a breach count twice.
3. On a first arrival the report is evaluated against the alert rules
   (`app.services.alerting`), folded into service discovery
   (`app.services.discovery.apply_inventory`), recorded on the `hosts` row (last report time,
   agent version, clock offset), and folded into the host's availability interval.
4. The transaction commits, and only then are the samples written to InfluxDB as one batch
   (`app.influx.client.build_points`). Evaluation is therefore durable before the store is
   touched: during an InfluxDB outage alerting and notification continue, ingest answers
   `503`, and the agent spools the report and retries it. The retry is a duplicate for
   evaluation purposes and still gets its samples written at the original `collected_at`.
5. The answer is `202 Accepted`. The agent derives `clock_offset_ms` from the response's
   `Date` header and reports it on the next payload; the point timestamp written to
   InfluxDB is `collected_at` shifted by that offset, so a drifting host's samples land on
   the fleet clock without a phantom gap.
6. The accepted report's inventory (interfaces, listening sockets, connections, processes,
   units, containers) is also handed to `app.services.topology.record_inventory`, which
   keeps it in memory for the 30-second snapshot refresh described below. Nothing about
   the inventory is stored in a table.
7. Liveness is a separate loop. `app.workers.liveness` runs every 15 seconds and compares
   `hosts.last_report_at`, the backend receipt time, against the host's own interval: past
   1.5 intervals the host is `degraded` and at three intervals (90 s at the default 30 s) it
   is `down`, which closes its `up` interval and opens a `down` one in
   `host_status_events` together with the synthetic `Host down` alert instance
   (`app.services.alerting.host_down`, against the system-owned `host.alive` rule, firing
   and critical, backdated to that instant). An accepted report or a control-channel
   connect resolves both. The host's metric alerts are left intact but are not evaluated
   while it is silent.

The agent's side of this path is `agent/internal/reporter`: a 10-second request timeout, a
bounded NDJSON spool at `spool_max_bytes` (64 MiB by default, oldest dropped first, the
dropped count reported as `spool_dropped` on the next accepted report), and exponential
backoff from 1 s to a 60-second ceiling with 20 % jitter. Spooled reports flush oldest
first.

### Alert evaluation and notification

Evaluation has two triggers and one writer. Ingest evaluates the report in hand;
`app.workers.evaluation` sweeps the stored rule state every 15 seconds for hosts whose
reports have gone stale. Both call into `app.services.alerting`, where
`consecutive_breaches` is counted in `alert_rule_state` per `(host_id, rule_id, target)`, so
one spurious sample cannot fire a rule and a restart cannot reset a half-counted breach.
One open instance per `(host, rule, target)` is enforced by the partial unique index
`uq_alert_instances_open`. `transition()` is the only code that changes an instance's
state: it writes the `alert_events` row the incident timeline reads and publishes
`alert.state` and `alert.event` on the `alerts` topic. Silencing is an overlay
(`silenced_until`) that suppresses delivery while the alert stays visible and keeps
counting in the SLA arithmetic.

Delivery is isolated from evaluation. `app.services.notifications.enqueue` takes the
deduplication decision in `notification_state` (keyed `(instance_id, channel)`, holding
`last_sent_at`, `last_status` and `suppressed_count`) and pushes a job onto the bounded
queue of the channel that rule names:

```
alert transition --> notifications.enqueue --> notification_state (dedup decision)
                                        |
                    +-------------------+-------------------+
                    v                                       v
          email queue (100 jobs)                  Slack queue (100 jobs)
          one worker, aiosmtplib                 one worker, httpx POST, serialised
          SMTP: FLEETVIEW_SMTP_HOST:PORT          FLEETVIEW_SLACK_WEBHOOK_URL
                    |                                       |
              Mailpit (:1025)                         slackstub (:8099)
```

Each channel has its own worker, its own queue, a 10-second per-attempt timeout, up to
three attempts with 1 s / 2 s / 4 s backoff plus jitter, `429` handling through
`Retry-After`, and a circuit breaker that opens after five consecutive failures for 60
seconds. Every attempt lands in `notification_deliveries` with `channel`, `recipient`,
`status`, `attempts`, `error`, `sent_at` and `latency_ms`. A failure on one channel never
delays the other and never delays evaluation: the evaluator does not await delivery.

### An operator action

```
browser --> POST /api/v1/hosts/{id}/... --> app.services.actions (validated values)
                                             |
                                    app.agent_hub.registry
                                    host_id -> live control socket
                                             |
                              typed frame over WSS /api/v1/agent/channel
                                             |
                              agent re-validates against its own configuration
                              and allowlists, executes locally (Docker, PTY,
                              deploy runner), streams frames back
                                             |
                          audit row in host_actions, result published on
                          topic host:<host_id> to the browser
```

`app.services.actions` is the only module where an operator's request becomes a frame on a
host's channel, and nothing in it contacts a host or runs a process. What travels is always
a validated value rather than text: a container id the host itself just listed, an image
reference that passed the reference grammar and the host's own registry allowlist, a
session id the backend minted, a deployment target id plus a 40-hex commit resolved by the
agent from the remote. The Docker lifecycle vocabulary is `docker.start`, `docker.stop` and
`docker.restart`, with `docker.list`, `docker.inspect` and `docker.logs` for reads and
`docker.pull` as a stream; there is no code path to `exec`, `create` or `remove`.

Interactive terminal sessions follow the same path with a different frame family. Creating
a session (`POST /api/v1/hosts/{id}/terminal/sessions`) checks the operator role and the
two-sessions-per-host cap, then mints a session id and a ticket bound to it. The backend
opens a `pty.open` stream on the host's channel and pipes `pty.data` frames both ways;
browser frames are `input`, `resize`, `pause`, `resume` and `close`, and `pause`/`resume`
give the stream the backpressure a real terminal has. Closing the browser socket sends
`pty.close`; the agent sends SIGHUP to the process group and reports `pty.exit`; the
`host_actions` row is completed with who, where and how long. Keystrokes are never
recorded.

Deploy and rollback are their own orchestration in `app.services.deployments`: it records
the `deployments` row, sends one `deploy.run` or `deploy.rollback` frame, relays the
agent's streamed output to whoever is watching and records the outcome plus `from_sha` and
`to_sha`. Idempotency per request id lives in `job_runs` (`job='deployment'`,
`run_key=<request_id>`), so a retried click cannot restart a service twice. The agent
builds the argv entirely from its own configuration: `git -C <repo_path> fetch`,
`rev-parse`, `reset --hard <sha>`, then either `systemctl restart <unit>` for a
`service_kind=systemd` target or `docker compose -f <compose_file> up -d --no-deps
<service>` for a `service_kind=compose` target, both through `exec.Command` with no shell.
A host without systemd refuses a systemd target with `systemd_unavailable` before any git
work runs.

### Browser sockets and single-use tickets

A browser cannot set request headers on a WebSocket handshake, so the dashboard sockets do
not carry the access JWT. Every one of them authenticates with a ticket:

1. An ordinary authenticated HTTP call mints one: `POST /api/v1/stream/tickets` with a
   `resource` of `stream`, `logs` or `containers`, or the terminal session-creation
   response, whose ticket is bound to that session id. The ticket lives 60 seconds, is
   single-use and is bound to the user and the resource.
2. The socket presents it as `?ticket=` and the server consumes it on connect. A missing,
   expired or spent ticket closes the socket with `4401`; a ticket minted for another user
   or another resource closes it with `4403`.
3. The ticket store is memory-only (`app.security.tickets`), like the rest of the
   control plane's connection state, and the housekeeping job purges expired tickets every
   minute.

`WS /api/v1/stream` is the dashboard's push surface, served by `app.services.realtime`.
Every push is one envelope, `{"v":1,"type","topic","ts","seq","data"}`, on one of four
topics: `fleet`, `alerts`, `host:<host_id>` and `deploy:<deployment_id>`. A subscriber
names its topics; unknown topics are refused, a connection is capped at 50 topics, and a
subscriber's queue holds 1,000 envelopes before the oldest are dropped and a
`stream.lagged` envelope tells the client to refetch. `seq` is per connection, so a gap is
the client's own dropped-frame signal.

| Surface | Delivery | Cadence |
|---|---|---|
| Fleet overview: host status, last-report age, active alerts | push on `fleet`, with a polling fallback | event-driven, 15 s fallback |
| Host detail charts | poll `GET /api/v1/hosts/{id}/metrics` | 30 s |
| Containers | poll plus a push on the action result | 15 s |
| Container logs | `WS /api/v1/hosts/{id}/containers/{cid}/logs` | as the daemon emits |
| Terminal | `WS /api/v1/terminals/{session_id}` | per keystroke and per PTY read |
| Log tail | `WS /api/v1/logs/tail` | batches every 500 ms, at most 200 lines |
| Alerts page | push on `alerts` plus a poll | event-driven, 30 s fallback |
| Deployment progress | push on `deploy:<id>` plus a poll while active | event-driven, 10 s fallback |
| Topology | poll `GET /api/v1/topology` | 30 s (server-side snapshot) |
| Services and health | push on `host:<id>` plus a poll | event-driven, 30 s fallback |
| Uptime, SLA report, incident timeline | on demand | per query |

A backend restart loses the stream subscriptions (clients reconnect with close code
`1012`), the tickets and the terminal sessions by design;
[operations.md](operations.md) lists exactly what a restart loses and keeps.

## The store split

| Concept | Store | Why there |
|---|---|---|
| Metric samples (cpu, mem, disk, net) | InfluxDB | Time-ordered numeric writes with native retention and rollups |
| Metric rollups (5m, 1h) | InfluxDB | Produced by Flux tasks; every long-range chart and the availability reconciliation read them |
| Users, sessions, roles | PostgreSQL | Small, transactional, joined with the audit trail |
| Host records, labels, agent tokens, host configuration (log sources, deployment targets, service checks) | PostgreSQL | Authoritative identity and configuration; the InfluxDB tag `host_id` refers to these rows and nothing else does |
| Alert rules, per-host overrides, rule state, alert instances, alert events, notification state and deliveries | PostgreSQL | A state machine with transitions and deduplication that must survive restarts |
| Service catalogue and health transitions | PostgreSQL | Relational to hosts, and the input to the incident timeline |
| Host availability intervals (`host_status_events`) | PostgreSQL | Contractual uptime is computed from intervals, not from sample counts |
| Deployments and rollback targets | PostgreSQL | Transactional record of what ran where, with commit shas |
| `host_actions` audit | PostgreSQL | Durable and queryable by user and host |
| Log lines | PostgreSQL, partitioned by day | Full-text search with `tsvector` and GIN; retention is a partition drop |
| Worker progress (`job_runs`) | PostgreSQL | Only where partial state would otherwise duplicate work, the deployment idempotency key, and the bounded failure record of each ingest stage (one row per stage per minute) |
| Topology snapshot | Process memory, not stored | Derived from the inventories the hosts' reports carry; rebuilt every 30 s |
| Container state | Not stored | Always read live from the agent; a snapshot would be stale by the time it rendered |

Logs are in PostgreSQL rather than InfluxDB because they are a search problem: declarative
day partitioning makes retention a `DROP TABLE` with no vacuum debt, and `tsvector` with a
GIN index gives stemming and phrase search, where InfluxDB 2.x indexes tags only. Availability
is in PostgreSQL rather than InfluxDB because at a 30-second cadence a twenty-second blip
reads as one whole interval, so the contractual figure has to come from state intervals;
the hourly availability count from InfluxDB is a reconciliation number displayed beside it,
never the reported one.

**Where the two stores touch one concept, PostgreSQL is authoritative.** Host identity,
labels and configuration are PostgreSQL's. Alert state and history are PostgreSQL's even
though the values that triggered them came from InfluxDB. Uptime is PostgreSQL's.

### The time-series model and its rollups

Four measurements, `cpu`, `mem`, `disk` and `net`. Tags: `host_id` on all four,
`cpu=cpu-total` on `cpu`, `device`, `path` and `fstype` on `disk`, `interface` on `net`.
Fields: the numeric metric fields of the agent's report, all written as floats. Per-core
CPU series, per-container series, PIDs and log text are deliberately not tags, because each
of those multiplies cardinality without being something the dashboard groups by.

| Bucket | Retention | Shard group | What reads it |
|---|---|---|---|
| `fleetview_raw` | 30 days | 1 day | charts over 6 hours or less, at the report interval |
| `fleetview_5m` | 180 days | 7 days | charts over more than 6 hours and up to 30 days |
| `fleetview_1h` | 730 days | 7 days | long-range charts and the SLA availability reconciliation |

The three bucket names are configuration (`FLEETVIEW_INFLUX_BUCKET_RAW`, `_5M`, `_1H`,
defaulting to the names above). `InfluxStore.ensure_buckets` in `app/influx/client.py`
creates a missing bucket with the retention and shard group above and patches one that
differs, so a fresh InfluxDB converges without a manual step.

Two Flux tasks, defined once in `app/influx/tasks.py` and created or repaired by
`InfluxStore.ensure_tasks`: `raw_to_5m` runs every 5 minutes with a 1-minute offset and writes
`aggregateWindow(every: 5m, fn: mean, createEmpty: false)` into the 5-minute bucket;
`5m_to_1h` runs every hour with a 5-minute offset and rolls the 5-minute bucket into the
hourly one the same way. The offset leaves room for a late report without widening the
window.

The resolution rule lives in one function, `app.influx.queries.choose_resolution`, and no
client can override it: a window of at most six hours reads the raw bucket, at most 30 days
reads the 5-minute rollup, and anything longer reads the hourly one. Alert evaluation never
reads either store: it evaluates the report in hand.

## Background workers

Every periodic loop runs inside the one backend process and is registered in
`app/workers/scheduler.py`; there is no broker and no separate worker container. Each job
owns its own session, transaction boundary and idempotency rule. A tick that raises is
logged with its message redacted and recorded in that job's `last_error`, which
`GET /api/v1/system/health` and `GET /healthz` publish; the loop keeps its cadence and the
next successful tick clears the error. One failing job never delays or cancels another, and
every job runs its first tick immediately at startup.

| Job | Cadence | What one tick does | Module |
|---|---|---|---|
| `liveness` | 15 s | Marks a host `degraded` past 1.5 report intervals and `down` at three, opening and closing `host_status_events` and the synthetic `Host down` alert instance | `app/workers/liveness.py` |
| `evaluation` | 15 s | Sweeps the stored rule state for hosts whose reports have gone stale; ingest does the in-hand half | `app/workers/evaluation.py` |
| `topology` | 30 s | Rebuilds the topology snapshot from the in-memory inventories and the `hosts` rows; keeps the previous snapshot and reports `stale: true` if it fails | `app/workers/topology_worker.py` |
| `log_partitions` | 1 h | Creates tomorrow's `log_entries` partition, drops partitions past `FLEETVIEW_LOG_RETENTION_DAYS`, repairs today's, one `job_runs.run_key = 'partition:<date>'` per UTC day | `app/workers/log_partitions.py` |
| `retention` | 1 h | Deletes the rows past each window in bounded batches of 10,000, one savepoint per table, and drops expired log partitions | `app/workers/retention.py` |
| `influx_tasks` | 10 min | Recreates any missing InfluxDB bucket or rollup task; a failure degrades storage in the health report rather than failing the job | `app/workers/scheduler.py` (`bootstrap_influx`) |
| `agent_channels` | 10 s | Closes agent control channels that have gone silent past the deadline; the registry pings each agent every 20 s and treats 30 s of silence as dead | `app/agent_hub/registry.py` |
| `housekeeping` | 60 s | Purges expired single-use stream tickets and closes terminal sessions that are idle past 15 minutes or past their 8-hour maximum | `app/security/tickets.py`, `app/services/actions.py` |

Two pieces of state cross a restart through PostgreSQL rather than through these loops: open
uptime intervals are reconciled at startup (`app.services.uptime.reconcile_open_intervals`),
and the notification workers and the InfluxDB bootstrap are started by the lifespan in
dependency order. Close codes on the agent channel are `1001` when the backend shuts down,
`1008` on an authentication refusal (after which the agent stops rather than reconnecting
in a storm) and `1011` on a protocol error.

## Scale limits

The sizing target is 200 hosts, four metric families and two samples a minute (the 30-second
default interval), which is about 400 reports a minute and around 1,800 InfluxDB series in
total. It is a stated sizing, not a benchmark: no load harness ships with the product.

The backend is one process, and a few pieces of state live only inside it: the realtime hub
with its per-connection queues, the agent channel registry (`host_id` to socket), the
per-host single-flight guard around evaluation, the ingest dedupe window, the rate-limit
token buckets, the stream tickets, the terminal session map and the notification queues.
Running two replicas against one database would split stream routing and alert state rather
than scale it, so horizontal scale-out is out of scope and the deployment model is one
process scaled vertically. `app/agent_hub/registry.py` and `app/security/tickets.py` both
say so at the point the state is declared.

Measured limits that are fixed rather than tunable, the rate limits, the sizing arithmetic
and the list of capabilities deliberately left out are in
[operations.md](operations.md); the retention windows and their enforcement mechanism are
there too.
