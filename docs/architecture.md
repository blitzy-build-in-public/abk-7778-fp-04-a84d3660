# Fleetview architecture

Fleetview monitors a fleet of Linux servers from one browser session. A static Go agent runs
on every managed host, a single Python FastAPI process is the control plane, a React
dashboard renders what that process serves, InfluxDB holds the metric series and PostgreSQL
holds the configuration, the alert state and the record of what happened. This document is
for an engineer joining the project: it states what each component is and where it runs
(`## Component topology`), where the boundary between a managed host and the control plane
lies (`## The trust boundary`), what happens to a report, a log batch, an alert, an operator
action and a browser socket (`## Data flows`), which store holds what and why
(`## The store split`), how pushed state reaches the dashboard (`## Real-time delivery`),
which periodic work the control plane runs (`## Background workers`), and what bounds the
deployment (`## Scale, limits and seams`).

## Related documents

- [docs/api.md](api.md) — every endpoint, the error envelope, the WebSocket ticket flow with
  its heartbeat and close codes, and the rate limits.
- [docs/agent.md](agent.md) — installing, configuring, upgrading and removing the agent, the
  keys of `agent.yaml`, and the host privileges it requires.
- [docs/operations.md](operations.md) — the per-store retention table, what must be backed up
  and how a restore is performed, the failure playbooks, and the full list of capabilities
  left out of the product.
- [docs/acceptance.md](acceptance.md) — how to bring the stack up and reproduce every
  acceptance check, with the evidence each one leaves.
- [README.md](../README.md) — what the product is, the quick start, and the map from each
  requested feature to what delivers it.

**In one sentence.** Fleetview is a hub-and-spoke control plane with an agent data plane: one
uvicorn process owns ingest, threshold evaluation, the realtime hub, the periodic workers and
the HTTP and WebSocket API; PostgreSQL and InfluxDB are reached by that process alone; and
every managed host dials out to it.

## Component topology

| Component | Responsibility | Process and deployment unit | Build tooling and manifest | Listens on | Called by |
|---|---|---|---|---|---|
| `fleetview-agent` | Collects the four metric families and the host inventory, tails the configured log files, runs the health probes and executes every allowlisted host action (PTY, Docker, deploy); spools and retries while the control plane is away | One static binary per managed host under `deploy/agent/fleetview-agent.service`, as the unprivileged `fleetview` user; in the local stack one process per simulated host, supervised by `tini` and `deploy/simhost/entrypoint.sh` | `make agent` → `CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build … ./cmd/fleetview-agent`; module `agent/go.mod`; installation `deploy/agent/install.sh`, `deploy/agent/uninstall.sh`, `deploy/agent/agent.yaml.example` | Nothing — outbound only | The operating system (systemd, or `deploy/simhost/entrypoint.sh` on a simulated host); in steady state the backend, over a control channel the agent itself opened |
| Backend — API, SPA host and workers | Agent ingest, the control-channel registry, threshold evaluation, notification dispatch, the dashboard API and WebSocket hub, the built SPA and the nine periodic jobs | One container `backend`, one uvicorn process `python -m uvicorn app.main:app`; the image entrypoint runs `python -m alembic upgrade head` before it | `backend/Dockerfile` — two stages, `node:22.24.0-alpine3.25` builds the SPA and `python:3.12.16-slim-trixie` runs the app; manifests `backend/requirements.txt`, `frontend/package.json` | `8000`, HTTP and WebSocket | Dashboard browsers and agents |
| PostgreSQL | Identity, configuration, alert rules and state, alert instances and events, notification records, service discovery and health history, availability intervals, deployments, the audit trail, the day-partitioned log lines and worker progress | Container `postgres`, `postgres:17.12-alpine3.25` | Image only; the schema comes from `backend/alembic/versions/` and the entities from `backend/app/db/models.py` | `5432` | The backend only |
| InfluxDB | Metric samples and their 5-minute and 1-hour rollups | Container `influxdb`, `influxdb:2.10.3`, long-running | Image only; the organisation, token and buckets come from the container environment, and the two rollup tasks are created by the backend at startup (`backend/app/influx/tasks.py`) | `8086` | The backend only |
| Simulated managed hosts ×3 (`sim-host-a`, `sim-host-b`, `sim-host-c`) | Run the real agent binary against real services, rotating log files, a real git checkout and a container runtime | Containers built from `deploy/simhost/Dockerfile` on `debian:13.8-slim`, with `tini` as PID 1 and `deploy/simhost/entrypoint.sh` standing in for systemd; the host daemon's socket is mounted so a co-located agent can act on containers | `deploy/simhost/Dockerfile`; the per-host configuration is `deploy/simhost/agent.yaml` rendered at container start | Nothing published to the host — nginx `8080` and redis `6379` on the compose network only | Nothing; their agents dial out to `backend` |
| Mailpit | SMTP capture plus an HTTP API for asserting email delivery | Container `mailpit`, `axllent/mailpit:v1.35.1` | Image only | `1025` SMTP, `8025` HTTP API and web UI | The backend over SMTP; a reviewer or the acceptance suite over the API |
| Slack stub | Records every Slack webhook POST and answers the health probe the stack waits on | Container `slackstub`, `python:3.12.16-slim-trixie`, standard library only | `deploy/slackstub/main.py`, mounted read-only — no build step and no packages beyond the base image | `8099` | The backend |
| Seed job | Creates the bootstrap administrator, the three host records with their agent tokens, the four default alert rules and the system-owned `Host down` rule, one service check, one deployment target and two log sources per host, and writes each host's id, token and control-plane row ids into the `seed-data` volume | One-shot container, `restart: "no"`; `python -m app.cli seed` in the backend image | The backend image itself; entry point `backend/app/cli.py` | Nothing | Compose, once the backend is healthy |

The backend's routes are discovered rather than listed: `app.main` mounts every
`backend/app/api/routes_*.py` module that publishes a `router` under `/api/v1`, so a new surface
reaches the application by adding its module. The dashboard bundle is served from
`/app/static` in the runtime image, or from the checkout's `frontend/dist` for a backend run
natively from the repository, with an `index.html` fallback for client-side routes that never
shadows an API path. `GET /healthz` is the one unauthenticated endpoint that is not part of
signing in: `POST /api/v1/auth/login` is public because it issues the credentials, and
`POST /api/v1/auth/refresh` carries no authentication dependency because it authenticates
by the refresh cookie alone. Every other API route requires an access token or, on the
agent routes, the host's agent token.

```mermaid
flowchart LR
    subgraph host["Managed host"]
        AG["fleetview-agent<br/>collector · reporter · tailer<br/>channel · docker · probe"]
        DS["Docker daemon<br/>/var/run/docker.sock"]
        LOG["Configured log files"]
        UNIT["systemd units and processes"]
        REPO["Deployment checkout"]
    end

    subgraph plane["Control plane"]
        API["FastAPI backend<br/>ingest · evaluator · hub · API"]
        PG[("PostgreSQL 17<br/>config · alerts · logs · audit")]
        IFX[("InfluxDB 2.x<br/>raw · 5m · 1h")]
        WEB["React dashboard<br/>served by the backend"]
    end

    subgraph ext["External systems"]
        SMTP["SMTP relay<br/>Mailpit locally"]
        SLACK["Slack incoming webhook<br/>slackstub locally"]
        GIT["git remote"]
    end

    AG -->|"POST /api/v1/agent/reports"| API
    AG -->|"POST /api/v1/agent/logs"| API
    AG -->|"WSS /api/v1/agent/channel, initiated by the agent and carrying frames both ways"| API
    AG -->|"Docker Engine API over the unix socket"| DS
    AG -->|"read only"| LOG
    AG -->|"read unit state; systemctl restart the configured unit on a deploy"| UNIT
    AG -->|"git fetch, rev-parse, reset"| REPO
    REPO -->|"git fetch"| GIT
    API -->|"SQL over asyncpg"| PG
    API -->|"Flux write and query"| IFX
    WEB -->|"HTTPS and WebSocket"| API
    API -->|"SMTP submission"| SMTP
    API -->|"HTTPS POST (plain http to the local stub)"| SLACK
```

**Startup and health ordering.** Compose expresses bring-up as conditions rather than sleeps.
`postgres` healthy (`pg_isready`) and `influxdb` healthy (`influx ping`) gate the backend. The
backend image entrypoint runs `alembic upgrade head` and then `exec`s uvicorn, whose lifespan
calls `scheduler.bootstrap_influx` → `ensure_buckets()` and `ensure_tasks()` before the
application serves a request; the compose health check is `GET /healthz`, which reports
database and storage reachability separately and answers `503` only while PostgreSQL is
unreachable. The one-shot `seed` job runs only after the backend is healthy, and writes each
host's id, one-time token and control-plane row ids into the `seed-data` volume. The three
simulated hosts start only after that job exits successfully, so every agent boots with a token
that already exists. An agent tolerates being started first regardless: it retries with backoff
and spools its reports meanwhile, so the ordering is an optimisation and never a correctness
dependency.

## The trust boundary

Two sides, one crossing.

**Host side — what a host administrator grants the agent.** Membership of the `docker` group
for the daemon socket, which is root-equivalent on that host; read access to the log paths
listed in its configuration, typically through the `adm` group; permission to restart the
units or compose services named in its deployment targets; and a login shell for the terminal
session. The agent is the only component with host privilege, and its privileged surface is
three fixed allowlists: the seven Docker daemon calls compiled into the binary
(`agent/internal/docker/allowlist.go`), the log sources and their `allowed_roots`
(`agent/internal/config`), and the deployment targets (`agent/internal/channel/deploy.go`).

**Control-plane side — what the backend holds.** PostgreSQL, InfluxDB, the dashboard, alert
evaluation, the notification secrets and the job scheduler. It holds no SSH key, no host
password, no Docker certificate and no host-side credential of any kind: an agent token exists
in plaintext only in `/etc/fleetview/agent.token` on its host and as an argon2id hash in
`host_tokens`.

**What crosses the boundary**, exhaustively:

| Crossing | Direction | Authenticated by |
|---|---|---|
| `POST /api/v1/agent/reports` | agent to control plane | `Authorization: Bearer <agent token>` plus `X-Fleetview-Host-Id` |
| `POST /api/v1/agent/logs` | agent to control plane | the same two headers |
| `WSS /api/v1/agent/channel` | agent to control plane, one socket per host | the same two headers on the handshake |

All three are outbound from the host. Nothing in the control plane can open a connection to a
managed host, and no host credential exists on the control-plane side to make that possible.
The only operator authority that crosses the boundary is a typed frame naming a configured
object id — a container id the host itself just listed, a log source id, a deployment target
id and a commit sha the agent resolves from the remote, a terminal session id the backend
minted. The agent re-validates every one against its own configuration and allowlists before
acting, so a compromised control plane cannot turn an agent into an arbitrary file reader or
command runner. The frame surface is closed by construction: the agent's router dispatches on
a fixed set of operation names in `agent/internal/channel/frames.go` and answers anything else
with `unsupported`.

**The privilege model.** Every operator operation is a typed frame the agent executes locally.
The control plane holds no host authority, so the table below is the whole of what an operator
can cause a host to do from the browser.

| Operation | Agent surface | Control-channel operation | Host privilege | Constrained by | Recorded in |
|---|---|---|---|---|---|
| List containers | `docker` client — `ContainerList` | `docker.list` request/response | `docker` group on the socket | The host's `container_label_filter` | Nothing — read-only and high frequency |
| Inspect one container | `ContainerInspect` | `docker.inspect` | The same | The id must be one that host just listed | Nothing |
| Read container logs | `ContainerLogs` | `docker.logs` stream | The same | The same listed-id rule, and a bounded `tail` | A `host_actions` row per stream, carrying the container id and its duration |
| Start, stop, restart a container | `ContainerStart`, `ContainerStop`, `ContainerRestart` | `docker.start`, `docker.stop`, `docker.restart` | The same | The same listed-id rule | `host_actions`, with the actor and the container id |
| Pull an image | `ImagePull` | `docker.pull` stream | The same | The reference grammar, the host's `registry_allowlist` and, when configured, its `image_allowlist` | `host_actions` |
| Tail and search log files | Tailer; `logs.read` backfill | `POST /api/v1/agent/logs`; `logs.read` | Read access to the configured paths | The source must be configured and under `allowed_roots` | `host_actions` for a backfill read |
| Service and health probes | Probe runner | Inside the periodic report and `probe.run` | `/proc` and socket reads | The checks come from host configuration | No per-probe row |
| Deploy and roll back | Deploy runner | `deploy.run`, `deploy.rollback` streams | Git access to the configured checkout, permission to restart the configured service | A target id from host configuration, and a 40-hex commit the agent resolves | `deployments` and `host_actions` |
| Open ports and connections | Collector | Inside the periodic report | `/proc` reads | None needed | The topology snapshot only |
| Interactive shell | PTY | `pty.open`, then `pty.data` and `pty.input`, `pty.resize`, `pty.close` | A login shell as the agent's user | The operator role, the geometry bounds and the per-host session cap | `host_actions` session metadata; never keystrokes |

Three properties hold that a table cannot show. The agent's Docker client is exactly seven
daemon calls — `ContainerList`, `ContainerInspect`, `ContainerLogs`, `ContainerStart`,
`ContainerStop`, `ContainerRestart` and `ImagePull` — and there is no code path to `exec`,
`attach`, `create`, `archive`, `export`, `copy`, `update` or `remove`, so a request cannot
reach them however it is shaped. Git runs as `git -C <configured repo_path> fetch`,
`rev-parse` and `reset --hard <sha>`, and the service action is one of two forms configured on
the host, with every element built from host configuration: `systemctl restart <unit>`, or
`docker compose -f <compose_file> up -d --no-deps <service>`. And no host operation passes
through a shell: every external command is `exec.Command` with an argv array, the PTY is
spawned as `exec.Command(shell, "-l")` with no `-c` argument, and request text never reaches
an argv. Log paths are opened only under the configured `allowed_roots`, and terminal
keystrokes are never recorded.

**Three separate authentication schemes.** A dashboard user presents an argon2id-hashed
password and receives a short-lived JWT plus a refresh cookie; an agent presents its per-host
token, which the backend holds only as an argon2id hash; and the backend's own access to
PostgreSQL and InfluxDB is trusted internal traffic over the compose network with a
connection credential and an API token that no agent and no browser ever sees. Agent routes
and dashboard routes share no verifier: an agent token cannot call a dashboard endpoint and a
dashboard JWT cannot call an agent endpoint. The wire details are in
[docs/api.md](api.md), and the on-host token file and its permissions are in
[docs/agent.md](agent.md).

**The terminal the request calls an SSH terminal** is a real PTY spawned by the agent, rendered
by xterm.js in the browser, and transported over a WebSocket that terminates at the backend
and is bridged to the agent as `pty.data` frames on the host's control channel. The operator
experience is an SSH-grade shell; the transport is the agent's already-authenticated outbound
channel rather than a second inbound path to the host. A managed host therefore needs no
inbound port, and the control plane stores no SSH private key, no host password and no
certificate.

## Data flows

### Write path: a report

1. The agent's reporter posts one report to `POST /api/v1/agent/reports`. The route
   authenticates the host from its token and host-id header, applies the per-host rate limit
   ([docs/api.md](api.md) lists the published limits), and hands the payload to
   `app.services.ingest.ingest_report`.
2. `ingest_report` refuses a report naming another host, refuses a `schema_version` outside
   `SUPPORTED_SCHEMA_VERSIONS`, and claims `(host_id, sequence)` against a process-local window
   of the 64 newest sequences per host. A claim already taken means a duplicate.
3. On a first arrival the report is evaluated against the alert rules
   (`app.services.alerting`), folded into service discovery
   (`app.services.discovery.apply_inventory`), recorded on the `hosts` row (last report time,
   agent version, clock offset), folded into the host's availability interval, and — when the
   host carried an open synthetic `host_down` instance — resolved. Evaluation and discovery
   each run inside their own savepoint, so a defect in either costs that report's evaluation
   or its discovery and never the accepted report itself.
4. The transaction commits, and only then are the samples written to InfluxDB as one batch
   (`app.influx.client.build_points`). Evaluation is therefore durable before the store is
   touched: during an InfluxDB outage alerting and notification continue, ingest answers `503`,
   and the agent spools the report and retries it.
5. The answer is `202 Accepted`. The agent derives `clock_offset_ms` from the response's `Date`
   header and reports it on the next payload.
6. The accepted report's inventory (interfaces, listening sockets, connections, processes,
   units, containers) is handed to `app.services.topology.record_inventory`, which keeps it in
   process memory for the snapshot refresh. Nothing about the inventory is stored in a table.

Ingest is idempotent per `(host_id, sequence)`. A duplicate skips evaluation and discovery, so
a retry cannot advance a breach count twice, but its samples are still written at the report's
original `collected_at`, because after a storage outage the retry is the only chance that
window has of reaching InfluxDB. Nothing on this path inserts a row per sample: PostgreSQL
writes happen only when a state changes, when the host row is touched, or when an alert event
is recorded.

The agent's half of this path is `agent/internal/reporter`: a 10-second request timeout, a
bounded NDJSON spool at `spool_max_bytes` with oldest dropped first and the dropped count
reported as `spool_dropped` on the next accepted report, and exponential backoff from 1 s to a
60-second ceiling with 20 % jitter. Spooled reports flush oldest first.

Liveness is a separate loop. `app.workers.liveness` runs every 15 seconds and compares
`hosts.last_report_at`, the backend receipt time, against the host's own reported interval:
past 1.5 intervals the host is `degraded` and at three intervals it is `down`, which closes
its `up` interval, opens a `down` one in `host_status_events` and opens the synthetic
`Host down` alert instance through `app.services.alerting.host_down`. An accepted report or a
control-channel connect (`app.services.presence`) resolves both. A silent host's metric alerts
stay as they are and are not re-evaluated while it is quiet.

### Write path: log lines

The agent's tailer follows the paths an administrator configured and no others. It identifies a
file by device and inode, so a rename-and-create rotation is survived by holding the descriptor
across the rename and reopening the new path, and truncation is detected and rewound; positions
are persisted under `state_dir` so a restart resumes rather than re-shipping the file. Lines
travel in batches to `POST /api/v1/agent/logs`, which validates the agent credential and refuses
a source that is unknown or disabled on that host, and inserts the batch into the day partition
of `log_entries` that holds the lines' timestamps. PostgreSQL maintains the `tsvector` column
and the GIN index that the search query reads. A missing day partition is a visible state
rather than a silent drop: the insert fails, `partition_health()` reports the gap through
`GET /api/v1/system/health`, and the next partition-maintenance tick repairs it.

### Read path: charts and the resolution rule

The resolution rule is stated here once and applied in one function. A chart window of six
hours or less reads `fleetview_raw`; a window longer than six hours and up to 30 days reads
`fleetview_5m`; anything longer reads `fleetview_1h`. `app.influx.queries.choose_resolution`
makes the choice server-side, and `GET /api/v1/hosts/{id}/metrics` accepts no client-supplied
step, so no screen can ask for a month of 30-second samples.

The two rollups that keep that true are Flux tasks defined in `backend/app/influx/tasks.py` and
created or repaired by `ensure_tasks`: `raw_to_5m` runs every 5 minutes with a 1-minute offset
and writes `aggregateWindow(every: 5m, fn: mean, timeSrc: "_start", createEmpty: false)` into
the 5-minute bucket; `5m_to_1h` runs every hour with a 5-minute offset and rolls the 5-minute
bucket into the hourly one the same way. Each task ranges over `every`, which inside a task is
the last complete window on the grid ending at its scheduled instant — `[T-5m, T)` and
`[T-1h, T)` — and `timeSrc: "_start"` stamps every point with the start of the window it
summarises, so a 5-minute point sits at `s` for the samples in `[s, s+5m)` and the hourly task's
`[H, T)` covers exactly the twelve 5-minute points of the hour. The offset leaves room for a
late report without widening the window: the task executes its offset after the scheduled
instant while `now()` and the range still end there. A read of a rollup bucket — the host
chart, `GET /api/v1/hosts/{id}/metrics`, or the fleet overview's sparkline trend,
`GET /api/v1/hosts/summary` — returns those stored points as stored: the resolution is the
bucket, and an `aggregateWindow` over them would re-window points that already lie on the grid
and relabel each to the next window's stop. Alert evaluation never reads either store: it
evaluates the report in hand.

### Read path: reports, SLA and incidents

The SLA report and the incident timeline read PostgreSQL only. Available time is the sum of the
`up` intervals in `host_status_events` that overlap the window, downtime and incident counts
come from `alert_instances` and `alert_events`, and mean time to acknowledge and to resolve come
from the same timestamps. InfluxDB contributes one optional figure — an hourly availability
count from the rollup bucket — which is displayed beside the reported number as a reconciliation
value and is never the reported one.

### Control path: an operator action

```
browser --> HTTP request --> app.services.actions (validated values, role, capacity, audit)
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
host's channel, and nothing in it contacts a host or runs a process. What travels is a validated
value rather than text: a container id the host itself just listed, an image reference that
passed the reference grammar and the host's own registry allowlist, a session id the backend
minted, a deployment target id plus the commit the agent resolved. Each action opens one
`host_actions` row; an action that outlives its request — a terminal session, a streamed pull, a
container log stream — is opened with the duration still null and completed when it ends.

Interactive terminal sessions follow the same path with the PTY frame family. Creating a
session (`POST /api/v1/hosts/{id}/terminal/sessions`) checks the operator role and the per-host
session cap, then mints a session id and a ticket bound to it. The backend opens a `pty.open`
stream on the host's channel and pipes `pty.data` frames both ways; browser frames are `input`,
`resize`, `pause`, `resume` and `close`. Closing the browser socket sends `pty.close`, the agent
sends SIGHUP to the process group and reports `pty.exit`, and the audit row is completed with
who, where and how long. A host or agent restart drops the channel and the browser is told the
session closed rather than left pretending to be connected; a backend restart loses its
sessions, and the agent's own orphan reaper ends the PTY when the pings stop.

Deploy and rollback are their own orchestration in `app.services.deployments`: it records the
`deployments` row, sends one `deploy.run` or `deploy.rollback` frame, relays the agent's
streamed output and records the outcome with the resolved `from_sha` and `to_sha`. Idempotency
per request id lives in `job_runs` (`job='deployment'`, `run_key=<request_id>`), so a retried
request cannot restart a service twice. A host without systemd refuses a `systemd` target with
`systemd_unavailable` before any git work runs.

### Clock handling

Reports carry the host's own `collected_at` and its measured `clock_offset_ms`. The agent
derives the offset from the backend's `Date` header on each accepted ingest response and keeps
it as a smoothed value; the InfluxDB point timestamp is `collected_at` shifted by that offset,
so a drifting host's samples land on the fleet clock without acquiring a phantom gap. Liveness
and alert windows use the backend receipt time plus breach counts, never the host clock, so a
host with a fast clock cannot look alive while it is silent and a slow one cannot stretch a
window. `hosts.clock_offset_ms` is the one field the offset is stored in — there is no separate
skew flag — so the dashboard derives its `clock_skew` warning from that number at read time and
the warning can never disagree with the value it describes. No clock fact changes an evaluation
result.

### Failure behaviour the design depends on

| Failure | What the product does |
|---|---|
| InfluxDB unreachable | Ingest has already evaluated and committed, so alerting and notifications continue; the sample write answers `503 storage_unavailable`, the agent spools the report and retries it, and the retry is a duplicate for evaluation that still gets its samples written |
| PostgreSQL unreachable | The store-backed routes answer `503 storage_unavailable`, `/healthz` answers `503` and the compose health check reports the container unhealthy; agents spool meanwhile, and no partial write survives a request |
| InfluxDB unreachable on a chart read | The endpoint answers `503 storage_unavailable` rather than an empty series, so an outage is never shown as a host with no history |
| Docker daemon unreachable for a host | That host's container surface answers `runtime_unavailable` and the refusal is audited; its monitoring, alerting and log tailing continue, and no other host is affected |
| Host stops reporting | The liveness sweep marks it `degraded` and then `down`, the dashboard shows it down with the age of its last report, and a chart with no data in the window says so; a report whose cycle carried no CPU sample writes no `cpu` point at all, so the series shows a gap rather than a zeroed point that would read as 100 % busy |
| Notification channel failing | The failure is a `notification_deliveries` row and the channel's own circuit breaker; evaluation and the other channel are unaffected |

The same discipline runs through the browser surfaces: an empty chart is never drawn where the
truth is that the host stopped reporting, and an unavailable store, an offline agent and a dead
daemon each have their own visible state.

## The store split

| Concept | Store | Why there |
|---|---|---|
| Metric samples (cpu, mem, disk, net) | InfluxDB | Time-ordered numeric writes with retention the bucket enforces and rollups the bucket produces |
| Metric rollups (5m, 1h) | InfluxDB | Produced by the two Flux tasks; every long-range chart and the availability reconciliation read them |
| Users, sessions, roles | PostgreSQL | Small, transactional, joined with the audit trail |
| Host records, labels, agent tokens, host configuration (log sources, deployment targets, service checks) | PostgreSQL | Authoritative identity and configuration; the InfluxDB tag `host_id` refers to these rows and nothing else does |
| Alert rules, per-host overrides, rule state, alert instances, alert events, notification state and deliveries | PostgreSQL | A state machine with transitions and per-channel deduplication that has to survive a restart |
| Service catalogue and health transitions | PostgreSQL | Relational to hosts, and the input to the incident timeline |
| Host availability intervals (`host_status_events`) | PostgreSQL | Contractual uptime is computed from intervals, not from sample counts |
| Deployments and rollback targets | PostgreSQL | Transactional record of what ran where, with commit shas |
| `host_actions` audit | PostgreSQL | Durable and queryable by user and by host |
| Log lines | PostgreSQL, partitioned by day | Full-text search with `tsvector` and GIN; retention is a partition drop |
| Worker progress (`job_runs`) | PostgreSQL | Only where partial state would otherwise duplicate work: deployment idempotency, partition maintenance, and the bounded failure record of each ingest stage |
| Topology snapshot | Process memory, not stored | Derived from the inventories the reports carry and rebuilt every 30 seconds |
| Container state | Not stored | Always read live from the agent; a snapshot would be stale by the time it rendered |

Logs are in PostgreSQL rather than InfluxDB because they are a search problem: declarative day
partitioning makes retention a `DROP TABLE` with no vacuum debt, and `tsvector` with a GIN index
gives stemming and phrase search, where InfluxDB 2.x indexes tags only. Availability is in
PostgreSQL rather than InfluxDB because at a 30-second cadence a twenty-second blip reads as one
whole interval, so the contractual figure has to come from state intervals.

**Where the two stores touch one concept, PostgreSQL is authoritative.** Host identity, labels
and configuration are PostgreSQL's; InfluxDB carries `host_id` as a tag and nothing else about
the host. Alert state and history are PostgreSQL's even though the values that triggered them
came from InfluxDB. Uptime is PostgreSQL's and is computed from `host_status_events`, with the
hourly availability count from InfluxDB shown beside it as reconciliation only.

### The time-series model and its cardinality

Four measurements, with the tags and fields exactly as the write path emits them:

| Measurement | Tags | Fields (all written as floats) |
|---|---|---|
| `cpu` | `host_id`, `cpu=cpu-total` | `usage_user`, `usage_system`, `usage_idle`, `usage_iowait`, `usage_steal` |
| `mem` | `host_id` | `used_percent`, `used_bytes`, `available_bytes`, `total_bytes`, `cached_bytes`, `swap_used_percent` |
| `disk` | `host_id`, `device`, `path`, `fstype` | `used_percent`, `used_bytes`, `free_bytes`, `total_bytes`, `inodes_free` |
| `net` | `host_id`, `interface` | `recv_bps`, `sent_bps`, `recv_errors`, `sent_errors` |

`usage_total` is derived as `100 − usage_idle` at alert evaluation and is never stored twice, so
a CPU rule and a CPU chart cannot disagree. A `tmpfs` filesystem is written like any other but
is excluded from alert evaluation, so a RAM-backed mount cannot page anybody. A tag value the
agent could not determine is written as the literal `unknown` rather than dropped, because an
empty tag value makes InfluxDB reject the whole batch and take the other metric families of the
same report with it.

The cardinality is bounded by construction. Each host holds one `cpu` series (the whole-host
aggregate, tagged `cpu=cpu-total`), one `mem` series, one `disk` series per filesystem and one
`net` series per interface — nine series on a host with four filesystems and three interfaces,
and about 1,800 series across a 200-host fleet. Per-core CPU series, per-container series, PIDs
and log text are deliberately not tags: each of them multiplies cardinality across the fleet
without adding a grouping that any dashboard query groups by.

| Bucket | Shard group | What reads it |
|---|---|---|
| `fleetview_raw` | 1 day | Charts over six hours or less, at the report interval |
| `fleetview_5m` | 7 days | Charts over more than six hours and up to 30 days |
| `fleetview_1h` | 7 days | Longer-range charts and the SLA availability reconciliation |

The bucket names are configuration (`FLEETVIEW_INFLUX_BUCKET_RAW`, `_5M`, `_1H`), and
`InfluxStore.ensure_buckets` creates a missing bucket with the shape above and repairs one that
differs, so a fresh InfluxDB converges without a manual step. The retention window each bucket
enforces, and the window of every PostgreSQL table, are in the retention table of
[docs/operations.md](operations.md).

### The relational model

The entities themselves live in `backend/app/db/models.py` and the schema changes in
`backend/alembic/versions/`. The tables the architecture depends on, by group:

- **Identity** — `users`, `sessions`, `hosts`, `host_tokens`, `host_labels`.
- **Host configuration** — `log_sources`, `deployment_targets`, `service_checks`.
- **Alerting** — `alert_rules`, `alert_rule_overrides`, `alert_rule_state` (the breach counts,
  keyed by host, rule and target), `alert_instances`, `alert_events`, `notification_state` (the
  one place a repeat is suppressed), `notification_deliveries` (the per-attempt record).
- **Discovery** — `services`, `services_health_events`.
- **Uptime** — `host_status_events`, the sole input to contractual uptime.
- **Deployments** — `deployments`.
- **Audit** — `host_actions`.
- **Logs** — `log_entries`, partitioned by day, with a `tsvector` column and a GIN index.

`log_entries` carries `host_id` and `source_id` as plain columns with no foreign key, on purpose:
dropping an expired day partition must never touch configuration. Two constraints carry the
alerting state machine: the partial unique index `uq_alert_instances_open` over
`(host_id, rule_id, target)` for instances that are not resolved, which is what makes one
incident one row, and the primary key of `alert_rule_state`, which is what makes a breach count
survive a restart.

## Real-time delivery

`WS /api/v1/stream` is the dashboard's push surface. Its handler lives in
`backend/app/api/routes_system.py` and the fan-out in `backend/app/services/realtime.py`. Every
push is one envelope, defined once as `StreamEnvelope`:

```json
{"v": 1, "type": "host.status", "topic": "fleet", "ts": "2026-05-04T10:15:30Z", "seq": 42, "data": {}}
```

| Message type | What it announces |
|---|---|
| `host.status` | A host crossed a status boundary |
| `host.metric_summary` | A host's latest summary for a fleet view |
| `alert.state` | An alert instance changed state |
| `alert.event` | An event was recorded against an instance |
| `service.health` | A discovered service's health changed |
| `deployment.status` | A deployment or rollback changed status |
| `action.result` | An operator action finished |
| `stream.lagged` | This connection dropped envelopes and should refetch |

| Topic | What a subscriber receives |
|---|---|
| `fleet` | Fleet-level host status and metric summaries |
| `alerts` | Alert state and alert events |
| `host:<host_id>` | One host's status, metric summary, service health and action results |
| `deploy:<deployment_id>` | One deployment's progress |

A subscriber names the topics it wants. A topic that is not one of those four forms is refused;
a topic naming a host or deployment the hub does not know is refused; a topic the connection's
role may not read is dropped silently; and a connection may hold at most 50 topics. `seq` is
per connection, so a gap is the client's own signal that it missed an envelope. The hub fans out
in memory and touches no store, so a push never waits on PostgreSQL or InfluxDB.

| Surface | Delivery | Cadence |
|---|---|---|
| Fleet overview: host status, last-report age, active alerts | push on `fleet`, with a polling fallback | event-driven, 15 s fallback |
| Host detail charts | poll `GET /api/v1/hosts/{id}/metrics` | 30 s |
| Containers | poll, plus a push on the action result | 15 s |
| Container logs | `WS /api/v1/hosts/{id}/containers/{cid}/logs` | as the daemon emits |
| Terminal | `WS /api/v1/terminals/{session_id}` | per keystroke and per PTY read |
| Log tail | `WS /api/v1/logs/tail` | batches every 500 ms |
| Alerts page | push on `alerts`, plus a poll | event-driven, 30 s fallback |
| Deployment progress | push on `deploy:<id>`, plus a poll while a run is active | event-driven, 10 s fallback |
| Topology | poll `GET /api/v1/topology` | 30 s, from the server-side snapshot |
| Services and health | push on `host:<id>`, plus a poll | event-driven, 30 s fallback |
| Uptime, SLA report, incident timeline | on demand | per query |

**Backpressure.** Every dashboard subscriber has a queue of 1,000 envelopes; when it overflows
the oldest are dropped, a `stream.lagged` envelope is queued in their place and the client
refetches the topics it names. A slow browser therefore costs its own connection and never the
server's memory. Terminal streams use explicit flow control instead of dropping: when the
browser's buffer passes its high-water mark it sends `pause`, the agent stops draining the PTY
and the program receives real terminal backpressure, and `resume` below the low-water mark
restarts it — the same mechanism ttyd uses.

Browser sockets authenticate with a single-use ticket minted over an authenticated HTTP call or
by the terminal session-creation response; [docs/api.md](api.md) records the ticket's lifetime,
the flow that mints and consumes it, and the heartbeat and close codes of each socket. A backend
restart loses the subscriptions, the tickets and the terminal sessions by design, and
[docs/operations.md](operations.md) lists exactly what a restart keeps and what it loses.

## Background workers

Every periodic loop runs inside the one backend process and is registered in
`backend/app/workers/scheduler.py`; there is no broker and no separate worker container. Each job owns
its own session, its own transaction boundary and its own idempotency rule. A tick that raises
is logged with its message redacted and recorded in that job's `last_error`, which the
authenticated `GET /api/v1/system/health` publishes as `workers.jobs[]`; the loop keeps its
cadence and the next successful tick clears the error. The unauthenticated `GET /healthz`
publishes the same `workers` `ok` and `detail` — a failing job still turns `workers.ok` false and
is named in that detail — while omitting the per-job list, whose error text can name the store's
address or a filesystem path. One failing job never delays or cancels another, and every job
runs its first tick at startup.

| Job | Cadence | What one tick does | Module |
|---|---|---|---|
| `liveness` | 15 s | Marks a host `degraded` past 1.5 report intervals and `down` at three, opening and closing `host_status_events` and the synthetic `Host down` instance | `backend/app/workers/liveness.py` |
| `evaluation` | 15 s | Sweeps the stored rule state so a rule edit lands on values already stored; ingest does the in-hand half | `backend/app/workers/evaluation.py` |
| `topology` | 30 s | Rebuilds the snapshot from the in-memory inventories and the `hosts` rows; keeps the previous snapshot and reports `stale: true` when a rebuild fails | `backend/app/workers/topology_worker.py` |
| `log_partitions` | 1 h | Creates tomorrow's `log_entries` partition, drops the partitions past the log retention window and repairs today's, one `job_runs.run_key` per UTC day | `backend/app/workers/log_partitions.py` |
| `retention` | 1 h | Deletes the rows past each table's window in bounded batches of 10,000 with one savepoint per table, and drops expired log partitions | `backend/app/workers/retention.py` |
| `influx_tasks` | 10 min | Recreates a missing bucket or rollup task; a failure degrades storage in the health report rather than failing the job | `backend/app/workers/scheduler.py` (`bootstrap_influx`) |
| `agent_channels` | 10 s | Closes agent control channels that have gone silent past the deadline; the registry pings each agent every 20 s and treats 30 s of silence as dead | `backend/app/agent_hub/registry.py` |
| `housekeeping` | 60 s | Purges expired stream tickets and closes terminal sessions that are idle or past their maximum duration, both fixed in the limits table of [docs/operations.md](operations.md) | `backend/app/security/tickets.py`, `backend/app/services/actions.py` |
| `uptime_closer` | 60 s | Repairs orphaned open availability intervals against `hosts.status` — closes duplicates and any interval that disagrees with the host's status — in one transaction, so a report lost around a status change cannot leave an interval wrong or doubled | `backend/app/services/uptime.py` (`reconcile_open_intervals`) |

Three pieces of state cross a restart through PostgreSQL rather than through these loops: open
uptime intervals are reconciled at startup (`app.services.uptime`) and again by the
`uptime_closer` job every 60 s, open alert instances and breach counts are already rows, and
pending notification work is bounded by the queue the lifespan drains and marks failed. The
lifespan starts the notification workers and the InfluxDB bootstrap before the scheduler, so no
job runs against a half-initialised process; the notification workers are started whether or not
PostgreSQL answered at startup, because the dispatcher's queue consumer recovers on its own once
the store answers, while the startup uptime reconciliation runs only when the store answered.

## Scale, limits and seams

**The sizing target** is 200 hosts, four metric families and two samples per minute — about 400
reports a minute and about 1,800 InfluxDB series in total. It is a stated sizing with
production-shaped correctness behind it, not a benchmark: no load harness ships with the
product, and the sizing arithmetic is in [docs/operations.md](operations.md).

**The seam.** The agent channel registry and the dashboard hub are the two largest stateful
in-process pieces, and both are single-process by design. Alongside them sit the smaller
in-memory structures that share the same assumption: the per-host single-flight guard around
evaluation, the ingest dedupe window, the rate-limit token buckets, the stream tickets, the
terminal session map and the notification queues. Running two backend replicas against one
database would split stream routing and alert state rather than scale it — a breach count scored
on one replica and a socket held on the other — so horizontal scale-out is out of scope rather
than half-implemented. `backend/app/agent_hub/registry.py` and `backend/app/services/ingest.py`
both say so at the point the state is declared, and [docs/operations.md](operations.md)
tabulates what a second replica would break. Everything else is a stateless loop over
PostgreSQL and InfluxDB: HTTP handling, evaluation, delivery, the workers.

**Other limits, in one glance.** One process, so no high availability and no replica; one
organisation with roles only, no multi-tenancy; local accounts only, no SSO, OIDC, LDAP, SAML or
MFA; Linux hosts only; no arbitrary command execution beyond the interactive shell, the seven
container verbs and the deploy runner; alerts notify per rule, with no grouping, escalation
policy, on-call schedule or maintenance window; logs stay in PostgreSQL, with no shipping to an
external SIEM and no parsing beyond the built-in format heuristics; no backup automation, no TLS
termination inside the stack, no InfluxDB 3.x path and no migration to one. The full list, with
the reasoning and the operator's answer for each, is the out-of-scope limitations section of
[docs/operations.md](operations.md).

### Where to find things

| Architectural concept | Where it lives |
|---|---|
| Ingest of a report: validation, dedupe, evaluation, store write | `backend/app/services/ingest.py` |
| Threshold evaluation, breach counting and the instance state machine | `backend/app/services/alerting.py` |
| Notification queues, retries, `Retry-After` and the circuit breaker | `backend/app/services/notifications.py` |
| The agent control-channel registry and request/stream lifecycle | `backend/app/agent_hub/registry.py` |
| Frame schema, stream routing and the agent ping/pong contract | `backend/app/agent_hub/protocol.py` |
| The dashboard hub: envelope, topics, per-connection queue | `backend/app/services/realtime.py` |
| The stream socket and the ticket endpoint | `backend/app/api/routes_system.py` |
| Ticket minting, binding and consumption | `backend/app/security/tickets.py` |
| Operator requests becoming frames, and the audit row each one opens | `backend/app/services/actions.py` |
| Control-channel presence turned into uptime intervals | `backend/app/services/presence.py` |
| Flux query builders and the resolution rule | `backend/app/influx/queries.py` |
| Sample writes, bucket convergence and task bootstrap | `backend/app/influx/client.py`, `backend/app/influx/tasks.py` |
| The periodic scheduler and its nine jobs | `backend/app/workers/scheduler.py` |
| Relational entities and schema migrations | `backend/app/db/models.py`, `backend/alembic/versions/` |
| The agent's collection of metrics and inventory | `agent/internal/collector/` |
| The agent's control channel: PTY, Docker, log backfill, deploy | `agent/internal/channel/` |
| Report transport, the spool and the retry policy | `agent/internal/reporter/` |
| The Docker verb set and the image-reference allowlist | `agent/internal/docker/allowlist.go` |
| Log following and the persisted positions | `agent/internal/tailer/` |
| The agent's entry point, flags and version | `agent/cmd/fleetview-agent/main.go` |
| The composed stack | `deploy/compose/docker-compose.yml` |
| The control-plane image and its SPA build stage | `backend/Dockerfile` |
