# Fleetview

Fleetview is a self-hosted fleet operations console: one browser session for a whole estate
of Linux servers. A static Go agent (`fleetview-agent`) runs on every monitored host, a
Python FastAPI control plane receives what the agents report, and a React dashboard
renders it. InfluxDB holds the metric time series and their rollups; PostgreSQL holds
configuration, alert state, logs, incidents and the audit record.

From the dashboard an operator reads fleet health, opens a shell on a host, manages its
containers, deploys a branch and rolls it back, searches and tails its logs, watches
alerts, the network topology and uptime, and receives an email or a Slack message when a
threshold is breached.

Fleetview is built for the sysadmin or SRE who owns 1–200 Linux servers, and for a
developer who needs a shell on one host or a container restarted without an SSH key. Three
roles bound what a signed-in user may do: `admin` administers hosts, users, thresholds, log
sources and deployment targets; `operator` performs every host action, opens terminal
sessions, runs deploys and rollbacks, and acknowledges or silences alerts; `viewer` is
read-only.

Managed hosts need no inbound port and no credential on the control plane. The control
plane never opens a connection to a managed host and holds no host SSH credential of any
kind: the agent dials out over HTTPS and keeps one outbound WebSocket control channel, and
every privileged host operation runs on the host under the agent's own user. The agent is
the only component with host privilege, and its privileged surface is three fixed
allowlists — the seven Docker daemon calls compiled into the binary, the configured log
paths and their `allowed_roots`, and the configured deployment targets.
[docs/architecture.md](docs/architecture.md) draws the trust boundary and the data flows.

## Feature map to the request

Each requested capability, what delivers it, where an operator sees it, and the end-to-end
module that proves it. [docs/acceptance.md](docs/acceptance.md) gives the reviewer's
reproduction for every row, its expected value and its negative case.

| # | Requested capability | What delivers it | Where to see it | Proof |
|---|---|---|---|---|
| 1 | Agent reporting CPU, memory, disk and network metrics every 30 seconds | The Go collector and reporter in `agent/internal/collector` and `agent/internal/reporter`; `POST /api/v1/agent/reports`; `backend/app/services/ingest.py`; the InfluxDB writer in `backend/app/influx/client.py`. `report_interval` defaults to `30s` and is configurable per host. | Fleet overview cards; host detail charts (`GET /api/v1/hosts/{id}/metrics`) | `tests/e2e/test_ingest.py` |
| 2 | Browser-based SSH access through a WebSocket terminal emulator | A real PTY on the host, spawned by the agent (`pty.open`, `pty.data`, `pty.input`, `pty.resize`, `pty.close` in `agent/internal/channel/pty.go`); `POST /api/v1/hosts/{id}/terminal/sessions`; `WS /api/v1/terminals/{session_id}`; the xterm.js component in `frontend/src/components/terminal` | Host detail, Terminal tab | `tests/e2e/test_terminal.py` |
| 3 | Docker container management: list, logs, start, stop, restart, pull images | The agent's Docker client behind a seven-verb allowlist (`agent/internal/docker/allowlist.go`, `agent/internal/channel/docker.go`); `GET /api/v1/hosts/{id}/containers`, `POST /api/v1/hosts/{id}/containers/{cid}/actions`, `POST /api/v1/hosts/{id}/images/pull`, `WS /api/v1/hosts/{id}/containers/{cid}/logs` | Host detail, Containers tab and the container log drawer | `tests/e2e/test_containers.py` |
| 4 | Configurable thresholds for CPU above 90%, disk above 85%, memory above 95% and a process not running, alerting by email and Slack | The evaluator and instance state machine in `backend/app/services/alerting.py`; `alert_rules` and `alert_rule_overrides`; the per-channel dispatcher and SMTP/Slack adapters in `backend/app/services/notifications.py`; the four rules are seeded with the requested thresholds | Alerts page (rules, active instances, history) and the fleet banner; Mailpit at :8025; the Slack stub at :8099 | `tests/e2e/test_alerting.py` |
| 5 | Automatic service discovery with health checks | The agent's systemd, process and listening-port inventory plus `agent/internal/probe/health.go`; signature matching and health transitions in `backend/app/services/discovery.py`; `GET /api/v1/services`, `GET /api/v1/services/{id}/health` | Host detail, Services tab; fleet services summary | `tests/e2e/test_services.py` |
| 6 | Log aggregation: tail and search log files, with log rotation and retention policies | The rotation-safe tailer in `agent/internal/tailer`; `POST /api/v1/agent/logs`; full-text search in `backend/app/services/logs.py`; `GET /api/v1/logs`; `WS /api/v1/logs/tail`; the day-partition workers in `backend/app/workers/log_partitions.py` and `retention.py` | Logs page (search and live tail); host detail, Logs tab | `tests/e2e/test_logs.py` |
| 7 | Deployment automation: one-click deploy by git pull and service restart, with rollback | The agent's deploy runner (`deploy.run`, `deploy.rollback` in `agent/internal/channel/deploy.go`); `POST /api/v1/deployments`, `POST /api/v1/deployments/{id}/rollback`, `GET /api/v1/deployments`, `WS /api/v1/deployments/{id}/stream`; the `deployments` table records `from_sha` and `to_sha` | Host detail, Deployments tab; the Deployments page | `tests/e2e/test_deployment.py` |
| 8 | Network topology map: servers, their connections and open ports | The agent's listening-socket and established-connection inventory (`agent/internal/collector/ports_conns.go`); the snapshot builder in `backend/app/services/topology.py`, rebuilt every 30 seconds; `GET /api/v1/topology` | Topology page (force graph, node detail) | `tests/e2e/test_topology.py` |
| 9 | Uptime tracking with SLA reports and an incident timeline | The liveness sweep (`backend/app/workers/liveness.py`) and the availability intervals in `backend/app/services/uptime.py`; the report and timeline in `backend/app/services/sla.py`; `GET /api/v1/uptime`, `GET /api/v1/reports/sla`, `GET /api/v1/incidents` | Uptime and SLA page; the incident timeline panel | `tests/e2e/test_uptime_sla.py` |

## Quick start

Prerequisites: Docker Engine with the Compose v2 plugin (`docker compose`) and `make`.
Nothing else is needed to bring the stack up, because the agent is compiled and the
dashboard is built inside the compose build. Go 1.27.5, Python 3.12.16 and Node 22.24.0 are
needed only to run the language toolchains locally (see the table below).

```bash
cp .env.example .env && make up
```

`make up` creates `.env` from `.env.example` when it is missing, builds the agent, the SPA
and the backend image, starts the eight long-running services (`postgres`, `influxdb`,
`backend`, `sim-host-a`, `sim-host-b`, `sim-host-c`, `mailpit`, `slackstub`), runs the
one-shot `seed` job that creates the administrator, the three host records with their agent
tokens, the four default alert rules and the system-owned `Host down` rule the synthetic
outage alert is stored under, one service check, one deployment target and two log sources
per host, and leaves the dashboard answering. `.env.example` ships working local values;
edit `.env` only for real destinations — an SMTP host, a Slack webhook, or the secrets of a
non-local deployment.

| Surface | Where |
|---|---|
| Dashboard and API | http://localhost:8000 (`FLEETVIEW_PUBLIC_URL`; the refresh cookie and the API are same-origin) |
| Sign in | the bootstrap administrator in `.env`: `FLEETVIEW_BOOTSTRAP_ADMIN_EMAIL` and `FLEETVIEW_BOOTSTRAP_ADMIN_PASSWORD`, created by the seed job. `.env.example` ships working local values. |
| Captured alert email | http://localhost:8025: Mailpit's web UI and API |
| Recorded Slack posts | `http://localhost:8099/_recorded`: the stub receiver in `deploy/slackstub` |
| InfluxDB | http://localhost:8086: the HTTP API and UI; the organisation and token are in `.env` |
| Readiness probe | `curl -s http://localhost:8000/healthz` |
| Component health | `GET /api/v1/system/health`: database, InfluxDB, agent channels, workers, dashboard bundle |

Then assert the running stack:

```bash
make verify
```

`make verify` runs in three steps, each bounded by `STACK_WAIT` (90 seconds by default).
It first polls compose until all eight long-running services report `running healthy` and
the seed job reports `exited 0`, failing immediately with the job's log when the seed job
exited non-zero. It then probes the published health signals from this host — `GET
/healthz` on the backend, `GET /api/v1/info` on Mailpit, `GET /_health` on the Slack stub,
and `pg_isready` inside the `postgres` container — because a container that is healthy
inside the network but unpublished still fails the suite. Only then does it run the
end-to-end suite (`pytest tests/e2e -m e2e`). One feature module can be re-run on its own:

```bash
make verify E2E_PATHS=tests/e2e/test_logs.py
```

`make down` stops the stack and keeps the `postgres-data`, `influxdb-data`,
`influxdb-config` and `seed-data` volumes, so the next `make up` resumes instead of starting
from nothing. A second stack on the same host takes its own project name and its own
published ports: `COMPOSE_PROJECT_NAME=fleetview-2 make up`, with the six host ports in
`.env.example` moved to match.

### The simulated fleet

The three simulated hosts are containers treated exactly as a real server would be. Each
runs the real `fleetview-agent` binary, with `tini` and `deploy/simhost/entrypoint.sh`
standing in for systemd and starting real nginx and redis-server processes beside it; the
log files are rotated by a real `logrotate` cycle; `/srv/app` is a real git checkout with a
bare remote and exactly two commits, so deploy and rollback have exact expected shas.
Containers come from the outer Docker daemon through `/var/run/docker.sock`, filtered per
host by the `fleetview.host=<name>` label. Because the hosts have no systemd, service
discovery runs on process and listening-port signatures and each deployment target takes
the `compose` path: a deploy restarts an image-only compose service instead of a systemd
unit. [docs/acceptance.md](docs/acceptance.md) states that boundary and what the fixtures
write.

### Toolchain for developing outside the containers

| Tool | Version | Used by |
|---|---|---|
| Go | 1.27.5 | `make agent`, `cd agent && go test ./...`, `go vet ./...`, `gofmt` |
| Node.js | 22.24.0 | the frontend toolchain: `npm ci`, `npm run lint`, `npm run typecheck`, `npm test`, `npm run build`. `frontend/package.json` declares `engines.node >=22.22.2`. |
| Python | 3.12.16 | the backend, the seed CLI and the end-to-end suite. Install `backend/requirements.txt` and then `backend/requirements-dev.txt`. |

## Make targets

| Target | What it does |
|---|---|
| `make up` | Creates `.env` from `.env.example` when it is missing, builds the images and starts the eight services; the seed job runs as part of that chain |
| `make down` | Stops the stack, keeping the postgres, influxdb and seed volumes |
| `make seed` | Runs the one-shot seed job alone against the running stack |
| `make verify` | Runs the three-step preflight bounded by `STACK_WAIT` — wait for the eight services to report `running healthy` and the seed job `exited 0`, then probe the hosted health signals (backend `GET /healthz`, Mailpit `GET /api/v1/info`, Slack stub `GET /_health`, `pg_isready` inside the `postgres` container) — and then runs the end-to-end suite. `E2E_PATHS` narrows it to one module, `STACK_WAIT` changes the 90-second bound |
| `make agent` | Cross-compiles the Linux amd64 agent into `dist/fleetview-agent` and builds `dist/fleetview-agent_<version>_linux_amd64.tar.gz`, carrying all five members flat at the archive root: the `fleetview-agent` binary, `fleetview-agent.service`, `agent.yaml.example`, `install.sh` and `uninstall.sh` |
| `make test` | Runs `go test ./...` in `agent/`, pytest over `backend/tests/unit` and `backend/tests/integration` (the integration tests skip themselves without `FLEETVIEW_DATABASE_URL`), and `npm --prefix frontend run test` |
| `make lint` | Runs `gofmt -l .` and `go vet ./...` in `agent/`; `ruff check`, `ruff format --check` and `mypy app` in `backend/`; `ruff check` and `ruff format --check` over `tests/e2e` from the repository root with `--config backend/pyproject.toml`; and `npm --prefix frontend run typecheck` and `npm --prefix frontend run lint` |
| `make fmt` | Formats the Go and Python sources in place: `gofmt -w .` in `agent/`, `ruff format` in `backend/`, and `ruff format --config backend/pyproject.toml tests/e2e` from the repository root |

## Installing the agent on a real host

`make agent` produces the release tarball. Unpack it on the target host and run the
installer as root:

```bash
tar -xzf fleetview-agent_1.0.0_linux_amd64.tar.gz
sudo ./install.sh --binary ./fleetview-agent \
    --backend-url https://fleetview.internal \
    --host-id <host-id> \
    --token-file /etc/fleetview/agent.token
```

`install.sh` creates the `fleetview` system user and group and adds the user to the
`docker` group when that group exists; installs the binary at
`/usr/local/bin/fleetview-agent`; writes `/etc/fleetview/agent.yaml`; installs
`fleetview-agent.service`; and reloads systemd, enables the unit and starts it. It is
prompts-free and idempotent. It never reads, writes or prints the agent token: create the
host record in the dashboard (the seed job does this for the simulated hosts), copy the
one-time token the dashboard displayed into `/etc/fleetview/agent.token` at mode `0600`
owned by `fleetview`, and the agent reports on its first cycle. The token is shown exactly
once; the control plane stores only its argon2id hash and last four characters.

- `sudo ./install.sh --binary ./fleetview-agent --upgrade` replaces the binary and the unit
  and restarts the service, leaving `agent.yaml`, the token file and the state directory
  exactly as they are.
- `sudo ./uninstall.sh` stops and disables the unit and removes the unit file and the
  binary, keeping `/etc/fleetview` and `/var/lib/fleetview` so a reinstall resumes the
  host's identity, spool and tailer positions.
- `sudo ./uninstall.sh --purge` also removes the configuration, the token, the state
  directory and the `fleetview` account; the host must then be enrolled again with a new
  host record and a new one-time token.

The agent's footprint on a production server is bounded on purpose: the unit sets
`GOMEMLIMIT=48MiB` to keep the Go garbage collector ahead of the 50 MB resident-set target,
and the on-disk report spool is capped at 64 MiB (`spool_max_bytes: 67108864`) with the
oldest report dropped first and the drop count carried on the next accepted report.
[docs/agent.md](docs/agent.md) is the full reference: host requirements, every
`agent.yaml` key, `install.sh` and `uninstall.sh` options, upgrades and troubleshooting.

## Repository layout

```
agent/                  Go data-plane agent (module github.com/fleetview/fleetview/agent)
  cmd/fleetview-agent/  Binary entry point: flags, configuration load, wiring, signal handling
  internal/             config, collector, reporter, channel, docker, tailer, probe, synthetic
  Dockerfile            Agent image: the static binary installed by install.sh on debian:13.8-slim
backend/                FastAPI control plane (one uvicorn process)
  app/                  main.py, settings.py, cli.py; db/, influx/, api/, agent_hub/,
                        services/, workers/, security/, schemas/
  alembic/              Schema migrations (versions/0001 .. 0012)
  tests/                unit/ and integration/ suites
  Dockerfile            Node build stage for the SPA, Python 3.12 runtime
  pyproject.toml        ruff, mypy, pytest and coverage configuration
frontend/               React dashboard, built by Vite
  src/                  api/, hooks/, components/{ui,charts,terminal},
                        features/{auth,fleet,host,containers,logs,alerts,topology,
                        deployments,uptime,settings}, styles/, theme.ts
deploy/
  compose/              docker-compose.yml: the whole local stack including the seed job
  agent/                fleetview-agent.service, install.sh, uninstall.sh, agent.yaml.example
  simhost/              Simulated host image, entrypoint, nginx.conf, loggen.sh,
                        logrotate.conf, seed-repo.sh, agent.yaml
  slackstub/            main.py: the Slack webhook recorder
docs/                   architecture.md, api.md, agent.md, operations.md, acceptance.md
fixtures/               scenarios/*.yaml, log-corpus.ndjson, topology-expected.json
tests/e2e/              conftest.py, support.py and one module per requested feature
.github/workflows/      ci.yml: agent, backend, frontend and e2e jobs
docker-compose.yml      Root wrapper: includes deploy/compose/docker-compose.yml as project fleetview
Makefile                up, down, seed, verify, agent, test, lint, fmt
.env.example            Every environment key with a placeholder and a comment
.gitignore              Keeps .env, the agent token, /dist, node_modules, caches and coverage out of git
.dockerignore           Keeps local secrets, caches and build output out of the image build context
```

## Data stores and retention

| Store | Retention | Enforced by |
|---|---|---|
| InfluxDB `fleetview_raw` | 30 days, 1-day shards | the bucket; written by ingest at the report interval |
| InfluxDB `fleetview_5m` | 180 days, 7-day shards | the bucket; filled by the `raw_to_5m` Flux task every 5 minutes |
| InfluxDB `fleetview_1h` | 730 days, 7-day shards | the bucket; filled by the `5m_to_1h` Flux task every hour |
| PostgreSQL `log_entries` | 14 days by default (`FLEETVIEW_LOG_RETENTION_DAYS`, 1–3650) | hourly whole-day partition drops, never row deletes |
| PostgreSQL `alert_instances`, `alert_events`, `host_status_events` | 400 days | the hourly retention worker, in bounded batches |
| PostgreSQL `notification_deliveries`, `notification_state`, `services_health_events`, `job_runs` | 30 days; the newest health event of every service is kept at any age because it carries the service's current status | the hourly retention worker |
| PostgreSQL `host_actions`, `deployments` | 180 days; the latest successful deployment per host and target is kept at any age because it is the rollback target | the hourly retention worker |
| PostgreSQL configuration: users, sessions, hosts, host tokens, labels, log sources, deployment targets, service checks, alert rules and overrides, rule state, discovered services | never expires | stated with no window in the retention worker |

[docs/operations.md](docs/operations.md) owns the detail: how each window is enforced, what
is lost when either store is wiped, and the backup and restore procedure. PostgreSQL is
the store that must be backed up — wiping InfluxDB costs metric history only, and alerting
keeps working through a storage outage because a report is evaluated before it is written.

## What Fleetview deliberately does not do

- **No high availability or horizontal scale-out.** The realtime hub and the agent channel
  registry are single-process by design; the sizing target is 200 hosts × 4 metric
  families × 2 samples per minute, and performance is sized, not load-tested.
- **Linux hosts only.** No Windows, macOS or BSD agents, and no mobile or native clients.
- **No orchestrator deployment.** No Kubernetes, Helm or Terraform; the composed stack plus
  `deploy/agent/install.sh` is the deployment story.
- **Local accounts only.** No SSO, OIDC, LDAP, SAML or MFA, and no multi-tenancy.
- **No arbitrary command execution, file transfer or cron on hosts.** The only host write
  paths are the allowlisted container operations, the deploy and rollback runner and the
  interactive shell; there is no agent auto-update.
- **No alert escalation, grouping, on-call schedules or maintenance windows.** A silenced
  alert stays visible and sends nothing, but the host still counts as down in the SLA.
- **No log shipping to a SIEM**, no APM or distributed tracing, and no user-authored or
  Grafana-compatible dashboards.
- **InfluxDB 2.x only**, with no migration path to 3.x.
- **No backup automation.** Backup and restore are documented in
  [docs/operations.md](docs/operations.md) and not performed by the product.
- **No TLS termination in the composed stack.** The local stack serves plain HTTP on a
  trusted host network; the agent accepts an `https` backend URL, so a production
  deployment terminates TLS externally.

## Development notes

The pinned versions a future upgrade must respect: TypeScript is held at 5.9.3 because
`typescript-eslint@8.77.0` declares `typescript >=4.8.4 <6.1.0`, and Vite is held at 7.3.8
with `@vitejs/plugin-react@5.2.0` because plugin-react 6 requires Vite 8. `vite.config.ts`
sets `build.target: 'es2021'` together with `esbuild: { minifySyntax: false }`: a lower
target makes esbuild lower `||=` inside `@xterm/xterm`, which corrupts the DECRQM/DECRPM
mode-report path so the terminal stops rendering while keystrokes still reach the PTY.
Terminal changes are therefore checked against a production build (`npm run build`), not
only the dev server. [docs/architecture.md](docs/architecture.md) records the rest of the
stack and why each version is pinned.

### Tests and continuous integration

| Suite | Command |
|---|---|
| Agent (Go) | `cd agent && go test ./...` |
| Backend unit tests | `cd backend && python -m pytest tests/unit -q` |
| Backend integration tests | `cd backend && FLEETVIEW_DATABASE_URL=postgresql+asyncpg://fleetview:fleetview@127.0.0.1:5432/fleetview python -m pytest tests/integration -q` against a PostgreSQL 17; unset, they skip |
| Frontend | `cd frontend && npm test`, plus `npm run lint`, `npm run typecheck`, `npm run build` |
| End to end | `cp .env.example .env && make up && make verify` |

`.github/workflows/ci.yml` runs all of it on every push and pull request: an agent job
(`gofmt -l`, `go vet ./...`, tests with the 80% line-coverage gate, and `systemd-analyze
verify` of the unit file against a stub binary at the `ExecStart` path), a backend job against a
PostgreSQL 17 service container (both manifests, `ruff check`, `ruff format --check`,
`mypy app`, pytest with the coverage gates), a frontend job (`npm ci`, lint, typecheck, vitest,
`vite build`), and an e2e job that composes the stack where a Docker daemon is available and
skips its compose steps where the runner has none.

## Documentation index

| Document | What it covers |
|---|---|
| [docs/architecture.md](docs/architecture.md) | Component diagram, the trust boundary between host and control plane, every data flow, the PostgreSQL and InfluxDB split with the retention and rollup rules, the background workers and the scale limits |
| [docs/agent.md](docs/agent.md) | Installing, configuring, upgrading and removing the host agent, and troubleshooting it |
| [docs/api.md](docs/api.md) | Every dashboard endpoint, streaming surface, agent endpoint and control-channel frame, with request and response shapes |
| [docs/operations.md](docs/operations.md) | Retention windows and how they are enforced, what is lost when a store is wiped, backups and restore, failure playbooks, Routine procedures (stack up and down, token rotation, host management, thresholds and overrides, silencing, log retention, adding sources and targets), Secrets and exposure (where each secret lives, the exposure rules and TLS), scale limits, the out-of-scope limitations and the database schema decisions |
| [docs/acceptance.md](docs/acceptance.md) | How a reviewer reproduces every acceptance check: the per-feature table, the timing measurements, the deterministic fixtures, the simulated-fleet boundary and the manual path with no CI |

## Security note

- `.env` is git-ignored and must never be committed; it reaches the containers only through
  `--env-file`, and no secret is baked into an image or the repository.
- The agent token is displayed once when the host is created and stored on the control
  plane only as an argon2id hash plus its last four characters; the host keeps it in
  `/etc/fleetview/agent.token` at mode `0600`. Rotating it in the dashboard invalidates the
  old token at the next request.
- No secret is returned by any API response and none is compiled into the browser bundle:
  `GET /api/v1/settings/channels` reports `enabled` flags and the envelope sender only, and
  the log redaction filter strips authorization headers, bearer tokens, DSN credentials,
  stream tickets, webhook URLs and `Cookie` and `Set-Cookie` header values from every log
  record; uvicorn's access line omits the query string and carries the request path alone.
- Every privileged host action — container start, stop, restart and pull, deploy, rollback
  and terminal sessions — is audited in `host_actions` with the acting user, host, action,
  arguments digest, result and duration; no keystroke is recorded.
- Host and user administration, threshold rules, log sources and deployment targets require
  `admin`; host actions and terminal sessions require `operator`; `viewer` is read-only.
  [docs/operations.md](docs/operations.md) states the exposure rules in full.
