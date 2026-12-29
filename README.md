# Fleetview

Fleetview is a self-hosted fleet operations console: one browser session for a whole estate
of Linux servers. A static Go agent runs on every monitored host, a Python FastAPI control
plane receives what the agents report, and a React dashboard renders it. InfluxDB holds the
metric time series; PostgreSQL holds configuration, alert state, logs, incidents and the
audit record.

From the dashboard an operator reads fleet health, opens a shell on a host, manages its
containers, deploys a branch and rolls it back, searches and tails its logs, watches
alerts, the network topology and uptime, and receives an email or a Slack message when a
threshold is breached.

Managed hosts need no inbound port and no credential on the control plane. The agent dials
out to the control plane over HTTPS and keeps one outbound WebSocket control channel; every
privileged host operation runs on the host, under the agent's own user, behind a fixed
allowlist. [docs/architecture.md](docs/architecture.md) draws the trust boundary and the
data flows.

## Quick start

Prerequisites: Docker Engine with the compose plugin (`docker compose`). Nothing else is
needed to bring the stack up, because the agent is compiled and the dashboard is built
inside the compose build.

```bash
cp .env.example .env && make up
```

`make up` builds the agent, the SPA and the backend image, starts the eight long-running
services (`postgres`, `influxdb`, `backend`, `sim-host-a`, `sim-host-b`, `sim-host-c`,
`mailpit`, `slackstub`), runs the one-shot `seed` job that creates the administrator, the
three host records with their agent tokens, the four default alert rules and the system-owned
`Host down` rule the synthetic outage alert is stored under, one service check and one
deployment target and two log sources per host, and leaves the dashboard answering.

| Surface | Where |
|---|---|
| Dashboard and API | http://localhost:8000 (the refresh cookie and the API are same-origin) |
| Sign in | the bootstrap administrator in `.env`: `FLEETVIEW_BOOTSTRAP_ADMIN_EMAIL` and `FLEETVIEW_BOOTSTRAP_ADMIN_PASSWORD`, created by the seed job. `.env.example` ships working local values. |
| Captured alert email | http://localhost:8025: Mailpit's web UI and API |
| Recorded Slack posts | `http://localhost:8099/_recorded`: the stub receiver in `deploy/slackstub` |
| Readiness probe | `curl -s http://localhost:8000/healthz` |
| Component health | `GET /api/v1/system/health`: database, InfluxDB, agent channels, workers, dashboard bundle |

Then assert the running stack:

```bash
make verify
```

`make verify` waits up to 90 seconds (`STACK_WAIT`) for the eight services to report
`running healthy` and the seed job to report `exited 0`, then runs the end-to-end suite
(`pytest tests/e2e -m e2e`). One feature module can be re-run on its own:

```bash
make verify E2E_PATHS=tests/e2e/test_logs.py
```

`make down` stops the stack and keeps the `postgres-data`, `influxdb-data`,
`influxdb-config` and `seed-data` volumes, so the next `make up` resumes instead of starting
from nothing. A second stack on the same host takes its own project name and its own
published ports: `COMPOSE_PROJECT_NAME=fleetview-2 make up`, with the six host ports in
`.env.example` moved to match.

### Toolchain for developing outside the containers

| Tool | Version | Used by |
|---|---|---|
| Go | 1.27.5 | `make agent`, `cd agent && go test ./...`, `go vet ./...`, `gofmt` |
| Node.js | 22.24.0 | the frontend toolchain: `npm ci`, `npm run lint`, `npm run typecheck`, `npm test`, `npm run build`. `frontend/package.json` declares `engines.node >=22.22.2`. |
| Python | 3.12.16 | the backend, the seed CLI and the end-to-end suite. Install `backend/requirements.txt` and then `backend/requirements-dev.txt`. |

## Feature to request mapping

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

## Repository layout

```
agent/                  Go data-plane agent (module github.com/fleetview/fleetview/agent)
  cmd/fleetview-agent/  Binary entry point: flags, configuration load, wiring, signal handling
  internal/             config, collector, reporter, channel, docker, tailer, probe, synthetic
  Dockerfile            Agent image: the static binary installed by install.sh on debian:13.8-slim
backend/                FastAPI control plane (one uvicorn process)
  app/                  main.py, settings.py, cli.py; db/, influx/, api/, agent_hub/,
                        services/, workers/, security/, schemas/
  alembic/              Schema migrations (versions/0001 .. 0009)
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
```

## Make targets

| Target | What it does |
|---|---|
| `make up` | Creates `.env` from `.env.example` when it is missing, builds the images and starts the eight services; the seed job runs as part of that chain |
| `make down` | Stops the stack, keeping the postgres, influxdb and seed volumes |
| `make seed` | Runs the one-shot seed job alone against the running stack |
| `make verify` | Waits for the stack to be healthy and seeded, then runs the end-to-end suite. `E2E_PATHS` narrows it to one module, `STACK_WAIT` changes the 90-second wait |
| `make agent` | Cross-compiles the Linux amd64 agent into `dist/fleetview-agent` and builds `dist/fleetview-agent_<version>_linux_amd64.tar.gz` with the unit, the example configuration and `install.sh` |
| `make test` | Runs the agent, backend and frontend test suites |
| `make lint` | Runs `gofmt -l`, `go vet ./...`, `ruff check`, `ruff format --check`, `mypy app`, `eslint` and `tsc --noEmit` |
| `make fmt` | Formats the Go and Python sources in place |

## Documentation

| Document | What it covers |
|---|---|
| [docs/architecture.md](docs/architecture.md) | Component diagram, the trust boundary between host and control plane, every data flow, the PostgreSQL and InfluxDB split with the retention and rollup rules, the background workers and the scale limits |
| [docs/agent.md](docs/agent.md) | Installing, configuring, upgrading and removing the host agent, and troubleshooting it |
| [docs/api.md](docs/api.md) | Every dashboard endpoint, streaming surface, agent endpoint and control-channel frame, with request and response shapes |
| [docs/operations.md](docs/operations.md) | Retention windows, backups and restore, failure playbooks, scale limits, the out-of-scope limitations and the schema decisions |
| [docs/acceptance.md](docs/acceptance.md) | How a reviewer reproduces every acceptance check: the per-feature table, the timing measurements, the deterministic fixtures, the simulated-fleet boundary and the manual path with no CI |

## Tests and continuous integration

| Suite | Command |
|---|---|
| Agent (Go) | `cd agent && go test ./...` |
| Backend unit tests | `cd backend && python -m pytest tests/unit -q` |
| Backend integration tests | `cd backend && FLEETVIEW_DATABASE_URL=postgresql+asyncpg://fleetview:fleetview@127.0.0.1:5432/fleetview python -m pytest tests/integration -q` against a PostgreSQL 17; unset, they skip |
| Frontend | `cd frontend && npm test`, plus `npm run lint`, `npm run typecheck`, `npm run build` |
| End to end | `cp .env.example .env && make up && make verify` |

`.github/workflows/ci.yml` runs all of it on every push and pull request: an agent job
(`gofmt -l`, `go vet ./...`, tests with the 80% line-coverage gate, `make agent` and
`systemd-analyze verify` of the unit file), a backend job against a PostgreSQL 17 service
container (both manifests, `ruff check`, `ruff format --check`, `mypy app`, pytest with the
coverage gates), a frontend job (`npm ci`, lint, typecheck, vitest, `vite build`), and an
e2e job that composes the stack where a Docker daemon is available and skips its compose
steps where the runner has none.

## What Fleetview deliberately does not do

No orchestrator deployment, no horizontal scale-out (the realtime hub and the agent channel
registry are single-process by design), no multi-tenancy, no SSO or MFA, no non-Linux hosts,
no arbitrary command execution, no agent auto-update, no escalation policies or maintenance
windows, no SIEM log shipping, no APM or tracing, no InfluxDB 3.x, and no backup automation.
[docs/operations.md](docs/operations.md) states each boundary and what it means in practice.
