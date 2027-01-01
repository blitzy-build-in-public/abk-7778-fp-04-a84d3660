# Fleetview acceptance

This document is the reviewer's route through Fleetview's acceptance checks. It records what
the end-to-end suite is (`## What the suite is`), how the stack is started and the suite run
(`## Starting the stack and running the suite`), every row of the product's per-feature
acceptance table with the evidence a reviewer points at (`## The acceptance matrix`), how the
timing claims are measured rather than asserted (`## Timing claims are measured`), what the
simulated fleet does and does not stand in for (`## The simulated-fleet boundary`), the
deterministic fixtures the assertions read (`## Deterministic fixtures`), and the way through
every check with no CI at all (`## The manual path with no CI`).

The suite is `tests/e2e`. It drives a composed stack that is already running, over the public
HTTP and WebSocket contracts only: nothing in it starts, stops or reconfigures a container.

## What the suite is

One module covers one row of the acceptance matrix, and the module's own docstring states the
reviewer action and the expected result it asserts.

| Module | Row | What it drives |
| --- | --- | --- |
| `tests/e2e/test_ingest.py` | 1 | The 30-second metric pipeline: fleet status, measured report cadence, chart series, and a stopped agent |
| `tests/e2e/test_terminal.py` | 2 | The browser terminal backed by a real PTY: identity, geometry, resize, audit row, refusals |
| `tests/e2e/test_containers.py` | 3 | Container inventory, stop, start and restart, image pull with its digest, container logs, both refusals |
| `tests/e2e/test_alerting.py` | 4 | Threshold alerting from breach count to firing, email and Slack delivery, resolution, four negatives |
| `tests/e2e/test_services.py` | 5 | Service discovery, health, the port a service holds, and the empty-list case |
| `tests/e2e/test_logs.py` | 6 | Log search over the seeded corpus, live tail latency, rotation survival, both negatives |
| `tests/e2e/test_deployment.py` | 7 | Deploy, rollback, and the two refusals |
| `tests/e2e/test_topology.py` | 8 | The topology snapshot against the fixture, the inter-host edge, and the silent host |
| `tests/e2e/test_uptime_sla.py` | 9 | The down and up intervals, the SLA report, the incident timeline, both negatives |

`tests/e2e/pytest.ini` is the runner configuration, beside the suite on purpose:
`backend/pyproject.toml` configures the backend tests only, and pytest resolves its root directory
from the path it is given, so `pytest tests/e2e -m e2e` from the repository root lands on that
file and picks up its `asyncio_mode = auto`, its function-scoped fixture loop and its registered
`e2e` marker without a `-c` flag.

`tests/e2e/support.py` holds the clients and the constants: `Api` is one authenticated dashboard
client over `/api/v1`, `Mailpit` and `SlackStub` read the two receivers, `ScriptedAgent` enrols a
host through `POST /api/v1/hosts` and reports for it through `POST /api/v1/agent/reports` with the
payload, the sequence key and the 30-second cadence the real agent uses.

## Starting the stack and running the suite

### `make up`

```
$ cp .env.example .env
$ make up
```

`make up` builds the images (the Python runtime image whose Node stage builds the dashboard
bundle, and the simulated host image that builds the real agent), starts PostgreSQL and InfluxDB
and waits for them to be healthy, starts the backend and waits for it, runs the one-shot seed job,
and starts the three simulated hosts only once that job has succeeded. The dashboard answers at
`http://localhost:8000`. `make seed` runs the seed job alone against a running stack, and
`make down` stops the stack while keeping the `postgres-data`, `influxdb-data`, `influxdb-config`
and `seed-data` volumes, so the next `make up` resumes rather than starting from nothing.

### `make verify`

```
$ make verify
```

`make verify` does three things in order.

1. **Waits for the stack, bounded by `STACK_WAIT` (90 seconds by default).** Every two seconds it
   asks for the state of the eight long-running services (`postgres`, `influxdb`, `backend`,
   `sim-host-a`, `sim-host-b`, `sim-host-c`, `mailpit` and `slackstub`) and requires each to
   report `running healthy`, and for the one-shot `seed` job to report `exited 0`. A seed job
   that exited non-zero fails immediately with the command that shows its log, because the
   simulated hosts wait on it and no acceptance test can pass without it. A service that never
   becomes healthy is named with its state when the deadline expires. When the stack is ready it
   prints `verify: 8 services running healthy and the seed job exited 0`.
2. **Probes each published health signal from this host, on a second `STACK_WAIT` budget.** A
   container that is healthy inside the compose network but unpublished still fails a run, so the
   four signals the suite itself dials are each repeated every two seconds until they answer:
   `GET $DASHBOARD_URL/healthz` on the backend, `GET $MAILPIT_URL/api/v1/info` on Mailpit,
   `GET $SLACKSTUB_URL/_health` on the stub, and `pg_isready` run inside the `postgres`
   container. A probe that answers prints `verify: '<name>' answers`; one that never does fails the
   run naming the probe and its command when the budget is spent. `DASHBOARD_URL`, `MAILPIT_URL`
   and `SLACKSTUB_URL` default to the values `FLEETVIEW_PUBLIC_URL`,
   `FLEETVIEW_MAILPIT_HTTP_HOST_PORT` and `FLEETVIEW_SLACKSTUB_HOST_PORT` hold in `.env` — or in
   `.env.example` before the first `make up` — so a stack whose published ports were moved is
   probed on the ports it published, and each can also be given on the command line as
   `make verify DASHBOARD_URL=http://host:8000`.
3. **Runs the suite.** `pytest tests/e2e -m e2e` from the repository root. The suite's
   `tests/e2e/pytest.ini` puts `-raP` in its `addopts` — the `P` character of pytest's `-r`
   option — so pytest prints a `PASSES` section carrying each passing test's captured stdout,
   the `MEASURE ...` lines the timing claims print, and a reviewer reads the measured figures
   from the run's own output.

Override the bound with `make verify STACK_WAIT=180`. Each of the two bounded waits gets its own
`STACK_WAIT` budget, so the worst case before pytest starts is twice that.

### Re-running one row

`make verify` hands the suite's path and marker to pytest from the Makefile variables
`E2E_PATHS` and `E2E_MARK`, so one module runs on its own without waiting for the other eight:

```
$ make verify E2E_PATHS=tests/e2e/test_logs.py
```

A single test runs the same way:

```
$ make verify 'E2E_PATHS=tests/e2e/test_logs.py::test_live_tail_delivers_new_lines_within_two_seconds'
```

Every fixture that changes the stack leaves it as it found it, so no module depends on another
module having run first.

### Settings the suite reads

`tests/e2e/support.py` resolves each setting from the environment first, then the repository's
`.env`, then `.env.example`, which is what makes a run from the repository root work with no
export at all.

| Setting | Default | Used for |
| --- | --- | --- |
| `FLEETVIEW_E2E_API_URL` | `FLEETVIEW_PUBLIC_URL`, then `http://127.0.0.1:${FLEETVIEW_BACKEND_HOST_PORT:-8000}` | The backend and its `/api/v1` prefix |
| `FLEETVIEW_E2E_MAILPIT_URL` | `http://127.0.0.1:${FLEETVIEW_MAILPIT_HTTP_HOST_PORT:-8025}` | Mailpit's API |
| `FLEETVIEW_E2E_SLACK_URL` | the origin of `FLEETVIEW_SLACK_WEBHOOK_URL` when it is loopback, else `http://127.0.0.1:${FLEETVIEW_SLACKSTUB_HOST_PORT:-8099}` | The Slack stub's control surface |
| `FLEETVIEW_BOOTSTRAP_ADMIN_EMAIL`, `FLEETVIEW_BOOTSTRAP_ADMIN_PASSWORD` | the values in `.env.example` | The bootstrap administrator's sign-in |

Each fallback port is the published host port `.env.example` documents for that service, read
through the same chain, so a stack whose ports were moved is followed with nothing exported: a
second stack on one host — `COMPOSE_PROJECT_NAME=fleetview-2 make up` with all six
`FLEETVIEW_*_HOST_PORT` keys changed in its `.env` — is probed on the ports it published. A
host-port value that is not an integer from 1 to 65535 fails the run with an error naming the
key.

### What a skip means, and what a failure means

The preflight in `tests/e2e/conftest.py` runs once per session, before any test, and the two
ways it can stop a run are deliberately different.

**Nothing is running** is a precondition the suite cannot create for itself, so the whole suite
skips with a reason naming what is missing: `GET /healthz` answers nothing within 60 seconds
(polled every two seconds, so a backend still coming up is waited for), Mailpit or the Slack
stub is unreachable, or the bootstrap administrator's credentials are unset.

**Something is running and it is wrong** is a stack defect, so the suite fails with the
observation rather than skipping past it:

1. `GET /healthz` answers, but one of the components the suite needs — `database`, `influx`,
   `agent_channels` or `workers` — is absent or reports `ok=false`. (`static_bundle` is reported
   beside them and deliberately not required: the suite drives the HTTP and WebSocket contracts
   only, so a native backend run with no built dashboard still passes.)
2. Mailpit or the Slack stub is up and answers with an error, or `GET /_health` does not carry
   `ok`.
3. The bootstrap administrator's sign-in is refused. It is presented through the same `Api`
   client as every other dashboard request, which waits out each `429` by the server's own
   `Retry-After` and presents the identical request again, repeating within a 90-second budget
   for that request; only a refusal the limiter has not lifted by the end of that budget is
   reported.
4. The seed job's three simulated hosts have not all reported `up` within 180 seconds.
5. The seeded fleet is missing what the modules read: a host whose reported cadence is outside
   30 s +/- 1 s, a host with no deployment target, or one of the four seeded rule shapes
   (`cpu.usage_total > 90`, `disk.used_percent > 85`, `mem.used_percent > 95`,
   `process.present absent`).

A module whose own seeded fixture is absent (a deployment target, a seeded alert rule, a log
source) skips that module with its own reason. `-ra` prints the summary of those skips, which is
why the suite is invoked with it. A skip is never a pass: a stack that is not up yet is a
precondition the suite cannot create for itself, while a stack that is up and broken reads red.

## The acceptance matrix

Each row states the reviewer's action, the observable result with its expected value or shape,
the evidence a reviewer can point at, and the negative case the feature's worth lies in. All API
paths are under `/api/v1`; `GET /healthz` is the one exception.

### Row 1: the 30-second metric pipeline

- **Action.** Let the stack run three minutes, then open the fleet overview and one host's charts.
- **Observable result.** Three hosts `up`; each host's report count grows by about six per three
  minutes; the measured inter-report delta is 30 s +/-2 s, shown in the host header as its
  cadence and last-report age; the charts show cpu, mem, disk and net series.
- **Evidence.** `tests/e2e/test_ingest.py`; `GET /api/v1/hosts` for `status`,
  `report_interval_seconds` and `last_report_at`; `GET /api/v1/hosts/{id}/metrics?family=cpu&from=-1h`.
- **Negative case.** A host whose agent stops is `down` within 90 s with an open status interval,
  and its chart shows a gap (the store holds no sample for the silent window) rather than a row
  of zeros that would read as an idle host.

The cadence is measured from the sample timestamps the metrics endpoint returns, not read back
from the value the stack states about itself. The seeded fleet runs the `steady` scenario and
cannot be stopped over HTTP, so the negative case enrols a host and plays its agent over the
public ingest contract through `support.ScriptedAgent` and deletes it afterwards.

### Row 2: the browser terminal

- **Action.** Open Host -> Terminal and run `echo $HOSTNAME; tty; stty size`.
- **Observable result.** The host's own hostname, a `/dev/pts/N` device path and the current
  rows and columns; resizing changes what `stty size` answers.
- **Evidence.** `tests/e2e/test_terminal.py`; a `host_actions` row with action
  `terminal.session` read from `GET /api/v1/host-actions`.
- **Negative case.** A `viewer` gets 403 on session creation; a third concurrent session on one
  host is refused with 409; closing the session ends the shell with SIGHUP and closes the audit
  row; a ticket that has been spent cannot open a second socket, which the server refuses with
  the close code `docs/api.md` gives for it.

The suite opens the session with `POST /api/v1/hosts/{id}/terminal/sessions` and connects to
`WS /api/v1/terminals/{session_id}` with the single-use ticket and the account's refresh cookie.
Every command is bracketed by two sentinel lines printed from a fresh random token, because a PTY
echoes what is typed: inside the echoed command line a sentinel is never a line of its own, so
only the shell's answer matches it.

### Row 3: container management

- **Action.** Open Host -> Containers; stop, start and pull.
- **Observable result.** The seeded container appears with its state and image; stop leaves it
  `exited` and records the actor in the audit trail; start brings it back to `running`; a restart
  leaves it running with a fresh start and is audited too; a pull streams progress and reports the
  final digest; opening logs shows the container's own output.
- **Evidence.** `tests/e2e/test_containers.py`; `GET /api/v1/hosts/{id}/containers`,
  `POST /api/v1/hosts/{id}/containers/{cid}/actions`, `POST /api/v1/hosts/{id}/images/pull`
  (an NDJSON body of progress frames), `WS /api/v1/hosts/{id}/containers/{cid}/logs`, and
  `GET /api/v1/host-actions`.
- **Negative case.** An action naming a container id that is not on that host is rejected and
  audited `denied`, whether no container carries the id or the container exists on the shared
  daemon under another host's `fleetview.host` label; an image reference carrying shell
  metacharacters is refused by the reference grammar before any frame reaches the host, and
  audited `denied`.

Two bounds are measured rather than assumed. The stop's elapsed time is printed and bounded by
the agent's own stop grace: the agent gives a container ten seconds before `SIGKILL`
(`stopTimeoutSeconds` in `agent/internal/docker/client.go`), so a container whose PID 1 has no
`SIGTERM` handler legitimately takes that long. The row's "within 2 s" is the prompt-exit case,
and the note the test prints says which one the run met. The pull's frame stream ends with one
`done` frame carrying the digest.

### Row 4: threshold alerting with email and Slack

- **Action.** Run the `cpu-spike` scenario, watch the alerts page, then Mailpit (`:8025`) and the
  Slack stub (`:8099`).
- **Observable result.** The alert instance goes `pending` on breach 1 and `firing` on breach 2,
  about 60 seconds later, at severity critical and carrying the observed value; Mailpit holds one
  message with the host, rule, value and threshold; the stub holds one POST with the same facts;
  recovery resolves the instance and sends a resolution.
- **Evidence.** `tests/e2e/test_alerting.py`; `GET /api/v1/alerts`; Mailpit's
  `GET /api/v1/messages`; the stub's `GET /_recorded`.
- **Negative case.** A single-sample spike does not fire, because the breach count resets; a rule
  with `channels: []` fires visibly and delivers nothing; a Slack stub answering 500 marks that
  one delivery failed while the email still arrives; a silenced alert stays visible and sends
  nothing.

Running a scenario on a seeded host is a reconfiguration of its container, not an HTTP call, so
this module enrols a host through `POST /api/v1/hosts` and reports for it at the fixed
30-second cadence with the values `fixtures/scenarios/cpu-spike.yaml` states. The endpoint, the
payload and the `(host_id, sequence)` idempotency key are exactly the real agent's, so what is
asserted is the real evaluation, notification and delivery path.

### Row 5: service discovery with health checks

- **Action.** Open Host -> Services on a host running nginx and redis, then stop redis.
- **Observable result.** nginx and redis are both listed with their signature, display name,
  process name, listening ports and `ok`. `unit` is `null` because the simulated host has no
  systemd; a systemd host's unit name is covered by the agent's unit tests. Stopping redis flips
  its health to `down` within one interval, appends a health event, and its port disappears
  from the host's open ports.
- **Evidence.** `tests/e2e/test_services.py`, and `GET /api/v1/services?host_id=`,
  `GET /api/v1/services/{id}/health` and the host node of `GET /api/v1/topology`.
- **Negative case.** A host with no recognised service answers an empty list with an explicit
  message, not an error.

`tests/e2e/test_services.py` carries row 5, through
`test_nginx_and_redis_are_discovered_with_ports_and_health`,
`test_service_health_history_answers_events`,
`test_a_service_that_disappears_goes_down_and_loses_its_port` and
`test_host_with_no_recognised_service_answers_an_empty_list`; `tests/e2e/test_topology.py` ties a
discovered service's ports to the ports its host node exposes, in
`test_discovered_service_ports_are_the_ports_its_host_node_lists`. Redis is a process inside a
simulated host's container that no HTTP call can stop, so the stop is played through the public
ingest contract on an enrolled host whose report carries the `services` signal and the listening
ports first with redis healthy and then with it gone; everything asserted afterwards is the
control plane's own.

### Row 6: log tail and search

- **Action.** Search for `payment-gateway` on the Logs page, open live tail on one source, and
  wait for a rotation cycle.
- **Observable result.** The fixed number of seeded lines returns with host, source and level;
  new lines appear in the tail within 2 s; after `loggen` renames and recreates the file, tailing
  continues with no missing and no duplicated lines.
- **Evidence.** `tests/e2e/test_logs.py`; `GET /api/v1/logs?q=payment-gateway`;
  `WS /api/v1/logs/tail`; the agent's `positions.json` in its state directory.
- **Negative case.** A query with no matches returns an empty result set rather than a 500; a log
  source removed while its tail is open stops the stream and the tail reports `source removed`.

Every number the module asserts is derived from `fixtures/log-corpus.ndjson` with the standard
library only, never written down in the test, so a change to the corpus moves the expectation
with it. `deploy/simhost/loggen.sh` seeds each simulated host's two logs from that corpus in `seq`
order and then writes follow-on lines numbered from `evt=1001` that share no word with the
corpus, which is what makes the seeded counts fixed for the life of the container and makes a
lost or duplicated line a visible gap or repeat.

### Row 7: deploy and rollback

- **Action.** Host -> Deployments: deploy the target (the second commit), then roll back.
- **Observable result.** The streamed output shows the git work, the deployment records `from_sha`
  and `to_sha` with status `succeeded` and the service restarts; the rollback records the reverse
  and leaves `/srv/app` at the commit it replaced.
- **Evidence.** `tests/e2e/test_deployment.py`; `GET /api/v1/deployments`;
  `WS /api/v1/deployments/{id}/stream`; the checkout's `git rev-parse HEAD`.
- **Negative case.** A deploy to a target whose path is outside the configured root is refused
  before git runs; a failing restart marks the deployment `failed` and keeps the previous commit
  as the rollback target.

The fixture repository is built by `deploy/simhost/seed-repo.sh` with two commits, the bare
remote at commit 2 and the checkout one commit behind. The suite never hardcodes the shas: it
reads what each deployment recorded and asserts the relations between those records, which is
what makes the module re-runnable against a stack whose checkout is already at commit 2. The
progress socket is what proves git ran, through git's own `HEAD is now at <sha>` line.

### Row 8: the topology map

- **Action.** Open Topology.
- **Observable result.** Three host nodes, one inter-host edge matching
  `fixtures/topology-expected.json`, each host's open ports listed, external leaves for outbound
  connections, and a node click that opens the host.
- **Evidence.** `tests/e2e/test_topology.py`; `GET /api/v1/topology` compared field by field with
  the fixture, ignoring `generated_at`.
- **Negative case.** Killing the held connection removes the edge on the next 30-second refresh;
  a host that stopped reporting is drawn `down` and keeps its last known ports with a staleness
  marker.

The fixture states the wire shape itself: nodes are `{id, kind, label, status, ports, stale}`
matched on `label`, links are `{source, target, ports, established_count}`, and it carries the
invariants: the exact key sets, per-host port set equality, the external-leaf shape, and four
forbidden cases (self links, duplicate links, duplicate host nodes, a host node without ports).
Host node ids are ULIDs minted by the seed job, so the fixture never states them. The
connection-kill negative cannot reach into a simulated host's network namespace, so it is driven
through the enrolled-host path.

### Row 9: uptime, SLA and the incident timeline

- **Action.** Stop one simulated agent for two minutes, restart it, then open Uptime & SLA for
  the last hour.
- **Observable result.** Status `down` with an open interval, then `up` when reports resume; the
  SLA report shows the downtime minutes, one incident, availability below 100 %, and the incident
  in the timeline with its start and end.
- **Evidence.** `tests/e2e/test_uptime_sla.py`; `GET /api/v1/uptime`,
  `GET /api/v1/reports/sla`, `GET /api/v1/incidents`.
- **Negative case.** A window containing no downtime reports 100 % with zero incidents; a host
  with a silenced alert still counts its downtime in the SLA figure.

Silence of three report intervals is exactly what the liveness sweep declares a host down at, and
one accepted report afterwards closes the interval, so the module enrols a host and stops
reporting for it over the public ingest contract rather than stopping a container. The bound the
test waits for is derived from the liveness cadence (three intervals plus the sweep's own tick),
not from a literal.

## Timing claims are measured

Every claim about timing is a measured distribution with a stated bound, and the measured values
are printed into the test output as well as asserted, so a reviewer reads the number instead of
trusting a passing assertion. Those lines appear in the output of `make verify` itself, in
pytest's `PASSES` section, because `tests/e2e/pytest.ini` puts the `P` character of pytest's
`-r` option in its `addopts` (`-raP`), so the captured stdout of passing tests is reproduced
there. `support.print_measurement` prints one line per claim:

```
MEASURE <label>: n=<count> mean=<duration> p95=<duration> min=<duration> max=<duration> bound=<bound>
```

A duration under one second prints in milliseconds with one decimal (`mean=4.3ms` — the terminal
round trip is one WebSocket hop) and one second or more prints in seconds with two decimals
(`mean=30.12s`, an inter-report interval).

| Claim | Measured from | Bound |
| --- | --- | --- |
| Report inter-arrival (`test_ingest.py`) | Gaps between the sample timestamps `GET /api/v1/hosts/{id}/metrics` returns, at least four comparable intervals per host | Mean within 30 s +/-2 s; p95 at most 35 s |
| Alert latency (`test_alerting.py`) | The first breaching sample to the `alert_events.created_at` of the `firing` transition | At most 2 report intervals plus one 15 s evaluation tick (75 s) |
| Terminal round trip (`test_terminal.py`) | Every probe's `input` frame to the first `data` frame that carries that probe's answer | Mean at most 0.5 s; p95 at most 2.0 s |
| Log tail delay (`test_logs.py`) | An ingested line to its arrival on the open tail socket | p95 at most 2.0 s |
| Rotation line accounting (`test_logs.py`) | The `evt` numbers the tail delivered over a 75-second window that spans a rotation | At least eight follow-on lines, all distinct, forming the consecutive even run `loggen` writes, so nothing was lost or duplicated |
| Container stop elapsed (`test_containers.py`) | The action request to the `exited` state | Bounded by the agent's own 10-second stop grace |

## The simulated-fleet boundary

The local stack is a simulation, and which parts are real is worth stating plainly. Each
simulated host is a `debian:13.8-slim` container treated as a real server would be.

| Real, not simulated | How |
| --- | --- |
| The agent | The real `fleetview-agent` binary is built from `agent/` in the image's Go stage and installed by the same `deploy/agent/install.sh` a real host runs: same user, same binary path, same configuration file. Its daemon-socket privilege is the one difference: that is granted at container start rather than at install time, as the daemon-socket privilege row below states |
| nginx and redis-server | Debian packages running as ordinary processes with real listening sockets |
| Log rotation | A real `logrotate -f` cycle every 60 seconds using rename-and-create, over files `loggen.sh` keeps writing |
| The git fixture | A real checkout at `/srv/app` with a real bare remote at `/srv/git/demo.git` |
| The deployment restart | A real `docker compose -f /srv/app/docker-compose.yml up -d --no-deps demo` against the mounted daemon socket |
| Supervision | `tini` as PID 1 plus `deploy/simhost/entrypoint.sh`, which forwards signals the way systemd does |

| Simulated | Why, and what it means for a reviewer |
| --- | --- |
| The host's own Docker daemon | Containers come from the **outer** Docker daemon through a mounted `/var/run/docker.sock`, with a per-host label filter (`fleetview.host=<name>`) so each agent sees only the containers seeded for it. On a real host each agent talks to its own daemon; the label filter is the deliberate stand-in for that isolation |
| Daemon-socket privilege | The image ships no `docker` group, because the mounted `/var/run/docker.sock` carries the host's GID and no build step can know it. `deploy/simhost/entrypoint.sh`'s `grant_docker_socket_access` settles the privilege at container start: it reads that GID, creates or finds a group carrying it (`created the group <name> with GID <n> for /var/run/docker.sock`) and adds the `fleetview` user to it (`added fleetview to the group <name> (GID <n>) so it can reach /var/run/docker.sock`). A real host's `deploy/agent/install.sh` adds `fleetview` to the host's own `docker` group at install time (`docs/agent.md`). In both cases the socket itself is never widened — only the group the agent belongs to changes — so the container operations the agent performs hold the privilege a real install grants and nothing more |
| The seeded workload container | No fixture file seeds containers, so each simulated host seeds its own: `deploy/simhost/entrypoint.sh`'s `seed_workload_container` starts one with `docker run --detach --name … --label fleetview.host=<name> --pull=never`, which is what puts a container in front of row 3 before a reviewer looks. The suite never shells out to `docker` itself, which `tests/e2e/conftest.py` records as the reading taken. A host whose socket or image is unavailable logs that and continues without its container, so row 3 on such a host finds no seeded container |
| systemd | The container has no booted systemd. The agent reports `systemd: false` with an empty unit list, service discovery runs on process and listening-port signatures, and every simulated host's deployment target takes the `compose` path |
| The host's network namespace | An inter-host connection is held open by `entrypoint.sh` from `sim-host-a` to `sim-host-b:8080` rather than by a real workload, and the connection-kill negative is driven through the enrolled-host path |
| A host's agent stopping | No HTTP call can stop a seeded host's container, so the negative cases that need a silent, unrepeated or reconfigured host enrol one through `POST /api/v1/hosts` and drive `POST /api/v1/agent/reports` directly |

The systemd paths (the unit inventory and the `systemctl restart` a deployment performs) are
covered by the agent's Go unit tests against recorded `systemctl show` fixtures and are **not**
exercised by the local stack. A reviewer who needs those paths exercised runs them where systemd
is present. Equally, a host's unit name on the Services page, which is `null` here, is a
systemd-host observation that the unit tests cover and this stack cannot show.

## Deterministic fixtures

Every fixture fixes its inputs so two runs of the same check see the same numbers.

| Fixture | What it fixes |
| --- | --- |
| `fixtures/scenarios/steady.yaml` | A calm host: every metric stays below every threshold at every step, so no alert rule can fire. The baseline rows 1, 5 and 8 read |
| `fixtures/scenarios/cpu-spike.yaml` | A sustained CPU event: baseline 23.9 %, then 94.0 %, 97.5 % and 91.4 % (`cpu.usage_total`, derived as `100 - usage_idle`), then a recovery at 29.1 % and a resting 24.9 %, so the two-breach rule fires and the third breach is a suppressed repeat. Row 4 |
| `fixtures/scenarios/disk-fill.yaml` | One mount fills past 85 % while every other mount stays flat, so exactly one alert instance opens, targeting the mount path. The disk variant of row 4 |
| `fixtures/scenarios/mem-pressure.yaml` | Memory climbs past 95 % for three consecutive reports, with `cached_bytes` shrinking and `swap_used_percent` rising. The memory variant of row 4 |
| `fixtures/scenarios/process-crash.yaml` | A watched process, `redis-server`, leaves the reported process table for three consecutive reports and returns, which is the `process.present` variant of row 4 and the event a reviewer pairs with row 5 |
| `fixtures/log-corpus.ndjson` | 60 lines with known sequences, sources and levels, including the `payment-gateway timeout` phrase. The search expectation in row 6 is derived from it at run time |
| `fixtures/topology-expected.json` | Three host nodes, the one expected inter-host edge `sim-host-a -> sim-host-b:8080`, the per-host port set `{8080, 6379}`, and the invariants row 8 asserts |
| The two-commit git fixture | Built by `deploy/simhost/seed-repo.sh`: the bare remote on commit 2, the checkout on commit 1, clean and one commit behind, so the first deploy is a real forward move and a rollback returns to commit 1 |

The scenarios are played by the agent's `synthetic` block (a fixed seed and an injectable clock),
so a scenario's values are byte-identical between runs. `synthetic` belongs to acceptance runs
only and must stay absent on an operator's host; `deploy/agent/agent.yaml.example` comments it
out for exactly that reason.

### The receivers

No mailbox and no Slack workspace is involved. Both receivers are asserted through their own
APIs.

| Receiver | Surface | Used for |
| --- | --- | --- |
| Mailpit | `GET /api/v1/messages`, `DELETE /api/v1/messages`, `GET /api/v1/message/{id}` on port 8025 (SMTP on 1025) | Reading and clearing delivered email, and the message body behind a listed id |
| Slack stub | `POST` to any path outside `/_` is recorded; `GET /_recorded`, `DELETE /_recorded`, `GET /_health`, `POST /_mode` on port 8099 | Reading and clearing recorded webhook POSTs, the stack's health check, and switching the answer to 500 for the failure negative |

`POST /_mode` is what the Slack failure negative uses: the stub answers 500 for the configured
number of requests, so one delivery is recorded `failed` while the email is still delivered, and
the test puts the stub back to `{"status": 200, "fail_next": 0}` afterwards. Every path starting
with `/_` is reserved for the stub's control surface, so no webhook URL can collide with it.

## The manual path with no CI

Everything the workflow runs can be run by hand, in the order below.

### Prerequisites

| Tool | Version | Needed for |
| --- | --- | --- |
| Go | 1.27.5 | `agent/go.mod` requires it; the agent's tests and build |
| Python | 3.12.16 | The backend and the end-to-end suite |
| Node.js | 22.24.0 | The dashboard; `frontend/package.json` requires 22.22.2 or newer |
| Docker Engine with the compose plugin | current | The composed stack, and nothing else |
| PostgreSQL | 17 | The backend's integration tests |
| git | current | The deployment fixture and the agent's deployment targets |
| `systemd-analyze` | current | Verifying `deploy/agent/fleetview-agent.service` |

### Running each suite by hand

```
# Agent
$ cd agent && go test ./...

# Backend: unit tests pass with no FLEETVIEW_* variable set; the integration
# tests read FLEETVIEW_DATABASE_URL and skip themselves when it is unset.
$ cd backend && FLEETVIEW_DATABASE_URL='postgresql+asyncpg://fleetview:fleetview@127.0.0.1:5432/fleetview' \
      python -m pytest tests/unit tests/integration -m "not e2e"

# Dashboard
$ cd frontend && npm run lint && npm run typecheck && npm test && npm run build
```

The backend's integration tests create and drop a throwaway PostgreSQL schema per test, so the
role in `FLEETVIEW_DATABASE_URL` needs permission to create schemas; no extension is required.
The full command set, with the coverage gates, is in `.github/workflows/ci.yml`.

### Running the end-to-end suite by hand

```
$ cp .env.example .env
$ make up
$ make verify
```

`make verify` blocks until the eight services are healthy and the seed job has exited 0, probes
each published health signal from this host (`$DASHBOARD_URL/healthz`, `$MAILPIT_URL/api/v1/info`,
`$SLACKSTUB_URL/_health` and `pg_isready` inside the `postgres` container), and only then runs the
suite — the three steps are described under [`make verify`](#make-verify). To run pytest yourself
against the same stack, from the repository root:

```
$ python -m pytest tests/e2e -m e2e
$ python -m pytest tests/e2e/test_logs.py -m e2e
```

That needs the backend's manifests installed in the interpreter you use: the suite imports
`httpx` and `websockets` from the runtime manifest and `pytest` and `pytest-asyncio` from the
development manifest.

### What CI adds

`.github/workflows/ci.yml` runs the same commands in four jobs. The agent, backend and frontend
jobs need no Docker daemon. The end-to-end job probes `docker info` first and, on a runner with
no daemon, skips `make up` and `make verify` with a message instead of failing, which is why the
other three jobs are the ones that gate a change where the daemon is absent.
