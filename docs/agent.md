# Fleetview host agent

`fleetview-agent` is one statically linked Go binary (`CGO_ENABLED=0`) with no runtime dependency
on the host: no libc and no interpreter. It collects the host's metrics and inventory,
tails the log files the host administrator has allowed, runs the host's health probes, and
executes the allowlisted host actions — the browser terminal, the Docker container operations
and a deploy or rollback — over one agent-initiated WSS control channel.

The agent dials out and listens on no port. Both channels are outbound against `backend_url`:
`POST /api/v1/agent/reports` and `POST /api/v1/agent/logs` over HTTPS, and
`WSS /api/v1/agent/channel` for the operator actions. A managed server therefore needs no
inbound firewall rule, only egress to the control plane.

Related documents: [docs/architecture.md](architecture.md) (the trust boundary, the allowlist
rationale and the data flow), [docs/api.md](api.md) (the endpoints, with the channel's frame
types, heartbeat and close codes), [docs/operations.md](operations.md) (retention, backups and
the control-plane playbooks), [docs/acceptance.md](acceptance.md) (how the delivered binary and
the simulated hosts are exercised).

## Host requirements

| Requirement | What the agent needs it for | When it is missing |
| --- | --- | --- |
| A systemd-based Linux distribution | The delivered unit supervises the process: `Restart=always`, `RestartSec=5s`, `TimeoutStopSec=20s`, and a start limit of five starts in 60 s that turns a crash loop into a visible failed unit | The agent runs under whatever supervises it instead — the container image uses `tini` — and the unit does not apply; unit inventory and `systemctl restart` deploys are unavailable. See [Hosts without systemd](#hosts-without-systemd) |
| Linux | The binary is built for `linux/amd64` and reads `/proc` and `/sys` | Windows, macOS and BSD are out of scope; no build is published for them |
| `/proc` and `/sys` mounted | CPU, memory, disk, network, listening sockets, established connections and the process table are read from them | Reports carry no metric families and the topology has nothing to read |
| A reachable Docker Engine socket, and `docker` group membership for the `fleetview` user (or equivalent rootless ownership) | Container inventory, container logs, start/stop/restart and image pull go through `docker.socket_path` (default `/var/run/docker.sock`). `install.sh` adds `fleetview` to the `docker` group when that group exists | The container surfaces report `runtime unavailable` for this host, the failure is audited, and the rest of the host's monitoring continues |
| Read permission on each configured log path, typically through the `adm` group | The tailer opens `log_sources[].path` and follows it; the `fleetview` user must be able to read the file and traverse every directory above it | That source ships no lines; the journal carries `tailer: log source is not readable; retrying` with the source id, and the path and cause on the `--log-level debug` record |
| The `git` binary, with a credential mechanism already configured on the host | A deploy or rollback fetches and resets the configured checkout | Every deploy on the host fails at the git step; the deployment record carries the error. Without a deployment target the agent needs no git |
| `systemctl` | The unit inventory in each report, and the restart a `service_kind: systemd` deployment target performs | The inventory reports `systemd: false` with an empty unit list, and a `systemd` target fails with `systemd_unavailable` before any git work |
| Outbound reachability to `backend_url` | Every request the agent makes | Reports spool and the control channel retries with backoff; nothing reaches the dashboard |
| A writable state directory | The report spool, the sequence counter, the tailer positions and the effective configuration live in `state_dir` (default `/var/lib/fleetview`), owned by `fleetview` at mode 0750 | Startup fails on the state directory |

**Least privilege.** The agent is the only Fleetview component with host privilege, and what it
can do there is enumerated by three fixed allowlists: seven Docker daemon calls compiled into the
binary, the log paths inside their configured `allowed_roots`, and the deployment targets' git
verbs plus one service restart. The host administrator grants those — group membership, file
permissions, a login shell — and the unit itself grants no privilege. Why each allowlist is
bounded the way it is, and what the control plane cannot reach through the agent, is in
[docs/architecture.md](architecture.md) under "The trust boundary".

**Platform boundary.** Managed hosts are Linux only. Windows, macOS and BSD hosts, and agents on
container platforms, are out of scope.

### Resource ceilings

The agent runs on every production server, so its footprint is a design constraint rather than a
tuning knob. Each ceiling below exists for a reason a future change will be tempted to break.

| Ceiling | Value | Why it is there |
| --- | --- | --- |
| Resident set target | 50 MB, with `GOMEMLIMIT=48MiB` in the unit's and the image's environment, read natively by the Go runtime | The process must share a host with the workloads it monitors; the soft limit lets the collector work ahead of the target instead of being capped hard |
| Goroutines | One collector, one reporter, one channel reader, one writer per active control stream, one reader per log source | Concurrency is fixed at startup rather than growing with load; the log-source list is capped at 128 for exactly this reason |
| Control-channel frame | 256 KiB (`MaxFrameBytes`) | Both ends refuse an oversized frame before it reaches the socket, so no single operation can buffer unbounded memory |
| Terminal read buffer | 32 KiB per session, with at most `pty.max_sessions` sessions | A password prompt or a burst of build output cannot make one session allocate without limit |
| Log file reader | 64 KiB read buffer, 8 KiB per line (a longer line is marked `…[truncated]`), 500 lines per shipped batch | One source emitting megabyte-long lines must not turn the ring into hundreds of megabytes |
| Log ring buffer | 1,000 lines per followed source | A burst on a busy file is bounded in memory; the oldest line is dropped instead |
| On-disk spool | 64 MB (`spool_max_bytes`, default `67108864`), oldest report dropped first | A control plane that is away for hours will fill whatever ceiling is set, so raising it is a decision about disk on every host in the fleet |

## Building the release artefacts

`make agent` cross-compiles the binary and assembles the release tarball:

```
$ make agent
```

It produces two files under `dist/`:

| Path | Contents |
| --- | --- |
| `dist/fleetview-agent` | The static binary for `linux/amd64`, built with `CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags "-s -w -X main.version=$(VERSION)"`, so `--version` reports the build it came from |
| `dist/fleetview-agent_<VERSION>_linux_amd64.tar.gz` | The five files one host needs, flat in the archive: `fleetview-agent`, `fleetview-agent.service`, `agent.yaml.example`, `install.sh` and `uninstall.sh` |

`VERSION` defaults to `1.0.0` and is overridden per build — `make agent VERSION=<tag>` — so the
tarball's name states the version inside it. The version is reported in the agent's hello frame
and in every report, so the dashboard shows which build each host runs.

## Installing

### Step 0: create the host record

The agent's identity comes from the control plane before any agent runs. As an administrator,
create the host record in the dashboard (`POST /api/v1/hosts`), give it a name and any labels, and
copy the agent token the response carries. The token is shown exactly once: the control plane
stores only its argon2id hash and the token's last four characters for identification, so a lost
token is rotated (`POST /api/v1/hosts/{id}/token`), never recovered. The host record's ULID is the
`host_id` the agent reports under — identity is the ULID, never an IP address.

### The sequence for a fresh host

The agent exits when it cannot read its token file, so install without starting the unit, write
the token, and then start it:

```
$ tar -xzf fleetview-agent_1.0.0_linux_amd64.tar.gz
$ sudo ./install.sh --binary ./fleetview-agent --no-start \
      --backend-url https://fleetview.example.com \
      --host-id <host_id>
$ sudo sh -c 'umask 077; printf "%s\n" "<agent_token>" > /etc/fleetview/agent.token'
$ sudo chown fleetview:fleetview /etc/fleetview/agent.token
$ sudo systemctl enable --now fleetview-agent
$ systemctl status fleetview-agent
```

`--no-start` writes the unit without enabling or starting it, which is why the last step enables
and starts it in one go: a plain `systemctl start` would leave the unit disabled, and the agent
would not come back after a reboot.

`<host_id>` is the ULID the control plane issued and `<agent_token>` is the one-time value the
dashboard showed. A command written on the command line puts the token into the shell history, so
when that matters write the file from a variable instead:

```
$ read -rs TOKEN          # in bash: paste the one-time token and press Enter
$ sudo sh -c 'umask 077; printf "%s\n" "$1" > /etc/fleetview/agent.token' _ "$TOKEN"
$ unset TOKEN
```

The file must end up owned by `fleetview:fleetview` at mode 0600. The agent trims surrounding
whitespace, refuses an empty file, refuses a non-regular file, refuses one larger than 4096 bytes,
and refuses one carrying any group or other permission bit.

An install that ends at the last line of `install.sh` (without `--no-start`, `--no-unit` or
`DESTDIR`) has already reloaded systemd, enabled the unit and started it. Where the token file is
not written yet, each start fails on purpose and systemd retries the unit every five seconds; the
log line to look for is `the agent token could not be read`. The unit's start limit
(`StartLimitBurst=5` within `StartLimitIntervalSec=60s`, reached after about twenty seconds at
`RestartSec=5s`) then leaves it in the `failed` state, so a token written after that window needs
`sudo systemctl reset-failed fleetview-agent && sudo systemctl start fleetview-agent`, while a
token written inside the window is picked up by the next scheduled start on its own. The
installer watches the unit for five seconds after starting it, reports that state as a warning
and exits 0 while the token file is absent, and treats a unit that did not come up while a token
file exists as a failure that names `journalctl -u fleetview-agent -n 20`.

### Installer options

`deploy/agent/install.sh` is prompts-free and idempotent: re-running the same command leaves the
same state. `install.sh --help` prints the same list.

| Option | Effect |
| --- | --- |
| `--binary PATH` | The agent binary to install. Defaults to `./fleetview-agent` when it exists in the current directory, otherwise the `fleetview-agent` beside the script, which is where the release tarball keeps it |
| `--config PATH` | Install `PATH` verbatim as `/etc/fleetview/agent.yaml`. The agent validates it at startup. Cannot be combined with the configuration flags. `--config-file PATH` is a synonym |
| `--backend-url URL` | `backend_url`: absolute `http://` or `https://` URL of the control plane. Required without `--config` |
| `--host-id ID` | `host_id`: this host's ULID, 26 characters of `0-9` and `A-Z` without `I`, `L`, `O` and `U` — the form the `hosts` table enforces. Required without `--config` |
| `--token-file PATH` | `token_file` (default `/etc/fleetview/agent.token`) |
| `--state-dir PATH` | `state_dir` (default `/var/lib/fleetview`). The directory is created, owned by `fleetview`, mode 0750 |
| `--report-interval D` | `report_interval` as a Go duration between `5s` and `300s` (default `30s`). A value the agent would refuse at startup is refused here instead |
| `--spool-max-bytes N` | `spool_max_bytes` between `1048576` (1 MiB) and `1073741824` (1 GiB) (default `67108864`, 64 MiB) |
| `--docker-socket P` | `docker.socket_path` (default `/var/run/docker.sock`) |
| `--registry-allowlist CSV` | `docker.registry_allowlist` as bare registry hosts (default `docker.io`). No scheme, no path, no port |
| `--image-allowlist CSV` | `docker.image_allowlist` as regular expressions (default empty: any reference an allowed registry serves). A regex that itself contains a comma has to be added to `agent.yaml` by hand |
| `--container-label-filter KV` | `docker.container_label_filter` as comma-separated `key=value` pairs, for example `fleetview.host=web-1` (default empty: the whole Docker daemon). A pair the agent would refuse at startup — no `=`, an empty key or a key containing whitespace — is refused here instead |
| `--shell PATH` | `pty.shell` (default `/bin/sh`) |
| `--idle-timeout D` | `pty.idle_timeout` as a Go duration (default `15m`) |
| `--max-sessions N` | `pty.max_sessions` (default `2`) |
| `--no-unit` | Do not install the systemd unit. An already installed unit is left untouched. `--no-systemd` is a synonym |
| `--no-start` | Install the unit but do not reload systemd, enable it or start it |
| `--upgrade` | Replace the binary and unit and restart the unit, keeping configuration, token and state; see [Upgrading](#upgrading) |
| `-h`, `--help` | Print the usage block and exit |

Exit status is 0 when the agent is installed, 1 when a precondition of this host is not met (not
root, no systemd to install the unit with, the unit file missing from the tarball, `--upgrade`
with nothing installed yet, a unit that did not come up) and 2 when an option or a value for one
is refused.

`DESTDIR=<dir>` is an environment variable rather than a flag: it stages every written path under
`<dir>`, creates no user or group, applies no ownership and never calls `systemctl`. It must be an
absolute path. Values in the rendered configuration keep the paths belonging to the target
system, so a staged `state_dir` is still `/var/lib/fleetview`.

A configuration key whose flag was not given is left out of the rendered file, so the agent's own
default applies. Every value is validated before it is written: paths must be absolute, no value
may be empty or span lines, and a duration or session cap of zero is refused rather than written,
because the agent refuses a zero there and takes its default only when the key is absent.
`log_sources`, `deployment_targets`, `service_checks` and the `synthetic` block have no install
flag: add them to `/etc/fleetview/agent.yaml` by hand, or manage the three lists from the
dashboard once the agent is running.

### What the installer does

1. Creates the `fleetview` system group and user when they are absent — a system account with
   `/var/lib/fleetview` as its home and `/usr/sbin/nologin` as its shell, so nothing can log in
   as it.
2. Adds `fleetview` to the `docker` group when that group exists, and says so plainly when the
   host has none, because container operations stay unavailable until a Docker daemon with that
   group is installed.
3. Creates `/etc/fleetview` (root:fleetview, mode 0750) and the state directory
   (fleetview:fleetview, mode 0750).
4. Installs the binary at `/usr/local/bin/fleetview-agent` (root:root, mode 0755) by writing a
   temporary file and renaming it, so an upgrade replaces the binary atomically and a running
   process keeps its old inode.
5. Writes `/etc/fleetview/agent.yaml` (root:fleetview, mode 0640) — verbatim from `--config`, or
   rendered from the flags.
6. Installs `deploy/agent/fleetview-agent.service` at
   `/etc/systemd/system/fleetview-agent.service` (root:root, mode 0644), unless `--no-unit` is
   passed.
7. Reloads systemd, enables the unit and starts it — or restarts it when it is already active —
   unless `--no-start` or `--no-unit` is passed.
8. Watches the unit for five seconds after starting it: a unit that did not come up while a token
   file exists fails the install, and a unit that is restarting only because the token file is
   absent produces a warning and exit 0.

It is non-interactive and idempotent, so re-running it on a configured host changes nothing it
does not need to. The agent token is the one file it never touches: `install.sh` neither reads,
writes nor prints it.

### What the installer writes

| Path | Owner | Mode | What it is |
| --- | --- | --- | --- |
| `/usr/local/bin/fleetview-agent` | root:root | 0755 | The binary. Replaced in place on an upgrade |
| `/etc/fleetview` | root:fleetview | 0750 | Readable by the agent's user, writable only by root |
| `/etc/fleetview/agent.yaml` | root:fleetview | 0640 | The configuration: `--config` verbatim, or rendered from the flags |
| `/etc/fleetview/agent.token` | fleetview:fleetview | 0600 | This host's agent token, written by the administrator and by nothing else |
| `/var/lib/fleetview` | fleetview:fleetview | 0750 | The state directory named by `state_dir` |
| `/var/lib/fleetview/sequence` | fleetview:fleetview | 0600 | The last report sequence number stamped, in decimal |
| `/var/lib/fleetview/spool/spool.ndjson` | fleetview:fleetview | 0600 | Reports not yet delivered, one JSON report per line |
| `/var/lib/fleetview/spool/spool_dropped` | fleetview:fleetview | 0600 | The count of reports dropped at the spool cap, not yet carried by an accepted report |
| `/var/lib/fleetview/positions.json` | fleetview:fleetview | 0600 | The log tailer's per-path read positions |
| `/var/lib/fleetview/config.effective.json` | fleetview:fleetview | 0600 | The configuration a `config.sync` push persisted |
| `/etc/systemd/system/fleetview-agent.service` | root:root | 0644 | The unit. Absent when `--no-unit` was passed |

### The systemd unit

The unit the installer writes is `deploy/agent/fleetview-agent.service`. As delivered it sets:

| Setting | Value | Why |
| --- | --- | --- |
| `After`, `Wants` | `network-online.target` | The agent reaches everything outbound, so it waits for a usable network. `docker.service` is deliberately not named: a host whose Docker daemon is absent, stopped or rootless still has monitoring, logs and a terminal |
| `StartLimitIntervalSec`, `StartLimitBurst` | `60s`, `5` | An invalid `agent.yaml` or a revoked token makes the agent exit non-zero on purpose, so the limit turns a crash loop into a visible failed unit instead of an endless restart storm |
| `Type`, `User`, `Group` | `simple`, `fleetview`, `fleetview` | The agent runs unprivileged; the only host authority it has is what the administrator granted that user |
| `WorkingDirectory`, `StateDirectory` | `/var/lib/fleetview`, `fleetview` | systemd creates and owns the state directory for the service user, and the same directory is where the process writes its spool, positions and effective configuration |
| `Environment` | `GOMEMLIMIT=48MiB` | The one environment value the unit sets: the Go runtime reads it natively and works ahead of the 50 MB resident-set target. No secret is placed in the unit's environment |
| `ExecStart` | `/usr/local/bin/fleetview-agent --config /etc/fleetview/agent.yaml` | The installed binary and the configuration path, which is also the binary's own `--config` default |
| `Restart`, `RestartSec` | `always`, `5s` | The agent never exits on a transient failure — it spools and retries — so a restart answers the exits it does have: an invalid configuration, an unreadable token, a crash |
| `TimeoutStopSec`, `KillMode` | `20s`, `control-group` | `SIGTERM` first and `SIGKILL` twenty seconds later, which leaves headroom for the agent's ten-second drain; the control-group kill keeps a terminal shell, a running git or a log reader from outliving the stop |
| `StandardOutput`, `StandardError`, `SyslogIdentifier` | `journal`, `journal`, `fleetview-agent` | The agent logs structured JSON, and the journal is the operator's window: `journalctl -u fleetview-agent -f` |
| `LimitNOFILE` | `65536` | One descriptor per active control-channel stream, per followed log file and per PTY, against a default soft limit of 1024 |
| `ProtectSystem`, `ProtectKernelTunables`, `ProtectControlGroups` | `full`, `yes`, `yes` | `/usr`, `/boot` and `/etc` are read-only to the service, so a shell opened in the browser cannot rewrite the binary, `agent.yaml` or the token file, while the state directory, a checkout under a configured path such as `/srv/app`, the log paths and the Docker socket stay usable |
| `ProtectHome`, `PrivateTmp` | `yes`, `yes` | The agent's paths are host paths under `/etc`, `/var` and an operator-chosen root such as `/srv`, never another account's home directory; its own temporary files stay private to the unit, so a shell in the terminal cannot steer the paths it writes through |

Hardening is deliberately left out where the work in the unit needs it, and the unit's own
comments record each case:

- `ProtectSystem=strict` — a deployment target resets a git checkout at an operator-chosen
  `repo_path` and the spool lives under `/var/lib/fleetview`, so the whole filesystem cannot be
  made read-only without enumerating those paths at install time. `full` keeps the binary's and
  the configuration's directories read-only and leaves deploy and rollback working.
- `NoNewPrivileges` — the interactive shell the host has granted an operator runs under the
  agent's own privilege, and no-new-privileges would stop a setuid tool such as `sudo` from
  working inside it. Whether an operator may escalate is a decision for the host administrator.
- `PrivateDevices` — a terminal session allocates its PTY from `/dev/ptmx` and `/dev/pts`, so the
  unit stays on the host's `/dev`.
- A capability bounding set or a syscall filter — both narrow what a shell started in the terminal
  may do, and the service itself runs unprivileged with no capability granted.

The unit is validated in CI with the command its header names:

```
$ systemd-analyze verify deploy/agent/fleetview-agent.service
```

`verify` resolves every path the unit names, so what it looks for exists before the check runs:
`.github/workflows/ci.yml` creates the `fleetview` group and account that the unit's `User=` and
`Group=` name, and writes a stub executable at `/usr/local/bin/fleetview-agent` (mode 0755) —
the step validates the unit file, not the binary — then fails the job on any diagnostic
`verify` prints. The configuration file need not exist for the unit to parse.

### Verifying the install

```
$ fleetview-agent --version
$ sudo systemctl status fleetview-agent
$ journalctl -u fleetview-agent -n 50 --no-pager
```

`--version` prints `fleetview-agent <VERSION>` and exits 0. The journal shows the startup lines
as JSON: `report loop started` with the interval and its jitter, and `agent channel connected` once
the control channel has completed its handshake.

Within one report interval the host appears `up` in the dashboard, and `GET /api/v1/hosts` shows a
`last_report_at` that keeps advancing, together with the `agent_version` and `clock_offset_ms` the
host is reporting. The token file must be neither missing, empty nor readable beyond its owner:
the process refuses to start otherwise, and the refusal names the path or the mode, never the
token's value.

## Configuring

### Where the configuration lives

The agent reads one YAML file, `/etc/fleetview/agent.yaml` by default, once at startup. The key
set is **closed**: the decoder rejects every key this agent version does not declare, so a typo or
a stale key is a startup failure naming the key, never a silently ignored setting. The file must
hold exactly one YAML document, and every path in it must be absolute.
`deploy/agent/agent.yaml.example` documents the same keys and defaults; it ships in the release
tarball as `agent.yaml.example` and is the reference to copy from.

The validated result is immutable for the process's life. The one mutation path is a `config.sync`
frame pushed by the control plane, which never mutates the receiver: it returns a new
configuration the agent adopts on its next cycle and persists to
`<state_dir>/config.effective.json`.

### Scalar keys

| Key | Default | Validation |
| --- | --- | --- |
| `backend_url` | none, required | An absolute `http://` or `https://` URL with a host and no credentials in it; a URL carrying credentials is refused, since a URL error would print them into the journal |
| `host_id` | none, required | The host's ULID, issued once by the control plane |
| `token_file` | `/etc/fleetview/agent.token` | Absolute path of the token file. Only the agent opens it; `install.sh` never does |
| `report_interval` | `30s` | A Go duration string between `5s` and `300s`. A bare integer is refused because it would be read as nanoseconds, and so is a written `0s`. Each cycle carries up to a second of jitter so a fleet does not arrive in bursts |
| `state_dir` | `/var/lib/fleetview` | Absolute path writable by the `fleetview` user |
| `spool_max_bytes` | `67108864` (64 MiB) | Between `1048576` (1 MiB) and `1073741824` (1 GiB). The ceiling on the on-disk report spool |

### `log_sources`

The log files the tailer may follow.

| Field | Meaning |
| --- | --- |
| `id` | The `log_sources.id` the control plane issued for the source, in decimal, written as a string (`"1"`, `"42"`). The agent tags every shipped line with it, which is how the control plane attributes lines to the source. Unique in the file |
| `path` | Absolute path of the regular file to follow. It must sit inside one of this source's `allowed_roots`, must not contain a `..` element, and when it already exists it must name a regular file — an existing directory, FIFO, socket or device is refused, with its mode |
| `allowed_roots` | Absolute directories this source may read from |

`allowed_roots` is the host's grant, and the agent re-checks it every time it opens a file and
again on a backfill read, resolving symlinks first, so a link inside a root that points outside it
is refused rather than followed. The open then checks the descriptor's own type: anything that is
not a regular file — a directory, FIFO, socket or device — is refused, so a path that names one
produces an error record and ships nothing instead of being followed, and the inventory reports a
zero size and inode for it rather than the directory's own size. A `config.sync` push may narrow
what the host reads inside a root but can never widen or add one, so a host that lists no log
source grants nothing and refuses every pushed source. A rotated file is followed by device and
inode, so a rename-and-create rotation keeps the lines written to the file rotated away instead
of losing them.

### `deployment_targets`

The git checkouts the dashboard may deploy and roll back, and how each one restarts what it
serves. These fields are the only source of the argv the deploy runner builds, so a request from
the control plane can never supply one: git runs as argv (`fetch`, `rev-parse`, `reset --hard`
with a resolved commit), and the restart is `systemctl restart <service_name>` or `docker compose
-f <compose_file> up -d --no-deps <service_name>`. No shell is involved anywhere.

| Field | Meaning |
| --- | --- |
| `id` | Identifier used by the API and in deployment records. Unique in the file |
| `repo_path` | Absolute path of the git checkout on this host |
| `remote` | Git remote to fetch from, usually `origin` |
| `branch` | Branch to deploy |
| `service_kind` | `systemd` (restarts a unit with `systemctl restart`) or `compose` (restarts a compose service with `docker compose up -d --no-deps`). Each kind requires its companion fields |
| `service_name` | The systemd unit, or the compose service, to restart |
| `compose_file` | Absolute path of the compose file. Required for, and only validated on, a `compose` target |

A host with no booted systemd refuses a `systemd` target with `systemd_unavailable` before any git
work is done, which is why the simulated hosts take the `compose` path.

A target whose configured checkout is not a directory on this host is refused with
`repo_path_unavailable`, also before any git work. The control plane cannot see a host filesystem,
so `repo_path` is checked here, when a deployment starts, rather than when the target is admitted:
a missing path, a path naming a file and a symlink that leads nowhere are refused, while a
checkout reached through a symlink that resolves counts as present. The refusal leaves the checkout
as it was, and a target may be configured before its checkout is created or its filesystem
mounted.

The local `deployment_targets` are also the host's grant for pushed deployment targets: a
`config.sync` push may narrow what the host deploys to the `repo_path` and `compose_file` paths
these targets already declare, and a pushed target whose `repo_path` or `compose_file` lies
outside them is refused, dropped from the pushed list and reported in the agent's answer while
the rest of the push applies. A host that lists no deployment target grants no deployable path
and refuses every pushed target.

### `service_checks`

Health checks the host administrator adds on top of automatic service discovery. Their results
ride the report's `services[].checks[]` into the health history, and the port a check dials is how
the agent attaches it to the service it discovered.

| Field | Meaning |
| --- | --- |
| `id`, `name` | Identifier; `name` is used when `id` is empty. The pair must be unique across the list |
| `kind` | `tcp` (dial `target:port`), `http` (request `target:port/path`) or `process` (look for a process named `target`) |
| `target` | Host for `tcp` and `http`, process name for `process` |
| `port` | 1 to 65535; required for a `tcp` check |
| `path` | Request path for an `http` check, for example `/healthz` |
| `interval_seconds` | How often the check runs, 0 to 3600. `0` means on every report cycle |

One configuration carries at most 128 checks and at most 128 log sources: every check costs a
probe on each report cycle and every log source costs a reader goroutine and an open file, so
neither list is left unbounded for a push to multiply.

### `pty`

Each terminal session opened from the dashboard is a login shell running as the `fleetview` user,
spawned with no `-c` argument, so terminal input only reaches the PTY's stdin exactly as an SSH
session's would.

| Key | Default | Validation |
| --- | --- | --- |
| `pty.shell` | `/bin/sh` | Absolute path of the shell a session spawns |
| `pty.idle_timeout` | `15m` | A Go duration greater than zero; a written `0s` is refused. An idle session is closed after it |
| `pty.max_sessions` | `2` | At least 1; a written `0` is refused. The number of concurrent sessions this host allows |

The control plane applies its own limits to a session — the role required to open one, a per-host
cap and a hard maximum session length — which [docs/api.md](api.md) states.

### `docker`

| Key | Default | Validation |
| --- | --- | --- |
| `docker.socket_path` | `/var/run/docker.sock` | Absolute path of the daemon socket |
| `docker.registry_allowlist` | `["docker.io"]` | Bare registry hosts with no scheme, no path and no port. The image-reference pattern admits `:` only as the tag separator, so a port-bearing entry is refused at startup, naming `docker.registry_allowlist[<index>]`. Widen it per host only for a registry this host is meant to pull from |
| `docker.image_allowlist` | empty | Go regular expressions narrowing what may be pulled from an allowed registry, matched against the **whole** reference — an unanchored entry cannot widen the policy to anything that merely contains it. Invalid expressions stop the agent at startup, naming `docker.image_allowlist[<index>]`. An empty list is not "pull nothing": it admits any reference that passes the reference pattern |
| `docker.container_label_filter` | empty | Comma-separated `key=value` pairs that narrow the container inventory to containers carrying those labels. A malformed pair is a startup error rather than being ignored, so a typo cannot widen the filter |

The seven Docker daemon calls the agent may make — list and inspect containers, read container
logs, start, stop and restart a container, pull an image — are compiled into the binary rather
than configured, so widening the host's Docker reach is a change to the agent, not a file edit.
There is no code path to exec, create, attach, copy or remove.

An empty `container_label_filter` means every container on the daemon is visible; a filter narrows
the inventory to containers carrying those labels. That is how the three simulated hosts in the
composed stack each see only their own containers on one shared daemon — see
[docs/acceptance.md](acceptance.md).

### `synthetic`

`synthetic` replaces the four metric families with a deterministic playback from a scenario file.
It belongs to acceptance runs only — a host with this block reports the scenario's numbers instead
of its own, while the rest of its inventory still comes from the host — and must stay absent on an
operator's host. `scenario` is the path of the scenario file, one of `fixtures/scenarios/*.yaml`,
and is required when the block is present; `seed` fixes the playback and defaults to `0`, which
takes the scenario file's own seed. The block is commented out in `agent.yaml.example`, because
an absent block is the production value.

### Validation rules you will meet

A configuration that fails validation never starts the agent; the message names the key, and for
list entries the index as well.

- `backend_url` must parse as an absolute `http` or `https` URL with a host and no credentials.
- `host_id` must be the 26-character Crockford base32 ULID the control plane issued: digits and
  `A`-`Z` without `I`, `L`, `O` and `U`.
- `report_interval` must be within `5s` to `300s`; `spool_max_bytes` within 1 MiB and 1 GiB.
- `token_file`, `state_dir`, every log path, every `allowed_roots` entry, `repo_path`,
  `compose_file`, `pty.shell` and `docker.socket_path` must be absolute.
- Every log path must sit inside one of its own `allowed_roots` after cleaning, with any `..`
  element rejected in the path and in the roots alike.
- A log path that already exists must name a regular file: an existing directory, FIFO, socket or
  device is refused, naming `log_sources[<index>].path` and its mode. A path that does not exist
  yet is accepted, so a source may be configured before its file appears.
- Every `docker.image_allowlist` entry must compile as a regular expression; every
  `docker.registry_allowlist` entry must be a bare host with no scheme, path or port.
- Each deployment target must name its `service_kind`, and a `compose` target must name an
  absolute `compose_file`.
- Each service check must name a kind of `tcp`, `http` or `process`, with a port in 1–65535 for a
  `tcp` check and an interval in 0–3600 seconds.
- `pty.max_sessions` must be at least 1 and `pty.idle_timeout` greater than zero.
- A key that is written must state a usable value: writing `report_interval: 0s`,
  `pty.idle_timeout: 0s` or `pty.max_sessions: 0` is refused, so omit the key to take the default.

### The `allowed_roots` guard and `config.sync`

The control plane manages `log_sources`, `deployment_targets` and `service_checks` from the
dashboard and pushes them over a `config.sync` frame. The agent anchors every pushed path to
the paths its local `agent.yaml` grants: a log source's `path` and every one of its
`allowed_roots` entries must lie inside a root the local `log_sources` already grant, and a
deployment target's `repo_path` and `compose_file` must lie inside the `repo_path` or
`compose_file` of one of the local `deployment_targets`. A push may narrow those paths but can
never widen them, so a compromised control plane cannot turn the agent into a file reader, a
`git` runner or a `docker compose` runner for arbitrary paths.

A pushed log source whose path already exists on the host and is not a regular file is refused
the same way: the control plane cannot stat the host's filesystem, so the agent's validation
stats the path, refuses the directory, FIFO, socket or device with a reason naming
`log_sources[<index>].path` and its mode, and reports it in the accepted push's `rejected` array
— which is where the control plane takes the source's `rejection_reason` from. A pushed path
that does not exist yet is admitted, because a source may be configured before its file appears;
the tailer then refuses it at open time until the path is a regular file.

A refused entry does not disrupt the host or the rest of the push. The agent admits the valid
entries, drops the offending ones, replaces the three lists wholesale with the admitted subset,
and persists that subset to `<state_dir>/config.effective.json` so it adopts it on its next
cycle without a restart. Its answer carries the counts it admitted — `log_sources`,
`deployment_targets`, `service_checks` — and, when it refused any, a `rejected` array naming
each refused entry's `list`, `index`, `id` and `reason`; the refusal is logged as a warning
that carries the reasons and never the pushed payload. A push whose every entry is refused is
applied as an empty configuration, exactly as wholesale replacement always has been. A push the
agent refuses whole — a malformed frame, an unknown field or trailing data — is answered with
an `invalid_payload` error and changes nothing. A restart reads `agent.yaml` first and
reconciles the effective file against it, and a corrupt effective file is logged and ignored
rather than stopping the agent.

Everything else — `backend_url`, `host_id`, `token_file`, `report_interval`, `state_dir`,
`spool_max_bytes`, `pty`, `docker` and `synthetic` — is host administrator configuration and can
never be pushed. A new reporting cadence is an edit to `agent.yaml` and a restart of the unit.

### What the agent reports

What leaves the host on each report, so an administrator knows what the control plane sees.

| Family | What it carries |
| --- | --- |
| CPU | Whole-host aggregate: `usage_user`, `usage_system`, `usage_idle`, `usage_iowait`, `usage_steal`, in percent. The alert threshold compares `100 − usage_idle`, which is derived at evaluation and not stored twice |
| Memory | `used_percent`, `used_bytes`, `available_bytes`, `total_bytes`, `cached_bytes` and `swap_used_percent` |
| Disk | One entry per filesystem: `device`, `path`, `fstype`, `used_percent`, `used_bytes`, `free_bytes`, `total_bytes` and `inodes_free`. `tmpfs` is reported but excluded from alert evaluation |
| Network | One entry per interface: `interface`, `recv_bps` and `sent_bps` averaged over the interval, plus the cumulative `recv_errors` and `sent_errors` counters |

Alongside the metrics, each report carries the inventory that service discovery, topology and
uptime are computed from: hostname and FQDN; OS, kernel and architecture; boot time and uptime;
load averages; network interfaces with MAC, IPv4 and IPv6 addresses and up/down state; listening
TCP and UDP sockets with the owning process; established connections with local and remote
address, port, state and process; the process table with pid, ppid, name, user, CPU percent, RSS
bytes, start time and a **command-line hash rather than the raw argv**; systemd unit states, or
`systemd: false` with an empty list where there is no unit manager; the container inventory; and
the configured log sources with their current size and inode.

Each report also carries the host's identity and bookkeeping: `host_id`, the monotonic `sequence`,
`collected_at` from the host clock, the `interval_seconds` the cycle actually used,
`clock_offset_ms`, `schema_version` and `agent_version`.

### The binary's own flags

| Flag | Default | Meaning |
| --- | --- | --- |
| `--config PATH` | `/etc/fleetview/agent.yaml` | The configuration file. The delivered unit passes the same path |
| `--version` | n/a | Print `fleetview-agent <VERSION>` and exit 0 |
| `--log-level LEVEL` | `info` | One of `debug`, `info`, `warn`, `error`. Logs are JSON on stderr, which is where the journal reads them from |

An unknown flag, an unexpected positional argument or an unknown log level exits 2 without
starting anything. A configuration, token or startup failure, a credential the control plane
refused, or a shutdown that outlived its drain exits 1. The process logs its startup steps and
then shuts down on `SIGTERM` or `SIGINT`, stopping new work and giving what is in flight — the
report being sent, a deploy's git command, a terminal's shell — up to ten seconds before exiting.
The unit's `TimeoutStopSec=20s` leaves room for that drain.

### Fixed transport limits

These are compiled into the binary rather than configurable, because changing any of them changes
what the control plane has to tolerate.

| Limit | Value | Effect |
| --- | --- | --- |
| Report and log request timeout | 10 s | How long one HTTPS request may take before it counts as a failed report or a failed log batch |
| Retry backoff | 1 s to 60 s | One second before the first retry, doubling, with ±20 % jitter and a 60 s hard ceiling — the shared policy of the reporter, the log tailer and the control channel |
| Control-channel ping | 20 s | The agent sends a `ping` frame every 20 s |
| Pong timeout | 10 s | A channel whose `pong` does not arrive within 10 s is treated as dead and reconnected |
| WebSocket handshake timeout | 15 s | How long one upgrade attempt may take before the reconnect loop tries again |
| Frame size | 256 KiB | The largest frame either direction accepts |
| Shutdown drain | 10 s | How long `SIGTERM` waits for work in flight before the process exits |

## Running

### The report cycle

1. Collect one snapshot: the four metric families and the inventory above.
2. Stamp `collected_at` from the host clock.
3. Take the next `sequence` and persist it as `<state_dir>/sequence` before the payload is first
   attempted, so a retried or spooled report always carries the same `(host_id, sequence)` the
   control plane keys its duplicate check on.
4. `POST` the report to `/api/v1/agent/reports` with `Authorization: Bearer <token>` and
   `X-Fleetview-Host-Id: <host_id>`, a ten-second budget for the attempt.
5. Derive `clock_offset_ms` from the response, moving a quarter of the way toward the offset the
   response's `Date` header measured each time, and carry it on the next payload. The control
   plane shifts the InfluxDB point timestamp by it, so a drifting host lands on the fleet clock
   and no series acquires a phantom gap.
6. Wait for the next deadline: the configured interval plus or minus up to one second of jitter.
   The schedule is anchored on the cycle deadline rather than on when the work finished, so a slow
   collection cannot stretch the cadence, and a cycle that overran its interval reports at once.

The first report goes out as soon as the agent starts, so a restarted host is not invisible for a
whole interval. Every accepted response is an acknowledgement: `accepted` for a first delivery, and
`duplicate` when the control plane had already ingested that `(host_id, sequence)` — in which case
it skipped only the evaluation and still wrote the samples at their original `collected_at`, so a
retry cannot advance a breach count twice.

### When the control plane is unreachable or slow

| What happens | What the agent does | What the operator sees |
| --- | --- | --- |
| Connection refused, a DNS failure, or any transport error with no response | The report is appended to the spool under its original `(host_id, sequence)`; the next cycle retries it with backoff — 1 s before the first retry, doubling to a 60 s ceiling, ±20 % jitter | `reporter: the control plane could not be reached and the report was spooled` at warn level in the journal, with the sequence, the attempt count, the transport cause and the next backoff; `<state_dir>/spool/spool.ndjson` grows; the control plane marks the host `degraded` and then `down` |
| No response inside the 10 s request budget | The same spool path: a slow response and a refused connection are the same failure to a report | As above |
| A `202` that carries an `error` field, or that does not acknowledge the report | Retried once immediately; if that attempt also fails, the payload is spooled | `reporter: the report was only partially accepted and was spooled for a later attempt` at warn level, then the spool lines above |
| Any `5xx`, including a storage outage | Spooled — a failed write never discards a report, and the samples arrive on the retry at their original `collected_at` | `reporter: the control plane failed to accept the report and it was spooled` at warn level, with the status and the control plane's error code; the control plane answers `503` so the agent knows to spool |
| A `4xx` other than `401`, or an unexpected `3xx` | Dropped: not spooled and not retried, because an unchanged body cannot succeed | `reporter: the report was rejected and dropped; it will not be retried` at warn level, with the status and the control plane's error code and message, and `retry_after` for a `429` |
| A `401` — the token was refused | Dropped and never spooled, since a bad token would otherwise fill the 64 MB spool with data that can never be sent; the report loop logs the refusal on every cycle | `reporter: the agent token was rejected; rotate it in the dashboard` at error level, with the host id and the control plane's error code. The same refusal on the next control-channel handshake ends the process, and the host shows `auth_failed` — see the troubleshooting table |

The log tailer takes the same retry shape for its batches: a transport error, a 429 or a 5xx keeps
the batch in the source's ring and backs off, a 401 or 403 is logged once and the agent keeps
running, and any other 4xx is a permanent rejection, so the batch is dropped and its line count is
reported with the next accepted batch rather than retried for ever.

A source the tailer will not follow at all is reported rather than retried silently: a path the
`allowed_roots` guard rejects writes one error record at the transition —
`tailer: log source is refused by the allowed_roots guard; nothing is read from it` — and a path
that is not a regular file writes `tailer: log source is not followable; nothing is read from
it`. The transition also writes a debug record carrying the path and the cause — plus the
file's mode when the refusal was a non-regular file — and every poll until the source opens adds
a debug record carrying the source id only, so the journal at its default level carries the
source id and never the host path.

### Spool recovery

Spooled reports replay oldest first, in sequence order, at a bounded rate: up to four spooled
reports per report cycle, which is eight requests a minute against the control plane's per-host
ingest limit, so recovery cannot itself overload a control plane that has just come back. When the
spool reaches `spool_max_bytes` the oldest report is dropped first; the dropped count is kept in
`<state_dir>/spool/spool_dropped` and carried as `spool_dropped` on the next accepted report, so
the gap shows in the dashboard rather than silently. Duplicate suppression on the control plane
means a re-sent report cannot double-count a breach.

### The two channels are independent

If only the control channel is down, metrics and log batches keep flowing over HTTPS and only the
operator actions — the terminal, container operations, deploys — are unavailable. If only ingest
is down, those actions keep working and the reports spool. Say which one is broken before
suspecting the other: `agent channel connected` absent from the journal is the first case,
`reporter: the control plane could not be reached and the report was spooled` the second. The
control-plane playbook for both is in [docs/operations.md](operations.md).

### Control channel close codes

A close with code 1008 — or an upgrade answered 401 or 403 — means the credential was refused, so
the agent stops retrying and exits rather than reconnecting in a storm; a 1011 protocol fault is
retried once and then logged loudly; any other close reconnects with backoff for as long as the
process lives. The codes themselves are defined in [docs/api.md](api.md), under "Agent endpoints
and the control channel".

### The interactive shell's limits

The shell runs as the agent's own user, which is the privilege the host administrator granted —
nothing more is granted by the terminal. `pty.max_sessions` bounds how many sessions the host
allows at once and `pty.idle_timeout` closes a session that has gone quiet; a session also ends at
the control plane's hard maximum, which [docs/api.md](api.md) states. On close the agent sends
`SIGHUP` to the process group, and a session that stops receiving frames altogether is reaped
after 30 seconds without them, so a browser that vanishes cannot leave a shell behind. No
keystroke is ever logged: the audit row records the session — who, which host, how long — and not
its content.

## Hosts without systemd

The acceptance stack runs three simulated hosts that are containers, not systemd machines
(`deploy/simhost/Dockerfile`, `deploy/simhost/agent.yaml`). They run the real agent binary
installed by the same `install.sh`, with `--no-unit` because `tini` supervises the process in
systemd's place. Three things change:

1. **Unit inventory is empty.** The agent reports `systemd: false` with an empty unit list, because
   there is no unit manager to ask.
2. **Service discovery works from process and listening-port signatures.** `nginx` and
   `redis-server` are still found, listed with the signature that identified them and the ports
   they listen on, and their configured `service_checks` still decide the health state.
3. **A `systemd` deployment target is refused.** The request fails with the code
   `systemd_unavailable` before any git work is done, since `systemctl` cannot be trusted on a host
   with no booted systemd. Such a host uses the `compose` path instead, which runs `docker compose
   -f <compose_file> up -d --no-deps <service_name>` against the daemon its socket names.

The systemd code paths — the unit inventory and the `systemctl restart` a deploy performs — are
covered by the agent's Go unit tests against recorded `systemctl show` fixtures rather than by the
composed stack. [docs/acceptance.md](acceptance.md) states that boundary and the reproduction
steps for the simulated hosts.

## Upgrading

An upgrade is an explicit administrator action. There is no auto-update: the binary on a host
changes only when someone runs the upgrade, and the control plane has no way to push one.

```
$ tar -xzf fleetview-agent_1.0.1_linux_amd64.tar.gz
$ sudo ./install.sh --binary ./fleetview-agent --upgrade
```

`--upgrade` replaces `/usr/local/bin/fleetview-agent` and the unit file and restarts the unit.
`/etc/fleetview/agent.yaml`, the token file and the state directory are left exactly as they are,
so the host keeps its identity, its spool of undelivered reports, its log tailer positions and the
configuration the dashboard last pushed. It cannot be combined with `--config` or the
configuration flags: to change the configuration as well, edit `/etc/fleetview/agent.yaml` and
re-run `install.sh` without `--upgrade`.

`fleetview-agent --version` reports the new build after the upgrade, and the host row's
`agent_version` updates within one report interval, so the dashboard shows which hosts are on
which build.

## Uninstalling

`deploy/agent/uninstall.sh` stops and then disables the unit, removes the unit file, reloads
systemd, clears any failed state the unit left and removes the binary. Every removal tolerates the
thing already being absent, so a second run, or a run on a partly removed host, exits 0. The
script is prompts-free and exits 2 on an option it refuses, 1 on a host condition it cannot meet
(not root, no running systemd).

```
$ sudo ./uninstall.sh              # stop, disable, remove the unit and the binary
$ sudo ./uninstall.sh --purge      # ... and the configuration, token, state and account
$ ./uninstall.sh --no-systemd      # host without systemd: the installed files alone
```

| Option | Effect |
| --- | --- |
| `--purge` | Also remove `/etc/fleetview`, including the agent token, the state directory and the `fleetview` user and group. Without it those stay in place, which is what a reinstall or an upgrade picks up again |
| `--no-systemd` | Do not touch systemd at all: no `systemctl` call is made and the unit file is left where it is, so the installed files alone are removed. Use it on a host that does not run systemd, such as the container image where `tini` supervises the agent |
| `--state-dir PATH` | The state directory `--purge` removes (default `/var/lib/fleetview`). Pass the value `install.sh` was given if it was not the default |
| `-h`, `--help` | Print the usage block and exit |

`DESTDIR=<dir>` tears down a staged tree instead of the host: the unit and binary are removed under
`<dir>`, `systemctl` is not called and no user or group is deleted.

Without `--purge`, `/var/lib/fleetview` is left as it was, which is deliberate: it can hold reports
that never reached the control plane. `--purge` is not reversible — the token is deleted, so the
host has to be enrolled again with a new host record and a new one-time token to come back.

**Removing the agent does not remove the host record.** The record stays in the dashboard, goes
stale, and is shown down within three report intervals; the token stays valid in the control plane
until it is revoked there. Delete the host record (`DELETE /api/v1/hosts/{id}`) to revoke its
token and its configuration, which is the action that ends the host's access.

## Troubleshooting

Start with the journal. The agent logs structured JSON to stderr, so every diagnostic line an
operator needs is in `journalctl` and the message names the field, the path or the mode at fault —
never a token's value.

```
$ journalctl -u fleetview-agent -n 100 --no-pager
$ journalctl -u fleetview-agent -f
```

To see the detail behind a refusal, raise the level. It is a flag on the binary rather than a key
in `agent.yaml`, so set it in a drop-in:

```
$ sudo systemctl edit fleetview-agent
# [Service]
# ExecStart=
# ExecStart=/usr/local/bin/fleetview-agent --config /etc/fleetview/agent.yaml --log-level debug
$ sudo systemctl restart fleetview-agent
```

### Symptom, cause, confirmation, fix

| Symptom | Likely cause | How to confirm | Fix |
| --- | --- | --- | --- |
| The host stays `pending` and never appears `up` | The agent is not running, `backend_url` is wrong, or egress to the control plane is blocked | `systemctl status fleetview-agent`; `journalctl -u fleetview-agent -n 50 --no-pager`; from the host `curl -sS -o /dev/null -w '%{http_code}\n' <backend_url>/healthz`, which answers 200 when the backend is ready | Correct `backend_url` in `/etc/fleetview/agent.yaml` or open the egress path, then `sudo systemctl restart fleetview-agent`. On a host installed with `--no-unit`, read the supervising process's own log instead |
| The host shows `auth_failed` | Five refused token presentations in a row revoked the token; or the token file was edited, or `host_id` is another host's | `GET /api/v1/hosts` shows `status: auth_failed`; the journal carries `the control plane refused this host's credentials; stopping` and the 401s before it; `host_id` in `/etc/fleetview/agent.yaml` matches the host's ULID | Rotate the token in the dashboard (`POST /api/v1/hosts/{id}/token`), write the new value into `/etc/fleetview/agent.token` at mode 0600 owned by `fleetview`, then `sudo systemctl reset-failed fleetview-agent && sudo systemctl start fleetview-agent`: the agent will already have exited 1 on the refusal and its crash loop has normally reached the start limit, which a plain `systemctl restart` cannot pass until the minute has elapsed |
| The agent exits at start and the journal names a configuration key | An unknown or malformed key: the decoder is closed, so a typo, a stale key, a bare integer where a duration string belongs, a relative path or a `..` element stops it | `journalctl -u fleetview-agent -n 20 --no-pager` shows a line wrapping `invalid agent configuration` and naming the key, with the index for a list entry such as `docker.registry_allowlist[0]`. Reproduce it in the foreground with `sudo -u fleetview /usr/local/bin/fleetview-agent --config /etc/fleetview/agent.yaml` | Correct the named key in `/etc/fleetview/agent.yaml`, then `sudo systemctl reset-failed fleetview-agent && sudo systemctl start fleetview-agent`, because the crash loop on the bad key has normally reached the start limit by then. `deploy/agent/agent.yaml.example` is the reference for every key and default |
| Exit status 2 and no agent log | A flag the binary does not accept, an unexpected positional argument, or an unknown `--log-level` | `fleetview-agent --help` prints the flags; run the command you used by hand | Use `--config PATH`, `--log-level debug\|info\|warn\|error` or `--version`. A drop-in that restates `ExecStart` needs the `ExecStart=` reset line shown above |
| `the agent token could not be read`, and the agent exits 1 | The token file is missing; not readable by the `fleetview` user; not a regular file; empty; larger than 4096 bytes; or carries any group or other permission bit — a file at e.g. 0644 is refused with `the token file has mode 0644 and is readable beyond its owner; write it at mode 0600` | `sudo ls -l /etc/fleetview/agent.token` shows the owner and the mode; `sudo -u fleetview cat /etc/fleetview/agent.token >/dev/null` shows whether the agent's user can read it; `journalctl -u fleetview-agent -n 20 --no-pager` carries the exact refusal, which names the path or the mode and never the value | Rewrite the file at mode 0600 owned by `fleetview`: `sudo install -m 0600 -o fleetview -g fleetview /dev/null /etc/fleetview/agent.token`, write the token into it, then `sudo systemctl reset-failed fleetview-agent && sudo systemctl start fleetview-agent` |
| Container surfaces say `runtime unavailable` | The Docker socket is unreachable, the daemon is not running, or the `fleetview` user is not in the `docker` group | `sudo -u fleetview docker ps` — a permission error means group membership, a connect error means the daemon or `docker.socket_path`; `journalctl -u fleetview-agent` names a socket that could not be reached | `sudo usermod -aG docker fleetview` when the group exists, correct `docker.socket_path` if the socket is elsewhere, then `sudo systemctl restart fleetview-agent` |
| A deployment fails with `systemd_unavailable` | The host has no booted systemd and the target is configured `service_kind: systemd` | `systemctl is-system-running` reports `offline`, or `systemctl` is absent; the deployment record carries the code | Configure the target as `service_kind: compose` with `compose_file` and `service_name` where the host has a compose project, or run the deployment on a systemd host |
| A deployment fails with `repo_path_unavailable` | The target's configured `repo_path` is not a directory on this host: the checkout is missing, the filesystem holding it is not mounted, the path names a file, or a symlink on it leads nowhere | `sudo -u fleetview test -d <repo_path> && echo ok`; `sudo -u fleetview stat -c '%F' <repo_path>` names a file where a directory belongs; the deployment record carries the code, and `journalctl -u fleetview-agent` carries the `stream failed` record naming the path and the reason the check gave | Create the checkout at that path, mount the filesystem that holds it, or correct the target's `repo_path` in the dashboard and let the push reach the host. The refusal came before any git work, so the checkout was left as it was |
| Logs do not appear in the dashboard | The path is outside the source's `allowed_roots`, the path names something that is not a regular file — a directory is the usual one — the file is unreadable by the `fleetview` user, or the source is disabled | `sudo -u fleetview test -r <path> && echo readable`; `sudo -u fleetview stat -c '%F %a' <path>` shows a directory, FIFO or device where a regular file belongs, and the source's `last_seen_size` reads `0` for it once a report lands if the host admitted the source before that path became a directory (it stays `null` for a source the host refused at admission, which never enters the applied list); `journalctl -u fleetview-agent` carries `tailer: log source is not readable; retrying` with the source id for a path it cannot open, `tailer: log source is not followable; nothing is read from it` at error level for a path that is not a regular file, with the path and its mode on the `--log-level debug` record, and `tailer: log source is refused by the allowed_roots guard; nothing is read from it` for a path outside its roots; a source pushed from the dashboard that the host refused carries the agent's reason on `rejection_reason`; check the source's `enabled` flag and its `allowed_roots` in `/etc/fleetview/agent.yaml` | Point the source at the log file itself: a path that is a directory, FIFO, socket or device is refused rather than followed. Then grant read access and directory traversal — usually by adding `fleetview` to the `adm` group — and correct `allowed_roots` in `agent.yaml`, which a dashboard push can narrow but never widen. Restart the unit after editing `agent.yaml` |
| The state directory keeps growing | The spool is filling because the control plane is unreachable or refusing writes | `du -sh /var/lib/fleetview` and `wc -l /var/lib/fleetview/spool/spool.ndjson`; the journal carries `reporter: the control plane could not be reached and the report was spooled`, or the `5xx` spool record when the control plane answers with an error | Restore reachability to `backend_url`. The spool cannot grow past `spool_max_bytes` — the oldest report is dropped at the cap and the count is carried as `spool_dropped` — so deleting it by hand only destroys the reports it holds, including the samples for windows the control plane has not stored |
| The dashboard shows a clock-skew warning on a host | The host clock differs from the control plane's by more than 60 seconds, derived at read time from the row's `clock_offset_ms` | Compare `date -u` on the host with the `Date` header from `curl -sSI <backend_url>/healthz` | Correct the host's time synchronisation (`timedatectl status` or `chronyc tracking`). A skewed clock never creates a false gap or a false alert window, because liveness and alert evaluation use the control plane's receipt time |
| Resident memory stays above the 50 MB target | The Go runtime is working above `GOMEMLIMIT`, typically after a burst on a busy log source or a long terminal session | `systemctl show fleetview-agent -p MemoryCurrent` | The ceiling is the `GOMEMLIMIT=48MiB` the unit sets. Look for what grew — a `log_sources` list or a `pty.max_sessions` larger than the host needs — and shrink that. Raising the limit is a deliberate decision about the host, not a fix |
| Reports stop arriving while the host is otherwise up | Ingest is failing while the control channel works: a storage outage on the control plane, or a blocked request path | The journal carries `reporter: the control plane failed to accept the report and it was spooled`, or the unreachable spool record when no response arrives at all; `curl -sS <backend_url>/healthz` reports the store's state | Work the control-plane playbook in [docs/operations.md](operations.md). The agent spools and recovers on its own once ingest answers again, and the `spool_dropped` count on the next accepted report says whether anything was lost |
| A deploy or rollback failed | The `fleetview` user cannot write the checkout, the host's git cannot authenticate to the remote, the branch cannot be reset, or the restart failed | The deployment record holds the step and its output; `journalctl -u fleetview-agent` shows the git or restart lines | Fix the host-side cause with the host's own git credentials and file permissions. A failed restart marks the deployment failed and keeps the previous commit as the rollback target. The playbook is in [docs/operations.md](operations.md) |
| A host is shown `down` | No report has arrived for three of the host's report intervals — 90 seconds at the default cadence — measured from the control plane's receipt time | `GET /api/v1/hosts` shows `last_report_at` and its age; `systemctl status fleetview-agent` and the journal show whether the agent is alive | Wake the agent or restore its path to `backend_url`. The outage is already recorded: the status interval and the incident timeline carry it from the moment the status changed |

### An operator action was refused

Refusals carry a stable code that the dashboard shows. The host-side ones an administrator may
meet:

| Code | Meaning |
| --- | --- |
| `invalid_reference` | An image reference did not pass the reference pattern, named a registry that is not on `docker.registry_allowlist`, or matched no entry of `docker.image_allowlist` |
| `unknown_container` | The container id is not in this host's filtered inventory |
| `unknown_source` | The log source id is not one this host was configured with |
| `path_not_allowed` | The path is outside the `allowed_roots` of every configured log source |
| `runtime_unavailable` | The Docker daemon socket could not be reached; the container surfaces report this for the host |
| `daemon_error` | The daemon itself refused the operation; its message travels with the code |
| `systemd_unavailable` | A `systemd` deployment target on a host with no booted systemd; use a `compose` target |
| `repo_path_unavailable` | A deployment target's `repo_path` is not a directory on this host — missing, unreachable, or a file; the agent's journal carries the path and the reason |
| `deploy_failed` | The git or restart step of a deployment failed; the deployment record carries the output |
| `pty_limit` | The host already holds `pty.max_sessions` sessions |
| `pty_unavailable` | The shell in `pty.shell` could not be spawned, or the terminal could not be created |
| `invalid_payload`, `malformed_frame` | The request did not match the frame's contract; the control plane's own validation should have caught it first |
| `timeout`, `cancelled`, `internal` | The host or the request could not proceed now; the deployment or action record says which step |

A refused pull is almost always the registry allowlist: `docker.registry_allowlist` defaults to
`docker.io` alone, and each entry must be a bare host with no scheme, path or port. Widen it in
`/etc/fleetview/agent.yaml` only for a registry this host is meant to pull from, then restart the
unit.

### Where the agent keeps its state

| Path | Holds |
| --- | --- |
| `<state_dir>/sequence` | The last report sequence number stamped, in decimal, written before the payload that carries it is first attempted |
| `<state_dir>/spool/spool.ndjson` | Undelivered reports, one JSON report per line, in the order they were produced. A torn trailing line left by a killed process is repaired on open, losing at most one report |
| `<state_dir>/spool/spool_dropped` | Reports dropped at the spool cap, not yet carried by an accepted report |
| `<state_dir>/positions.json` | The per-path log read positions. Deleting it makes the tailer re-read its sources from the beginning, which duplicates lines in the store |
| `<state_dir>/config.effective.json` | The configuration the control plane last pushed through `config.sync` |

Deleting the state directory is safe in that the agent recreates it on start, but it discards the
undelivered spool and the log positions, so a host that was offline for hours loses what it
buffered and re-ships what it had already shipped.

## Reference

### Files and paths

| Path | Purpose |
| --- | --- |
| `/usr/local/bin/fleetview-agent` | The agent binary, mode 0755 |
| `/etc/fleetview/agent.yaml` | The configuration an administrator edits; read once at startup |
| `/etc/fleetview/agent.token` | The per-host agent token, mode 0600, written by the administrator and by nothing else |
| `/var/lib/fleetview` | The state directory: the spool, the sequence counter, `positions.json` and `config.effective.json` |
| `/etc/systemd/system/fleetview-agent.service` | The unit that supervises the process |

### What the agent never does

- **Open an inbound port.** Both channels are outbound (`agent/internal/reporter/client.go` for
  HTTPS ingest, `agent/internal/channel/client.go` for the control channel); nothing the control
  plane does opens a connection to the host.
- **Run an arbitrary command.** Every external action is an argv array built from configuration,
  never a shell string: the deploy runner runs git verbs and one configured restart
  (`agent/internal/channel/deploy.go`), and the terminal's input goes only into a PTY's stdin
  (`agent/internal/channel/pty.go`).
- **Transfer files.** There is no upload, download or file-browse path.
- **Create, exec into or remove a container.** The Docker surface is seven daemon calls, compiled
  in (`agent/internal/docker/allowlist.go`); `exec`, `create`, `attach`, `copy` and `remove` have
  no code path.
- **Log a keystroke.** The audit row records the terminal session — actor, host, duration — and
  not its content.
- **Update itself.** There is no auto-update; the binary changes only when an administrator runs
  `install.sh --upgrade` (`deploy/agent/install.sh`).
- **Run anywhere but Linux.** Windows, macOS and BSD are out of scope.
- **Write to PostgreSQL or InfluxDB.** It holds no store credential: reports and log batches go to
  the control plane's HTTP API and nowhere else.
- **Read a path the host did not grant.** A `config.sync` push can only narrow the log roots the
  local configuration granted, never widen or add one (`agent/internal/config/config.go`).
