# Fleetview host agent

`fleetview-agent` is one static Go binary that runs on every host Fleetview monitors. It
collects the host's metrics and inventory, ships them to the control plane over HTTPS, tails
the log files the host administrator has allowed, answers the operator's container, terminal
and deployment requests over a single outbound control channel, and never listens on a port.
This document covers preparing a host (`## Host requirements`), installing the agent
(`## Installing`), the configuration file and every key in it (`## Configuring`), upgrading
(`## Upgrading`), removing it (`## Uninstalling`), what changes on a host without systemd
(`## Hosts without systemd`) and what to do when it misbehaves (`## Troubleshooting`).

The agent's place in the system (the trust boundary it sits on, the traffic it initiates, and
what the control plane can and cannot reach through it) is in
[docs/architecture.md](architecture.md). The control plane's runbook, including what to do
when a host stops reporting or its token needs re-issuing, is in
[docs/operations.md](operations.md). The endpoints and control-channel frames the agent speaks
are in [docs/api.md](api.md), and the acceptance checks that exercise a running agent are in
[docs/acceptance.md](acceptance.md).

## Host requirements

| Requirement | Why the agent needs it |
| --- | --- |
| Linux with systemd as PID 1 | The delivered unit `deploy/agent/fleetview-agent.service` supervises the process: `Restart=always`, `RestartSec=5`, `TimeoutStopSec=15`. A host without systemd runs the binary under whatever supervises it instead, and loses unit inventory, `systemctl restart` deploys and the unit-based lifecycle; see `## Hosts without systemd` |
| Nothing else from the base system | The binary is built with `CGO_ENABLED=0`, so it has no libc, no shared-library and no package dependency. It runs as the unprivileged `fleetview` user the installer creates |
| The Docker daemon socket, and `docker` group membership | Container inventory, the allowlisted lifecycle actions and image pulls go through `docker.socket_path` (default `/var/run/docker.sock`). `install.sh` adds `fleetview` to the `docker` group when that group exists on the host |
| Read access to the configured log paths | The tailer opens each `log_sources[].path` and follows it. The `fleetview` user must be able to read the file and traverse every directory above it |
| `git` for any deployment target | A deploy runs `git fetch` and a fast-forward checkout, then restarts what the target serves. Without a deployment target the agent needs no git |
| Outbound reachability to `backend_url` | The agent initiates every connection: `POST /api/v1/agent/reports`, `POST /api/v1/agent/logs` and the WebSocket upgrade of `/api/v1/agent/channel`. No inbound port is opened and no firewall rule on the host is required |
| A writable state directory | The report spool, the log tailer positions and the persisted effective configuration live in `state_dir` (default `/var/lib/fleetview`), which `install.sh` creates owned by `fleetview` at mode 0750 |

## Building the release artefacts

`make agent` cross-compiles the binary and assembles the release tarball:

```
$ make agent
```

It produces two files under `dist/`:

| Path | Contents |
| --- | --- |
| `dist/fleetview-agent` | The static binary for `linux/amd64`, built with `-trimpath -ldflags "-s -w -X main.version=$(VERSION)"`, so `--version` reports the build it came from |
| `dist/fleetview-agent_<VERSION>_linux_amd64.tar.gz` | The binary plus `fleetview-agent.service`, `agent.yaml.example` and `install.sh`, which is everything one host needs, flat in the archive |

`VERSION` comes from `git describe --tags --always --dirty`, or `dev` when the checkout has no
tag. The version is reported in the agent's hello frame and in every report, so the dashboard
shows which build each host runs.

## Installing

### The sequence for a fresh host

The agent exits when it cannot read its token file, so install without starting the unit, write
the token, then start it:

```
$ tar -xzf fleetview-agent_1.2.0_linux_amd64.tar.gz
$ sudo ./install.sh --binary ./fleetview-agent --no-start \
      --backend-url https://fleetview.example.com \
      --host-id 01ARZ3NDEKTSV4RRFFQ69G5FAV
$ sudo sh -c 'umask 077; printf "%s\n" "<one-time token>" > /etc/fleetview/agent.token'
$ sudo chown fleetview:fleetview /etc/fleetview/agent.token
$ sudo systemctl start fleetview-agent
$ systemctl status fleetview-agent
```

`host_id` is the host's ULID as the control plane issued it, and the one-time token is the value
the dashboard showed once when the host was created. A shell command carries the token into the
shell history, so read it with `read -rs TOKEN` and write it from a variable if that matters on
the host. The agent trims surrounding whitespace and treats an empty file as an error rather
than as an empty credential.

An install that ends at the last line of `install.sh` (without `--no-start`, `--no-unit` or
`DESTDIR`) has already reloaded systemd, enabled the unit and started it. On a host whose
token file is not written yet that unit fails and restarts every five seconds until the token
is in place; the log line to look for is `the agent token could not be read`. The installer
watches the unit for five seconds after starting it: while the token file is still absent it
reports that state as a warning and exits 0, and once the token file exists a unit that did
not come up is a failure that names `journalctl -u fleetview-agent -n 20`.

### Installer options

`deploy/agent/install.sh` is prompts-free and idempotent: re-running the same command leaves the
same state. `install.sh --help` prints the same list.

| Option | Effect |
| --- | --- |
| `--binary PATH` | The agent binary to install. Defaults to `./fleetview-agent` when it exists in the current directory, otherwise the `fleetview-agent` beside the script, which is where the release tarball keeps it |
| `--config PATH` | Install `PATH` verbatim as `/etc/fleetview/agent.yaml`. The agent validates it at startup. Cannot be combined with the configuration flags. `--config-file PATH` is a synonym |
| `--backend-url URL` | `backend_url`: absolute `http://` or `https://` URL of the control plane. Required without `--config` |
| `--host-id ID` | `host_id`: the host's ULID, 26 characters of `0-9` and `A-Z` without `I`, `L`, `O` and `U` — the form the `hosts` table enforces. Required without `--config` |
| `--token-file PATH` | `token_file` (default `/etc/fleetview/agent.token`) |
| `--state-dir PATH` | `state_dir` (default `/var/lib/fleetview`). The directory is created, owned by `fleetview`, mode 0750 |
| `--report-interval D` | `report_interval` as a Go duration between `5s` and `300s` (default `30s`). The range the agent enforces is checked here, so a value it would refuse at startup is refused before anything is written |
| `--spool-max-bytes N` | `spool_max_bytes` between `1048576` (1 MiB) and `1073741824` (1 GiB) (default `67108864`, 64 MiB) |
| `--docker-socket PATH` | `docker.socket_path` (default `/var/run/docker.sock`) |
| `--registry-allowlist CSV` | `docker.registry_allowlist` as bare registry hosts (default `docker.io`). No scheme, no path, no port |
| `--image-allowlist CSV` | `docker.image_allowlist` as regular expressions (default empty: any reference an allowed registry serves). A regex containing a comma has to be added to `agent.yaml` by hand |
| `--container-label-filter KV` | `docker.container_label_filter` as comma-separated `key=value` pairs, for example `fleetview.host=web-1` (default empty: the whole Docker daemon) |
| `--shell PATH` | `pty.shell` (default `/bin/sh`) |
| `--idle-timeout D` | `pty.idle_timeout` as a Go duration (default `15m`) |
| `--max-sessions N` | `pty.max_sessions` (default `2`) |
| `--no-unit` | Do not install the systemd unit. An already installed unit is left untouched. `--no-systemd` is a synonym |
| `--no-start` | Install the unit but do not reload systemd, enable it or start it |
| `--upgrade` | Replace the binary and unit and restart the unit, keeping configuration, token and state; see `## Upgrading` |
| `-h`, `--help` | Print the usage block and exit |

Exit status is 0 when the agent is installed, 1 when a precondition of this host is not met
(not root, no systemd to install the unit with, the unit file missing from the tarball,
`--upgrade` with nothing installed yet, a unit that did not come up) and 2 when an option or a
value for one is refused.

`DESTDIR=<dir>` is an environment variable rather than a flag: it stages every written path
under `<dir>`, creates no user or group, applies no ownership and never calls `systemctl`. It
must be an absolute path. Values inside the rendered configuration keep the paths belonging to
the target system, so a staged `state_dir` is still `/var/lib/fleetview`.

A configuration key whose flag was not given is left out of the rendered file, so the agent's
own default applies. Every value is validated before it is written: paths must be absolute, no
value may be empty or contain a newline, and a duration or session cap of zero is refused
outright rather than written, because the agent refuses a zero there and takes its default only
when the key is absent. `log_sources`, `deployment_targets`, `service_checks` and the
`synthetic` block have no install flag: add them to `/etc/fleetview/agent.yaml` by hand, or
manage the three lists from the dashboard once the agent is running.

### What the installer writes

| Path | Owner | Mode | Notes |
| --- | --- | --- | --- |
| `/usr/local/bin/fleetview-agent` | root | 0755 | The binary. Replaced in place on an upgrade |
| `/etc/fleetview` | root:fleetview | 0750 | Readable by the agent's user, writable only by root |
| `/etc/fleetview/agent.yaml` | root:fleetview | 0640 | From `--config` verbatim, or rendered from the flags |
| `/var/lib/fleetview` | fleetview | 0750 | The state directory named by `--state-dir` |
| `/etc/systemd/system/fleetview-agent.service` | root | 0644 | Omitted when `--no-unit` is passed |
| The `fleetview` system group and user | n/a | n/a | Created when absent, and added to the `docker` group when that group exists |

The agent token is the one file the installer never touches: `install.sh` neither reads, writes
nor prints it, and the file is created by the host administrator at mode 0600 as shown above.

### The systemd unit

The unit the installer writes is `deploy/agent/fleetview-agent.service`, and it carries more
than the command line. As delivered it sets:

| Setting | Value | Why |
| --- | --- | --- |
| `Type`, `User`, `Group` | `simple`, `fleetview`, `fleetview` | The agent runs unprivileged; the only host authority it has is what the administrator granted that user |
| `ExecStart` | `/usr/local/bin/fleetview-agent --config /etc/fleetview/agent.yaml` | The binary path and the rendered configuration |
| `Restart`, `RestartSec` | `always`, `5` | The agent never exits on a transient failure, so a non-zero exit is a real startup failure the journal shows and systemd retries |
| `TimeoutStopSec` | `15` | `SIGTERM` first, then `SIGKILL` of the control group 15 seconds later, which leaves headroom for the agent's own ten-second drain and for a terminal shell still open |
| `Environment=GOMEMLIMIT=48MiB` | 48 MiB soft limit | Keeps the Go garbage collector working ahead of the 50 MB resident-set target rather than being capped hard |
| `MemoryHigh`, `MemoryMax`, `MemorySwapMax` | `96M`, `128M`, `0` | Throttle first, then a hard ceiling a runaway allocation cannot cross, and no swap for a leak to hide in |
| `TasksMax`, `LimitNOFILE` | `512`, `4096` | Room for the bounded goroutine set, the two PTY shells and their children, and one open file per log source |
| Hardening | `NoNewPrivileges`, empty `CapabilityBoundingSet` and `AmbientCapabilities`, `ProtectSystem=full`, `ProtectKernelTunables`, `ProtectKernelModules`, `ProtectControlGroups`, `RestrictSUIDSGID`, `LockPersonality`, `RestrictRealtime` | `/usr`, `/boot` and `/etc` are read-only to the service, so a shell opened in the browser cannot rewrite the binary, `agent.yaml` or the token file; the state directory, `repo_path` and the log paths stay writable |

`ProtectHome`, `PrivateTmp`, `PrivateDevices` and a syscall whitelist are deliberately left out:
the terminal is a login shell that must see the host's own `/home`, `/tmp` and `/dev/pts`, and
it has to be able to start ordinary tools. The unit's own comments record each of those
decisions.

The unit is validated in CI with the command its header names:

```
$ systemd-analyze verify deploy/agent/fleetview-agent.service
```

`verify` resolves every path the unit names, so `ExecStart` has to exist first:
`.github/workflows/ci.yml` runs `make agent` and installs the binary at
`/usr/local/bin/fleetview-agent` (mode 0755, the mode `install.sh` writes) before running the
check. The configuration file and the `fleetview` account need not exist for the unit to parse.

## Configuring

### Where the configuration lives

The agent reads one YAML file, `/etc/fleetview/agent.yaml` by default, once at startup. The
decoder is strict: every key must be one this agent version declares, so a typo or a stale key
stops the agent with a clear error instead of leaving a setting silently unapplied, and every
path must be absolute. `deploy/agent/agent.yaml.example` documents the same keys and defaults
and is installed into the release tarball as `agent.yaml.example`.

The validated result is immutable for the process's life. The one mutation path is a
`config.sync` frame pushed by the control plane; it never mutates the receiver, returning a new
configuration that the agent adopts on its next cycle and persists to
`<state_dir>/config.effective.json`.

### Scalar keys

| Key | Default | Validation |
| --- | --- | --- |
| `backend_url` | none, required | Absolute `http://` or `https://` URL with a host and no credentials in it |
| `host_id` | none, required | The host's ULID, issued once by the control plane |
| `token_file` | `/etc/fleetview/agent.token` | Absolute path of the token file. The agent only opens it; `install.sh` never does |
| `report_interval` | `30s` | Go duration string, 5s to 300s. A bare integer is refused, since it would be read as nanoseconds; so is `0s`. Each cycle carries up to one second of jitter so a fleet does not arrive in bursts |
| `state_dir` | `/var/lib/fleetview` | Absolute path writable by the `fleetview` user |
| `spool_max_bytes` | `67108864` (64 MiB) | 1048576 (1 MiB) to 1073741824 (1 GiB). The ceiling on the on-disk report spool |

### `log_sources`

The log files the tailer may follow. Each entry carries:

| Field | Meaning |
| --- | --- |
| `id` | The `log_sources.id` the control plane issued for the source, in decimal, written as a string (`"1"`, `"42"`). The agent tags every shipped line with it, which is how the control plane attributes lines to the source. Unique in the file |
| `path` | Absolute path of the file to follow. It must sit inside one of this source's `allowed_roots` and must not contain a `..` element |
| `allowed_roots` | Absolute directories this source may read from |

`allowed_roots` is the host's grant. A `config.sync` push may narrow what the host reads inside
a root but can never widen or add one, so a host that lists no log source grants nothing and
refuses every pushed source. An empty root list admits nothing; symlinks are resolved before
containment is tested, so a link inside a root that points outside it is refused rather than
followed.

### `deployment_targets`

The git checkouts the dashboard may deploy and roll back, and how each one restarts what it
serves. These fields are the only source of the argv the deploy runner builds, so a request from
the control plane can never supply one.

| Field | Meaning |
| --- | --- |
| `id` | Identifier used by the API and in deployment records. Unique in the file |
| `repo_path` | Absolute path of the git checkout on this host |
| `remote` | Git remote to fetch from, usually `origin` |
| `branch` | Branch to deploy |
| `service_kind` | `systemd` (restarts a unit with `systemctl restart`) or `compose` (restarts a compose service with `docker compose up -d --no-deps`) |
| `service_name` | The systemd unit, or the compose service, to restart |
| `compose_file` | Absolute path of the compose file. Required for, and only validated on, a `compose` target |

### `service_checks`

Health checks the host administrator adds on top of automatic service discovery.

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

Each terminal session opened from the dashboard is a login shell running as the `fleetview`
user, with no keystroke logging.

| Key | Default | Validation |
| --- | --- | --- |
| `pty.shell` | `/bin/sh` | Absolute path of the shell a session spawns |
| `pty.idle_timeout` | `15m` | Go duration greater than zero; `0s` is refused. An idle session is closed after it |
| `pty.max_sessions` | `2` | At least 1; `0` is refused. The number of concurrent sessions this host allows |

The control plane separately caps a session at eight hours, whatever the idle timeout.

### `docker`

| Key | Default | Validation |
| --- | --- | --- |
| `docker.socket_path` | `/var/run/docker.sock` | Absolute path of the daemon socket |
| `docker.registry_allowlist` | `["docker.io"]` | Bare registry hosts with no scheme, no path and no port. The image-reference pattern admits `:` only as the tag separator, so a port-bearing entry is refused at startup, naming `docker.registry_allowlist[<index>]` |
| `docker.image_allowlist` | empty | Go regular expressions narrowing what may be pulled from an allowed registry, matched against the whole reference, for example `^nginx:` to admit only nginx images. An invalid expression stops the agent at startup, naming `docker.image_allowlist[<index>]` |
| `docker.container_label_filter` | empty | Comma-separated `key=value` pairs that narrow the container inventory to containers carrying those labels. A malformed pair is a startup error rather than being ignored, so a typo cannot widen the filter |

The seven Docker daemon calls the agent may make are compiled into the binary rather than
configured, so widening the host's Docker reach is a code change, not a file edit.

### `synthetic`

`synthetic` replaces the four metric families with a deterministic playback from a scenario file.
It belongs to acceptance runs only (a host with this block reports the scenario's numbers instead
of its own) and must stay absent on an operator's host. `scenario` is the absolute path
of the scenario file and is required when the block is present; `seed` fixes the playback and
defaults to `0`, which takes the scenario file's own seed.

### The binary's own flags

| Flag | Default | Meaning |
| --- | --- | --- |
| `--config PATH` | `/etc/fleetview/agent.yaml` | The configuration file. The delivered unit passes the same path |
| `--version` | n/a | Print `fleetview-agent <version>` and exit 0 |
| `--log-level LEVEL` | `info` | One of `debug`, `info`, `warn`, `error`. Logs are JSON on stderr, which is where the journal reads them from |

An unknown flag, an unexpected positional argument or an unknown log level exits 2 without
starting anything. A configuration, token or startup failure exits 1. The process logs its
startup steps and then shuts down on `SIGTERM` or `SIGINT`, stopping new work and giving what is
in flight (the report being sent, a deploy's git command, a terminal's shell) up to ten
seconds before exiting. The unit's `TimeoutStopSec=15` leaves room for that drain.

### What a `config.sync` push changes

The control plane manages `log_sources`, `deployment_targets` and `service_checks` from the
dashboard. A push replaces those three lists wholesale, is refused if it would grant a log root
the local file does not already carry, and is persisted to `<state_dir>/config.effective.json`
so a restart adopts it without a new push. Everything else in the file (`backend_url`,
`host_id`, `token_file`, `report_interval`, `state_dir`, `spool_max_bytes`, `pty`, `docker` and
`synthetic`) is host administrator configuration and can never be pushed.

### Fixed transport limits

These are compiled into the binary rather than configurable, because a change to any of them
changes what the control plane has to tolerate:

| Limit | Value | Effect |
| --- | --- | --- |
| Report and log request timeout | 10 s | How long one HTTPS request may take before it is a failed report or a failed log batch |
| Reconnect backoff of the control channel | 1 s to 30 s | The delay between attempts to re-establish `WS /api/v1/agent/channel`, doubling from one second and capped at 30 |
| WebSocket handshake timeout | 15 s | How long the upgrade may take |
| Pong timeout | 10 s | A channel that answers no ping within it is treated as dead and reconnected; the control plane pings every 20 s and reaps a channel after 30 s of silence |
| Shutdown drain | 10 s | How long `SIGTERM` waits for work in flight before the process exits |

## Hosts without systemd

The acceptance stack runs three simulated hosts that are containers, not systemd machines
(`deploy/simhost/Dockerfile`, `deploy/simhost/agent.yaml`). They run the real agent binary and
the same `install.sh`, with `--no-unit` because `tini` supervises the process in the container's
place of systemd. Three things change:

1. **Unit inventory is empty.** The agent reports `systemd: false` and an empty unit list,
   because there is no unit manager to ask.
2. **Service discovery works from process and port signatures.** `nginx` and `redis-server` are
   still found, listed with the signature that identified them and the ports they listen on,
   and their configured `service_checks` still decide the health state.
3. **A `systemd` deployment target is refused.** The request fails with the code
   `systemd_unavailable` before any git work is done, since `systemctl` cannot be trusted on a
   host with no booted systemd. Such a host uses the `compose` path instead, which runs
   `docker compose -f <compose_file> up -d --no-deps <service_name>` against the daemon its
   socket names.

The systemd code paths (the unit inventory and the `systemctl restart` a deploy performs) are
covered by the agent's Go unit tests against recorded `systemctl show` fixtures rather than by
the composed stack. See [docs/acceptance.md](acceptance.md) for what the stack does and does not
exercise.

## Upgrading

An upgrade is an explicit administrator action; the control plane never updates an agent on its
own.

```
$ tar -xzf fleetview-agent_1.3.0_linux_amd64.tar.gz
$ sudo ./install.sh --binary ./fleetview-agent --upgrade
```

`--upgrade` replaces `/usr/local/bin/fleetview-agent` and the unit file and restarts the unit.
`/etc/fleetview/agent.yaml`, the token file and the state directory are left exactly as they
are, so the host keeps its identity, its spool, its log tailer positions and the configuration
the dashboard last pushed. It cannot be combined with `--config` or the configuration flags:
to change the configuration as well, edit `/etc/fleetview/agent.yaml` and re-run `install.sh`
without `--upgrade`.

`--version` after the upgrade reports the new build, and the dashboard's host view updates
within one report interval.

## Uninstalling

`deploy/agent/uninstall.sh` stops and then disables the unit, removes the unit file, reloads
systemd, clears any failed state the unit had left and removes the binary. Every removal tolerates
the thing already being absent, so a second run, or a run on a partly removed host, succeeds. The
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

`DESTDIR=<dir>` tears down a staged tree instead of the host: the unit and binary are removed
under `<dir>`, `systemctl` is not called and no user or group is deleted.

`--purge` is not reversible. The token is deleted, so the host has to be enrolled again (a new
host record with a new one-time token) to come back. On a host with no running systemd the script
refuses with exit 1 and points at `--no-systemd` instead of failing on `systemctl`'s own error;
`--no-systemd` then removes the binary alone and leaves whatever supervision started the agent to
the administrator.

Deleting the unit and the binary does not revoke the host's credential. Whichever options are
given, the last line the script prints reminds the operator to revoke or rotate the host's agent
token in the dashboard (`POST /hosts/{id}/token`); the script never reads or prints the token.

## Troubleshooting

Start with the journal: the unit logs JSON on stderr, so every diagnostic line an operator needs
is in `journalctl` and the messages name the field or path at fault.

```
$ journalctl -u fleetview-agent -n 100 --no-pager
$ journalctl -u fleetview-agent -f
```

To see the detail behind a refusal, raise the level. It is a flag on the binary rather than a
key in `agent.yaml`, so set it in a drop-in:

```
$ sudo systemctl edit fleetview-agent
# [Service]
# ExecStart=
# ExecStart=/usr/local/bin/fleetview-agent --config /etc/fleetview/agent.yaml --log-level debug
$ sudo systemctl restart fleetview-agent
```

### The agent will not start

| Log line | Cause and fix |
| --- | --- |
| `the agent token could not be read` | `token_file` is missing, unreadable by the `fleetview` user, empty or larger than 4096 bytes. The path is named; the value never is. Write the token as shown under `## Installing` |
| An error naming a configuration key, wrapping `invalid agent configuration` | The strict decoder refused the file: an unknown key, a bare integer where a Go duration string belongs, a relative path, a `..` element, an out-of-range interval or a malformed label filter. The message names the key, and for list entries the index, such as `docker.registry_allowlist[0]` or `docker.image_allowlist[2]` |
| Exit status 2 with no agent log | A bad flag or an unknown log level. `fleetview-agent --help` prints the flags |

### The control plane refused the host's credentials

The agent logs `the control plane refused this host's credentials; stopping` and exits 1 when
the WebSocket upgrade is answered 401 or 403, or when the control plane closes the channel with
1008. It stops rather than reconnecting in a storm. Every request it makes presents the pair
`backend/app/api/deps.py` authenticates: `Authorization: Bearer <token>` read from `token_file`,
and `X-Fleetview-Host-Id: <host_id>` from the configuration. A token belonging to another host,
or one written with a stale character, fails that pair and counts toward the revocation below.

On the control plane, five failed authentications (`MAX_AUTH_FAILURES` in
`backend/app/security/tokens.py`) revoke the token and set the host's status to `auth_failed`,
and the dashboard shows that status until the token is rotated. The fix is to issue a new token
from the host's view in the dashboard, write it into `/etc/fleetview/agent.token` at mode 0600
and start the agent again. `docs/operations.md` records the rotation itself.

### Reports are not arriving, but the host is up

Reports are retried with exponential backoff (one second before the first retry, doubling to a
ceiling of 60 seconds, with 20 percent jitter so a fleet does not retry in step), and each
failed report is written to the spool instead of being lost. Log batches share the same backoff;
a batch the control plane rejects outright is dropped rather than retried, since retrying an
unchanged body cannot succeed.

When the backend is unreachable for a while the spool grows in `<state_dir>/spool/spool.ndjson`
under the cap in `spool_max_bytes`. At the cap the oldest report is dropped, the count is kept in
`<state_dir>/spool/spool_dropped`, and the next accepted report carries it as `spool_dropped` so
the gap is visible in the dashboard rather than silent. A steadily growing `spool.ndjson` means
the host cannot reach `backend_url`; check the network path and DNS first, then the backend's own
health (`GET /healthz`).

The control channel reconnects on its own, backing off from one second to 30 seconds, for as
long as the process lives, unless the credentials are refused, which stops the agent as above.
Metrics keep flowing over HTTPS while the channel is down, and the terminal, container actions
and deploys are unavailable until it comes back.

### An operator action was refused

Refusals carry a stable code that the dashboard shows. The host-side ones an administrator may
meet:

| Code | Meaning |
| --- | --- |
| `invalid_reference` | An image reference did not pass the reference pattern, or named a registry that is not on `docker.registry_allowlist`, or matched no entry of `docker.image_allowlist` |
| `unknown_container` | The container id is not in this host's filtered inventory |
| `unknown_source` | The log source id is not one this host was configured with |
| `path_not_allowed` | The path is outside the `allowed_roots` of every configured log source |
| `systemd_unavailable` | A `systemd` deployment target on a host with no systemd; use a `compose` target |
| `deploy_failed` | The git or restart step of a deployment failed; the deployment record carries the output |
| `pty_limit` | The host already holds `pty.max_sessions` sessions |
| `pty_unavailable` | The shell in `pty.shell` could not be spawned or the terminal could not be created |
| `busy`, `timeout`, `cancelled` | The host or the request could not proceed now; the deployment or action record says which step |

A refused pull is almost always the registry allowlist: `docker.registry_allowlist` defaults to
`docker.io` alone, and the entry must be a bare host with no scheme, path or port. Widen it in
`/etc/fleetview/agent.yaml` only for a registry this host is meant to pull from, then restart
the unit.

### Where the agent keeps its state

| Path | Holds |
| --- | --- |
| `<state_dir>/spool/spool.ndjson` | Undelivered reports, one JSON report per line, in the order they were produced. A torn trailing line left by a killed process is repaired on open, losing at most one report |
| `<state_dir>/spool/spool_dropped` | Reports dropped to stay within `spool_max_bytes`, not yet carried by an accepted report |
| `<state_dir>/positions.json` | The per-path log read positions. Deleting it makes the tailer re-read its sources from the beginning, which duplicates lines in the store |
| `<state_dir>/config.effective.json` | The configuration the control plane last pushed through `config.sync` |

Deleting the state directory is safe (the agent recreates it on start) but it discards the
undelivered spool and the log positions, so a host that has been offline for hours will lose
what it buffered.

### A deploy or rollback failed

The deployment record holds the step and its output. The usual causes are a checkout the
`fleetview` user cannot write to, a remote it cannot authenticate to, a branch that cannot
fast-forward, and a restart that fails. A failed restart marks the deployment failed and leaves
the previous commit as the rollback target, so a rollback from the dashboard returns the host to
the commit it was serving. `docs/operations.md` has the full playbook.

### A host is shown as down

The control plane marks a host `degraded` after 1.5 of its own report intervals and `down`
after three, which is 45 and 90 seconds at the default cadence, measured from the receipt time
of the last accepted report rather than the host's clock. Check, in order: the unit's state
(`systemctl status fleetview-agent`), the journal, and whether the host can reach `backend_url`
at all. Repairing the agent is not a precondition for recording the outage: the downtime is in
the incident timeline and the SLA report from the moment the status changes.
