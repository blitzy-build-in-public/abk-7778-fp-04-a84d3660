#!/usr/bin/env bash
# Fleetview simulated managed host — container entrypoint (plan 0.8.2, 0.10.1).
#
# One image serves all three simulated hosts, so this script is what turns a
# container into a specific host: it takes the host's identity and agent token
# from the seed volume, renders the agent configuration for that host, starts
# the host's services and the real agent as PID 1's children, and forwards the
# signals `docker stop` sends.
#
# This is the stand-in for systemd. On a real managed host the agent runs under
# fleetview-agent.service as the unprivileged fleetview user; in a container
# there is no systemd, so tini is PID 1, this script is its only child, and the
# agent is started exactly as the unit starts it:
#
#   /usr/local/bin/fleetview-agent --config /etc/fleetview/agent.yaml
#
# What it starts, and why:
#
#   nginx          `nginx -c /opt/fleetview/simhost/nginx.conf -g 'daemon off;'`.
#                  That configuration is a whole nginx main configuration with
#                  one listener (0.0.0.0:8080) and deliberately no in-file
#                  `daemon off;`, so the directive is passed on the command line.
#   redis-server   as an ordinary foreground process bound to 127.0.0.1:6379,
#                  the host's second service and the second port the topology
#                  fixture expects. Its Debian packaged configuration is not
#                  used: the flags below pin the bind address, port and
#                  persistence so the simulated host behaves identically in
#                  every container.
#   loggen.sh      the deterministic writer of /var/log/fleetview/app.log and
#                  access.log, with FLEETVIEW_HOST_NAME exported (it exits 1
#                  without it).
#   logrotate      a 60-second loop running
#                  `logrotate -f -s /var/lib/logrotate/fleetview.state
#                   /opt/fleetview/simhost/logrotate.conf`
#                  — the real rename-and-create cycle the agent's tailer has to
#                  survive. A failed cycle is logged and the loop continues; the
#                  state file's directory exists before the first cycle because
#                  logrotate exits 3 and rotates nothing when it is missing.
#   the edge       on sim-host-a only: one long-lived TCP connection to
#                  sim-host-b:8080, re-established if it drops. It is the single
#                  inter-host edge fixtures/topology-expected.json expects, held
#                  between the agent's 30-second samples by nginx's
#                  keepalive_timeout of one hour.
#   the workload   one container seeded on the outer Docker daemon with
#                  `docker run`, labelled `fleetview.host=<host-name>`. The
#                  simulated hosts take their containers from that daemon
#                  through the mounted /var/run/docker.sock, and this label is
#                  what the co-located agent's `container_label_filter`
#                  (deploy/simhost/agent.yaml) matches, so the agent lists the
#                  container seeded for it and none of the containers the other
#                  simulated hosts seed on the same daemon (plan 0.10.1). It is
#                  the container acceptance row 3 acts on: it echoes a line a
#                  second on stdout, which is what the container-log stream
#                  tails, and exits on SIGTERM, so a stop completes promptly.
#                  Its name is `fleetview-workload-<host-name>-<first 12 of the
#                  host id>`, so every host of every stack sharing a daemon has
#                  its own and a restart of this container finds the one it
#                  seeded instead of creating a second. The image is the one
#                  this host's image is built from, so it is on the daemon
#                  already and is never pulled.
#   the agent      as the fleetview user, started directly (never through a
#                  renaming wrapper) so that `pgrep -x fleetview-agent` — the
#                  compose healthcheck — finds it and so SIGTERM reaches it.
#
# Everything else here is a precondition those processes need:
#
#   identity       /seed/<host-name>.host_id, /seed/<host-name>.token and
#                  /seed/<host-name>.ids are what the seed job wrote. The host
#                  id and the control-plane row ids replace the placeholders of
#                  the same name in the configuration template, and the token is
#                  installed at the agent's token_file at mode 0600 unless a
#                  newer token file is already there (see install_token).
#   configuration  /opt/fleetview/simhost/agent.yaml is a template: the host id,
#                  the host name inside the container label filter and the three
#                  control-plane row ids differ per host, so the file is
#                  rendered into /etc/fleetview/agent.yaml on the container's
#                  first start and kept as it is on later starts, so an
#                  administrator's edit of it survives a restart.
#   directories    /var/log/fleetview (root-owned: the rotation runs as root),
#                  /var/lib/logrotate (logrotate's state file directory),
#                  /var/lib/fleetview (the agent's state directory) and
#                  /etc/fleetview (its configuration directory).
#   docker access  the agent acts on the outer Docker daemon through the mounted
#                  /var/run/docker.sock, which is group-owned on the host: the
#                  fleetview user is added to a group carrying the socket's GID,
#                  so it reaches the socket without the socket ever being
#                  widened. The socket is never chmod-ed.
#   compose name   COMPOSE_PROJECT_NAME is exported to the agent as
#                  `fleetview-<host-name>-<first 12 of the host id, lower case>`,
#                  so the deploy runner's `docker compose -f <compose_file> up
#                  -d --no-deps <service>` (plan 0.4.3) acts inside this host's
#                  own project on the shared daemon instead of colliding with
#                  another host's or another stack's; that same name is what the
#                  shutdown path brings down again.
#
# Supervision and signals. Every child started here — nginx, redis-server,
# loggen.sh, the rotation loop, the edge loop and the agent — is watched: the
# supervisor blocks in `wait -n`, so any one of them exiting ends the container
# with that child's status, logged as `child <name> exited status=<n>`. A dead
# service therefore surfaces as a stopped host rather than a host that keeps
# reporting after losing what it serves; nothing is restarted on purpose,
# because an acceptance check that kills a service has to watch the host go
# down. SIGTERM and SIGINT take the graceful path: SIGTERM to the agent first and
# up to 10 s for the drain it performs on that signal (plan 0.4.2), then SIGTERM
# to everything else with 5 s, then SIGKILL, then what this host put on the
# outer daemon is taken off it again — the seeded workload container by its
# exact name, because it sits outside every compose project on the shared
# daemon, and then the deploy compose project, brought down under the name
# exported to the agent above so no container and network named for a host that
# is running nowhere outlives it. That bounded sequence — 10 + 5 + 10 + 10 = 35 s
# at worst — is what the compose service's `stop_grace_period` has to cover; on
# the common path every child answers within about a second.

set -euo pipefail
umask 022

SIMHOST_DIR=/opt/fleetview/simhost
TEMPLATE="$SIMHOST_DIR/agent.yaml"
AGENT_CONFIG=/etc/fleetview/agent.yaml
AGENT_TOKEN=/etc/fleetview/agent.token
AGENT_BIN=/usr/local/bin/fleetview-agent
AGENT_USER=fleetview
STATE_DIR=/var/lib/fleetview
LOG_DIR=/var/log/fleetview
LOGROTATE_STATE_DIR=/var/lib/logrotate
LOGROTATE_STATE="$LOGROTATE_STATE_DIR/fleetview.state"
SEED_DIR=/seed
DOCKER_SOCKET=/var/run/docker.sock
# The seeded workload container (plan 0.10.1, 0.10.2 row 3). The image is the
# one this simulated host's own image is built from, so the daemon already
# carries it after the stack's image build and the seed never pulls. The command
# prints a line a second for the container-log stream and exits on SIGTERM, so a
# stop completes well inside the agent's grace period. The host name reaches it
# as $1 in argv rather than written into the command text: no shell invocation
# in the repository carries interpolated text (plan 0.14.2), and PID 1 of a
# container is only stopped promptly by a signal it handles.
WORKLOAD_IMAGE=debian:13.8-slim
WORKLOAD_COMMAND="trap 'exit 0' TERM INT; while :; do echo \"fleetview demo workload \$1\"; sleep 1; done"
# The outer daemon is shared with every other stack on the host, so each docker
# CLI call the seeding and its cleanup make is bounded: a stalled socket must
# never hold the simulated host's startup open or its shutdown past `docker
# stop`'s grace period.
DOCKER_SEED_TIMEOUT=30
DOCKER_CLEANUP_TIMEOUT=5
# The deploy compose project sits on that same outer daemon: this is the fixture
# compose file the host's deployment target names (deploy/simhost/agent.yaml,
# written into the image by deploy/simhost/seed-repo.sh) and the bound one
# `docker compose down` of the project gets on shutdown. A compose call is
# slower than a single docker CLI call — about 1.4 s idle, because it reads the
# whole project before it acts — so it gets its own, longer bound.
DEPLOY_COMPOSE_FILE=/srv/app/docker-compose.yml
DOCKER_COMPOSE_CLEANUP_TIMEOUT=10
NGINX_PORT=8080
REDIS_PORT=6379
EDGE_SOURCE_HOST=sim-host-a
EDGE_TARGET_HOST=sim-host-b
EDGE_TARGET_PORT=8080
# How long a listener may take to appear before the container gives up.
READY_ATTEMPTS=20
# Bounded stops, in seconds. The agent gets the drain its own SIGTERM path
# needs (plan 0.4.2: up to 10 s), and every other child the shorter window its
# handler needs: loggen.sh finishes the line it is writing within one interval,
# nginx and redis-server exit on SIGTERM, and the two loops kill the sleep they
# are in when their trap fires.
AGENT_DRAIN_SECONDS=10
CHILD_STOP_SECONDS=5
# How long the seed volume may take to carry this host's three files. compose
# orders the seed job before every simulated host, so they are there on the
# first look; the bound covers a container started by hand against a seed job
# that is still running.
TOKEN_WAIT_SECONDS="${SIM_TOKEN_WAIT:-60}"

HOST_NAME=""
HOST_ID=""
TOKEN=""
workload_container=""
compose_project=""
agent_pid=""
shutdown_requested=0
shutdown_done=0
# The supervised children in parallel arrays: their names for the log lines and
# their pids for the signals. The agent is kept out of them because it is
# stopped first and its exit status is what the container reports.
child_names=()
child_pids=()

stamp() { date -u +%Y-%m-%dT%H:%M:%SZ; }
log() { printf '%s [%s] entrypoint: %s\n' "$(stamp)" "${HOST_NAME:-unset}" "$*"; }
die() {
  printf '%s [%s] entrypoint: FATAL: %s\n' "$(stamp)" "${HOST_NAME:-unset}" "$*" >&2
  exit 1
}

# ---------------------------------------------------------------------------
# Identity: the host name, its ULID, its agent token and its row ids
# ---------------------------------------------------------------------------

# parse_row_ids reads the host's control-plane row ids from the seed volume's
# <host-name>.ids file into log_source_app_id, log_source_access_id and
# deployment_target_id. The seed job writes it because the ids are PostgreSQL
# identity values: a row created before the seed — a host added in the dashboard,
# a log source added to another host — moves every one of them, so the image
# cannot restate a numbering and the database's own ids are what the agent has
# to render.
#
# The file is parsed as data, one line at a time, and never sourced or eval-ed:
# nothing the seed volume holds may reach the shell as code (plan 0.14.2). Every
# line must be `key=value` with one of the three known keys and a positive
# decimal integer as the value, no key may repeat and none may be missing; each
# refusal names the file and the key at fault, and no message carries more than
# a bounded excerpt of the file's own text.
parse_row_ids() {
  local file=$1
  local line key value
  local seen=" "
  local app_id=""
  local access_id=""
  local target_id=""
  while IFS= read -r line || [ -n "$line" ]; do
    case "$line" in
    *=*) ;;
    *)
      die "the control-plane row ids in $file hold a line with no '='; every line must be key=value with no other content"
      ;;
    esac
    key=${line%%=*}
    value=${line#*=}
    case "$key" in
    log_source_app_id | log_source_access_id | deployment_target_id) ;;
    *)
      die "the control-plane row ids in $file name the unknown key '$(printf '%.64s' "$key")'; the file holds exactly log_source_app_id, log_source_access_id and deployment_target_id"
      ;;
    esac
    case "$seen" in
    *" $key "*)
      die "the control-plane row ids in $file name the key $key more than once; each key must appear exactly once"
      ;;
    esac
    seen="$seen$key "
    case "$value" in
    '' | *[!0-9]*)
      die "the control-plane row ids in $file give $key a value that is not a decimal integer; the value itself is never printed"
      ;;
    esac
    case "$value" in
    *[!0]*)
      ;;
    *)
      die "the control-plane row ids in $file give $key the value zero; a control-plane row id is a positive decimal integer"
      ;;
    esac
    case "$key" in
    log_source_app_id) app_id=$value ;;
    log_source_access_id) access_id=$value ;;
    deployment_target_id) target_id=$value ;;
    esac
  done <"$file"
  [ -n "$app_id" ] ||
    die "the control-plane row ids in $file do not state log_source_app_id; the seed job writes all three keys and the host renders its own rows from them"
  [ -n "$access_id" ] ||
    die "the control-plane row ids in $file do not state log_source_access_id; the seed job writes all three keys and the host renders its own rows from them"
  [ -n "$target_id" ] ||
    die "the control-plane row ids in $file do not state deployment_target_id; the seed job writes all three keys and the host renders its own rows from them"
  log_source_app_id=$app_id
  log_source_access_id=$access_id
  deployment_target_id=$target_id
}

resolve_identity() {
  if [ -z "${FLEETVIEW_HOST_NAME:-}" ]; then
    die "FLEETVIEW_HOST_NAME is not set. The compose service sets it to the simulated host's name (sim-host-a, sim-host-b or sim-host-c): the seed volume's file names, the rendered agent configuration and the container label filter are all derived from it."
  fi
  HOST_NAME=$FLEETVIEW_HOST_NAME

  # The name reaches a file name under /seed, a Docker label value and a sed
  # substitution below, so it is held to the host-name shape control plane names
  # use (plan 0.7.2: 1 to 64 characters of [a-z0-9-]) and nothing else.
  case "$HOST_NAME" in
  '' | *[!a-z0-9-]* | -*)
    die "FLEETVIEW_HOST_NAME '$HOST_NAME' is not a plain host name: lower-case letters, digits and '-' only, starting with a letter or digit"
    ;;
  esac
  if [ "${#HOST_NAME}" -gt 64 ]; then
    die "FLEETVIEW_HOST_NAME '$HOST_NAME' is longer than the 64 characters a host name may take"
  fi

  case "$TOKEN_WAIT_SECONDS" in
  '' | *[!0-9]*)
    die "SIM_TOKEN_WAIT must be a whole number of seconds, got '$TOKEN_WAIT_SECONDS'"
    ;;
  esac

  # The three files the seed job writes for this host name: its ULID, its agent
  # token and the control-plane row ids of its own log sources and deployment
  # target. They are per host and per database, so none of them can be baked
  # into the image the three hosts share.
  host_id_file="$SEED_DIR/$HOST_NAME.host_id"
  token_source="$SEED_DIR/$HOST_NAME.token"
  row_ids_file="$SEED_DIR/$HOST_NAME.ids"

  # All three files are written by the seed job, which compose orders before this
  # container. The wait is bounded and only ever entered when one of them is
  # still missing, so a run against a finished seed costs no time and a run
  # started by hand gets a diagnosable log line instead of an instant exit.
  waited=0
  while [ ! -r "$host_id_file" ] || [ ! -r "$token_source" ] || [ ! -r "$row_ids_file" ]; do
    if [ "$waited" -ge "$TOKEN_WAIT_SECONDS" ]; then
      break
    fi
    if [ "$waited" -eq 0 ]; then
      log "waiting up to ${TOKEN_WAIT_SECONDS}s for the seed volume at $SEED_DIR to carry $HOST_NAME.host_id, $HOST_NAME.token and $HOST_NAME.ids"
    fi
    waited=$((waited + 1))
    sleep 1
  done

  [ -r "$host_id_file" ] ||
    die "the seed volume has no readable host id at $host_id_file after ${TOKEN_WAIT_SECONDS}s. The seed job writes $SEED_DIR/<host-name>.host_id, $SEED_DIR/<host-name>.token and $SEED_DIR/<host-name>.ids, and a simulated host starts only after that job exits successfully."
  [ -r "$token_source" ] ||
    die "the seed volume has no readable agent token at $token_source after ${TOKEN_WAIT_SECONDS}s. The seed job writes $SEED_DIR/<host-name>.host_id, $SEED_DIR/<host-name>.token and $SEED_DIR/<host-name>.ids, and a simulated host starts only after that job exits successfully."
  [ -r "$row_ids_file" ] ||
    die "the seed volume has no readable control-plane row ids at $row_ids_file after ${TOKEN_WAIT_SECONDS}s. The seed job writes $SEED_DIR/<host-name>.host_id, $SEED_DIR/<host-name>.token and $SEED_DIR/<host-name>.ids, and a simulated host starts only after that job exits successfully."

  # The agent tags every log batch with log_sources.id and matches a deploy
  # request against deployment_targets.id, and the backend resolves both against
  # the rows the seed job created for this host alone. The ids therefore come
  # from the file the seed published rather than from a table here: PostgreSQL
  # assigns them from identity sequences, so a row created before the seed moves
  # every one of them and a restated numbering would name another host's rows —
  # a log batch the backend refuses with 404 on every send.
  parse_row_ids "$row_ids_file"

  # The host id and token files hold one line each. The trailing newline `cat`
  # strips is not part of either value, and the character classes reject anything
  # a placeholder or a truncated file could leave behind: the host id is the
  # 26-character Crockford base32 ULID the control plane issues — digits and
  # upper-case A-Z with I, L, O and U outside the alphabet — and the token is
  # opaque base64/URL-safe text. The agent's Config.Validate enforces that same
  # 26-character form at startup and deploy/agent/install.sh refuses any other
  # at install time, so a host id the agent would reject is refused here first,
  # before this host's services and its workload container are started. The id
  # goes into a sed substitution and the container name below, the token into no
  # log line and no command line, so the token is only ever checked, never echoed.
  HOST_ID=$(cat "$host_id_file")
  case "$HOST_ID" in
  '' | *[!0-9A-HJKMNP-TV-Z]*)
    die "the host id in $host_id_file is not the 26-character ULID the control plane issued: digits and upper-case A-Z without I, L, O and U"
    ;;
  esac
  if [ "${#HOST_ID}" -ne 26 ]; then
    die "the host id in $host_id_file is ${#HOST_ID} characters long; the ULID the control plane issued is 26 characters of digits and upper-case A-Z without I, L, O and U"
  fi

  # The name of the workload container this host seeds on the outer daemon: the
  # host's name plus the first 12 characters of its ULID. The ULID is issued per
  # seeded stack, so this host's container stays apart from the same-named host
  # of any other stack sharing the daemon, and a restart of this container finds
  # the container it seeded before rather than creating a second.
  workload_container="fleetview-workload-$HOST_NAME-$(printf '%.12s' "$HOST_ID")"

  # The compose project this host's deploys act in, exported to the agent as
  # COMPOSE_PROJECT_NAME below and brought down again by the same name on the
  # way out. The host's name keeps the three hosts of a stack apart, and the
  # first 12 characters of the ULID — issued per seeded stack — keep stacks
  # sharing one daemon apart, which is what lets the second stack on one host
  # docs/acceptance.md documents run beside the first. The host id is upper-case
  # Crockford base32 and `docker compose` refuses an upper-case project name, so
  # the prefix is lower-cased; that alphabet has no letters differing only in
  # case, so no two host ids share a suffix.
  compose_suffix=$(printf '%.12s' "$HOST_ID")
  compose_project="fleetview-$HOST_NAME-${compose_suffix,,}"

  TOKEN=$(cat "$token_source")
  case "$TOKEN" in
  '' | *[!A-Za-z0-9+/=_.-]*)
    die "the agent token in $token_source is empty or holds characters outside the token alphabet; the value itself is never printed"
    ;;
  esac
  if [ "${#TOKEN}" -lt 16 ]; then
    die "the agent token in $token_source is shorter than the 16 characters a seeded token has; the value itself is never printed"
  fi
  # The value is not needed again: install_token copies the file verbatim, so
  # the token never appears in a log line or in any child's argv.
  unset TOKEN
}

# ---------------------------------------------------------------------------
# Configuration and token
# ---------------------------------------------------------------------------

# render_agent_config writes the host's agent.yaml by substituting the template's
# placeholders. It runs on a container's first start, when /etc/fleetview/agent.yaml
# is still the placeholder-carrying template the image installed. A file that has
# already been rendered is kept as it is: it carries no placeholder left to
# substitute, and an administrator may have edited it — switching a host to the
# cpu-spike scenario for acceptance row 4 is such an edit, and the agent reloads
# its configuration only on a restart, so the edit has to outlive one.
render_agent_config() {
  [ -r "$TEMPLATE" ] ||
    die "the agent configuration template $TEMPLATE is missing; the image installs deploy/simhost/agent.yaml there"
  if [ -f "$AGENT_CONFIG" ] && ! grep -q '__[A-Z][A-Z_]*__' "$AGENT_CONFIG"; then
    chown "root:$AGENT_USER" "$AGENT_CONFIG"
    chmod 0640 "$AGENT_CONFIG"
    log "keeping the agent configuration already rendered at $AGENT_CONFIG"
    return 0
  fi
  rendering="$AGENT_CONFIG.rendering.$$"
  (
    umask 027
    sed -e "s|__HOST_ID__|$HOST_ID|g" \
      -e "s|__HOST_NAME__|$HOST_NAME|g" \
      -e "s|__LOG_SOURCE_APP_ID__|$log_source_app_id|g" \
      -e "s|__LOG_SOURCE_ACCESS_ID__|$log_source_access_id|g" \
      -e "s|__DEPLOYMENT_TARGET_ID__|$deployment_target_id|g" \
      "$TEMPLATE" >"$rendering"
  )
  if grep -q '__[A-Z][A-Z_]*__' "$rendering"; then
    rm -f "$rendering"
    die "$TEMPLATE holds a placeholder this script does not substitute: $(grep -o '__[A-Z][A-Z_]*__' "$TEMPLATE" | sort -u | tr '\n' ' ')"
  fi
  chown "root:$AGENT_USER" "$rendering"
  chmod 0640 "$rendering"
  mv -f "$rendering" "$AGENT_CONFIG"
  log "rendered $AGENT_CONFIG for $HOST_NAME"
}

# install_token puts the host's token at the path the agent configuration names,
# at mode 0600 for the fleetview user (plan 0.4.2), copied from the seed volume.
# The bytes are copied verbatim: the agent trims the file when it reads it.
#
# A token file that is already installed is kept when the seed volume's copy is
# not newer than it, the way render_agent_config keeps an already rendered
# configuration: a token the administrator rotated through the dashboard and
# wrote into /etc/fleetview/agent.token then survives a container restart
# instead of being silently reverted to the seed value, which would leave the
# agent presenting a credential the control plane refuses until five rejections
# revoke the token and mark the host auth_failed (plan 0.4.2). The seed job
# rewrites /seed/<host-name>.token whenever it re-issues a token, and a
# rewritten copy is newer than the installed file, so it is installed at the
# next start. Ownership and mode are set on a kept file too, so a token written
# into the container as root still reaches the agent. Neither branch logs the
# token's value: the log line names the file and the outcome only.
install_token() {
  if [ -f "$AGENT_TOKEN" ] && [ ! "$token_source" -nt "$AGENT_TOKEN" ]; then
    chown "$AGENT_USER:$AGENT_USER" "$AGENT_TOKEN"
    chmod 0600 "$AGENT_TOKEN"
    log "keeping the installed agent token at $AGENT_TOKEN (mode 0600, owned by $AGENT_USER)"
    return 0
  fi
  installing="$AGENT_TOKEN.new.$$"
  (
    umask 077
    cp -- "$token_source" "$installing"
  )
  chown "$AGENT_USER:$AGENT_USER" "$installing"
  chmod 0600 "$installing"
  mv -f "$installing" "$AGENT_TOKEN"
  log "installed the agent token at $AGENT_TOKEN (mode 0600, owned by $AGENT_USER)"
}

# prepare_directories creates the directories the services and the agent write
# to, with the ownership each one needs.
prepare_directories() {
  # The fixture logs live in a root-owned directory: loggen.sh and the rotation
  # both run as root (deploy/simhost/logrotate.conf's stanza sets `su root root`).
  install -d -m 0755 -o root -g root "$LOG_DIR"
  # logrotate cannot create its state file's directory, and exits 3 with
  # "error creating stub state file" when it is missing, rotating nothing.
  install -d -m 0755 -o root -g root "$LOGROTATE_STATE_DIR"
  # The agent's state directory (spool, tailer positions and the effective
  # configuration a config.sync push persists) and its configuration directory.
  install -d -m 0750 -o "$AGENT_USER" -g "$AGENT_USER" "$STATE_DIR"
  install -d -m 0750 -o root -g "$AGENT_USER" /etc/fleetview
  # nginx writes its error and access logs here (deploy/simhost/nginx.conf).
  install -d -m 0755 /var/log/nginx
}

# grant_docker_socket_access adds the agent's user to a group holding the
# mounted Docker socket's GID, which is the privilege container operations need
# (plan 0.4.1, 0.5.5). The socket's own mode is left alone: only the group the
# agent belongs to changes.
grant_docker_socket_access() {
  if [ ! -S "$DOCKER_SOCKET" ]; then
    log "no Docker socket at $DOCKER_SOCKET: the agent starts without container access (the compose service mounts the outer daemon's socket there)"
    return 0
  fi
  socket_gid=$(stat -c '%g' "$DOCKER_SOCKET")
  socket_group=$(getent group "$socket_gid" 2>/dev/null | cut -d: -f1 || true)
  if [ -z "$socket_group" ]; then
    # No group carries this GID inside the container: create one under the name
    # the host uses, unless that name is already taken by a different GID.
    socket_group=docker
    if getent group "$socket_group" >/dev/null 2>&1; then
      socket_group="docker-$socket_gid"
    fi
    groupadd --system --gid "$socket_gid" "$socket_group" ||
      die "cannot create the group $socket_group with GID $socket_gid for $DOCKER_SOCKET"
    log "created the group $socket_group with GID $socket_gid for $DOCKER_SOCKET"
  fi
  if id -nG "$AGENT_USER" | tr ' ' '\n' | grep -qx -- "$socket_group"; then
    return 0
  fi
  usermod -aG "$socket_group" "$AGENT_USER" ||
    die "cannot add $AGENT_USER to the group $socket_group (GID $socket_gid)"
  log "added $AGENT_USER to the group $socket_group (GID $socket_gid) so it can reach $DOCKER_SOCKET"
}

# ---------------------------------------------------------------------------
# The host's services
# ---------------------------------------------------------------------------

# start_service launches "$@" in the background and records its name and pid as
# one of the supervised children, so the supervisor can report which one exited
# and the shutdown path can signal it. The name is kept beside the pid because
# `wait -n` reports only the pid that ended.
start_service() {
  local service_name=$1 service_pid
  "$@" &
  service_pid=$!
  child_names+=("$service_name")
  child_pids+=("$service_pid")
  log "started $service_name (pid $service_pid)"
}

# wait_for_listener blocks until a TCP port has a listener, so the agent's first
# report finds the services it is configured to check. `ss` reports the socket
# table, which is also what the agent's own inventory reads. A stop signal that
# arrives while it waits ends the wait at once; the caller checks
# shutdown_requested next.
wait_for_listener() {
  waiting_port=$1
  waiting_what=$2
  waited=0
  while [ "$waited" -lt "$READY_ATTEMPTS" ]; do
    if [ "$shutdown_requested" -eq 1 ]; then
      return 0
    fi
    if [ -n "$(ss -ltnH "sport = :$waiting_port" 2>/dev/null || true)" ]; then
      log "$waiting_what is listening on TCP port $waiting_port"
      return 0
    fi
    waited=$((waited + 1))
    sleep 1
  done
  die "$waiting_what is not listening on TCP port $waiting_port after $READY_ATTEMPTS seconds"
}

start_nginx() {
  # The fixture configuration is a complete main configuration with one
  # listener, 0.0.0.0:8080. It carries no `daemon off;` of its own, so the
  # directive is passed here — an in-file one would collide with it.
  start_service nginx -c "$SIMHOST_DIR/nginx.conf" -g 'daemon off;'
}

start_redis() {
  # Foreground (daemonize no) so redis-server is a child of this script and
  # dies with the container; no persistence, so it writes nothing into the
  # container's filesystem; bound to the loopback address, which is where the
  # topology fixture expects it.
  start_service redis-server \
    --daemonize no \
    --bind 127.0.0.1 \
    --port "$REDIS_PORT" \
    --save '' \
    --appendonly no \
    --dir /var/lib/redis
}

start_loggen() {
  # loggen.sh refuses to run without FLEETVIEW_HOST_NAME; it creates both log
  # files before its first line, so the tailer and the rotation find them.
  export FLEETVIEW_HOST_NAME="$HOST_NAME"
  start_service "$SIMHOST_DIR/loggen.sh"
}

# logrotate_loop drives the fixture rotation every 60 seconds. The configuration
# sets no schedule of its own: logrotate is run with -f so the cycle happens at a
# moment the test controls. A non-zero exit is logged and the loop continues, so
# one unlucky tick can never stop the rotation for the life of the container.
# The sleep is a child of this subshell rather than a foreground command, so the
# loop's TERM trap stops it at once instead of leaving an orphan asleep for the
# rest of the minute.
logrotate_loop() {
  local sleeper=""
  trap 'if [ -n "$sleeper" ]; then kill "$sleeper" 2>/dev/null || true; fi; exit 0' TERM INT
  while :; do
    sleep 60 &
    sleeper=$!
    wait "$sleeper" || true
    sleeper=""
    if [ "$shutdown_requested" -eq 1 ]; then
      return 0
    fi
    if ! logrotate -f -s "$LOGROTATE_STATE" "$SIMHOST_DIR/logrotate.conf"; then
      log "a logrotate cycle exited non-zero; the next cycle runs in 60 seconds"
    fi
  done
}

# Where one connection attempt's stderr lands, so the loop can report why the
# edge went down without blocking in a command substitution while the socket is
# still open.
EDGE_ERROR_FILE=/tmp/fleetview-edge-holder.err

# One attempt at the edge: connect, send one keep-alive request, then read until
# the peer closes the socket. The request goes out once per connection rather
# than every 30 s, because a reconnect each cycle could line up with the agent's
# 30-second sample and leave the edge missing at the moment it is read; nginx's
# keepalive_timeout (an hour, deploy/simhost/nginx.conf) is what keeps the
# socket established with one request. The text is single-quoted on purpose: its
# $1 and $2 are the arguments the inner bash is given, not this script's.
# shellcheck disable=SC2016
EDGE_HOLDER_SCRIPT='
  exec 3<>"/dev/tcp/$1/$2" || exit 1
  printf "GET /health HTTP/1.1\r\nHost: %s\r\nConnection: keep-alive\r\n\r\n" "$1" >&3 || exit 1
  while IFS= read -r _line <&3; do :; done
'

# edge_holder keeps one TCP connection from sim-host-a to sim-host-b:8080 open,
# which is the inter-host edge fixtures/topology-expected.json expects. One
# attempt runs at a time and blocks while the connection lives, so the edge
# carries a single established connection; when nginx closes it or the peer goes
# away, the next attempt reopens it within about a second. The connection is
# made by bash's /dev/tcp, the only socket client the image carries that holds
# the socket open — curl closes it as soon as it has read a response.
#
# This exists solely to produce the fixture's one edge: the topology snapshot
# reads it from the host's own connection table, and no product code is aware of
# it. The holder runs as a child of this subshell so the TERM trap stops the
# socket, not just the loop around it.
edge_holder() {
  log "holding the inter-host edge $EDGE_SOURCE_HOST -> $EDGE_TARGET_HOST:$EDGE_TARGET_PORT"
  local holder_pid="" sleeper_pid="" reported_failure=0 status reason
  trap 'if [ -n "$holder_pid" ]; then kill "$holder_pid" 2>/dev/null || true; fi
    if [ -n "$sleeper_pid" ]; then kill "$sleeper_pid" 2>/dev/null || true; fi
    rm -f "$EDGE_ERROR_FILE"
    exit 0' TERM INT
  while :; do
    bash -c "$EDGE_HOLDER_SCRIPT" fleetview-edge-holder \
      "$EDGE_TARGET_HOST" "$EDGE_TARGET_PORT" 2>"$EDGE_ERROR_FILE" &
    holder_pid=$!
    if wait "$holder_pid"; then status=0; else status=$?; fi
    holder_pid=""
    if [ "$shutdown_requested" -eq 1 ]; then
      return 0
    fi
    if [ "$status" -eq 0 ]; then
      # The peer closed a connection that had been established: reopen it.
      reported_failure=0
    elif [ "$reported_failure" -eq 0 ]; then
      # The state change is logged once per transition, not once per retry, so a
      # peer that stays away does not fill the log.
      reason=$(tr '\n' ' ' <"$EDGE_ERROR_FILE" 2>/dev/null || true)
      log "the held connection to $EDGE_TARGET_HOST:$EDGE_TARGET_PORT is down (${reason:-no reason reported}); retrying every second"
      reported_failure=1
    fi
    sleep 1 &
    sleeper_pid=$!
    wait "$sleeper_pid" || true
    sleeper_pid=""
  done
}

# ---------------------------------------------------------------------------
# The seeded workload container
# ---------------------------------------------------------------------------

# seed_workload_container makes sure this host's workload container exists on the
# outer Docker daemon and is running. A container carrying the name is started
# when it is not running and left alone when it is; a container is created only
# when none carries the name. The image is named with --pull=never, so the seed
# can never reach a registry: the image is the base this host's own image is
# built from and is on the daemon already.
#
# Nothing here may keep the simulated host from coming up. A missing socket, an
# absent image or any docker error is logged and the host continues without its
# seeded container, so the agent still starts and reports (plan 0.3.3: a host
# with no usable Docker daemon is a normal condition, not a fatal one).
seed_workload_container() {
  if [ ! -S "$DOCKER_SOCKET" ]; then
    log "no Docker socket at $DOCKER_SOCKET: the seeded workload container is not created and this host's container inventory stays empty"
    return 0
  fi

  if timeout "$DOCKER_SEED_TIMEOUT" docker container inspect "$workload_container" >/dev/null 2>&1; then
    running=$(timeout "$DOCKER_SEED_TIMEOUT" docker container inspect --format '{{.State.Running}}' "$workload_container" 2>/dev/null || true)
    if [ "$running" = "true" ]; then
      log "the seeded workload container $workload_container is already running"
      return 0
    fi
    if timeout "$DOCKER_SEED_TIMEOUT" docker start "$workload_container" >/dev/null 2>&1; then
      log "started the existing seeded workload container $workload_container"
    else
      log "the seeded workload container $workload_container exists but could not be started; this host continues without it"
    fi
    return 0
  fi

  if workload_id=$(timeout "$DOCKER_SEED_TIMEOUT" docker run \
      --detach \
      --name "$workload_container" \
      --label "fleetview.host=$HOST_NAME" \
      --pull=never \
      "$WORKLOAD_IMAGE" \
      /bin/sh -c "$WORKLOAD_COMMAND" \
      fleetview-workload "$HOST_NAME" 2>&1); then
    log "seeded the workload container $workload_container (${workload_id}, image $WORKLOAD_IMAGE, label fleetview.host=$HOST_NAME)"
  else
    # The daemon's error can span several lines; the log line stays one line.
    workload_error=$(printf '%s' "$workload_id" | tr '\n' ' ')
    log "could not seed the workload container $workload_container from image $WORKLOAD_IMAGE: $workload_error; this host continues without it"
  fi
  return 0
}

# remove_workload_container removes this host's seeded container by its exact
# name: `docker compose down` removes only the deploy compose project's own
# containers, and the seeded one is the host's own to clean up on the shared
# daemon. One `docker rm --force` is a single round trip and so fits the
# shutdown budget, where a stop followed by a remove could spend two timeouts;
# the exact name is the only match used, so a container another host or another
# stack seeded is never touched, and nothing is pruned. Every failure is logged
# and swallowed: the host is already on its way down.
remove_workload_container() {
  if [ -z "$workload_container" ] || [ ! -S "$DOCKER_SOCKET" ]; then
    return 0
  fi
  # An inspect first keeps a host that never seeded a container from logging a
  # failure on every stop; the daemon answers it locally in milliseconds.
  if ! timeout "$DOCKER_CLEANUP_TIMEOUT" docker container inspect "$workload_container" >/dev/null 2>&1; then
    return 0
  fi
  if timeout "$DOCKER_CLEANUP_TIMEOUT" docker rm --force "$workload_container" >/dev/null 2>&1; then
    log "removed the seeded workload container $workload_container"
    return 0
  fi
  log "could not remove the seeded workload container $workload_container; it stays on the shared daemon"
  return 0
}

# remove_deploy_compose_project brings down the compose project this host's
# deploys created on the outer daemon. The agent's deploy runner runs
# `docker compose -f <compose_file> up -d --no-deps <service>` there, and the
# COMPOSE_PROJECT_NAME exported to it is what decides the project, so the
# container and the network that deploy leaves are this host's own to remove
# when the host stops — nothing else will: `docker compose down` is not in the
# agent's verb allowlist, and the acceptance suite never shells out to docker.
# The project is named with -p rather than through the environment, so the
# project reached is the one exported above whatever COMPOSE_PROJECT_NAME the
# caller carries. No volume is removed: the fixture compose file declares none,
# and `make down` leaves the stack's own volumes behind too. Every failure is
# logged and swallowed: the host is already on its way down.
remove_deploy_compose_project() {
  local output=""
  if [ -z "$compose_project" ] || [ ! -S "$DOCKER_SOCKET" ]; then
    return 0
  fi
  if [ ! -f "$DEPLOY_COMPOSE_FILE" ]; then
    return 0
  fi
  if output=$(timeout "$DOCKER_COMPOSE_CLEANUP_TIMEOUT" docker compose \
    -p "$compose_project" -f "$DEPLOY_COMPOSE_FILE" \
    down --timeout 2 --remove-orphans 2>&1); then
    # A host nothing was deployed to has no project on the daemon: compose says
    # so with no output at all, and some versions with a warning naming it,
    # while still exiting 0. Nothing was removed, so that costs no log line.
    case "$output" in
    "" | *"No resource found to remove"*)
      return 0
      ;;
    esac
    log "brought down the deploy compose project $compose_project"
    return 0
  fi
  log "could not bring down the deploy compose project $compose_project; whatever it holds stays on the shared daemon"
  return 0
}

# ---------------------------------------------------------------------------
# The agent
# ---------------------------------------------------------------------------

start_agent() {
  # COMPOSE_PROJECT_NAME is inherited by the agent's deploy runner, which runs
  # `docker compose -f <compose_file> up -d --no-deps <service>` against the
  # outer daemon: the project name scopes that action to this simulated host,
  # as its own name plus its ULID prefix, so no other host of this stack and no
  # other stack sharing the daemon acts in the same project. It is also the name
  # remove_deploy_compose_project brings down when this host stops.
  log "starting $AGENT_BIN as $AGENT_USER (COMPOSE_PROJECT_NAME=$compose_project)"
  # setpriv execs the binary as the fleetview user with its supplementary
  # groups, so the process is the agent itself: `pgrep -x fleetview-agent`
  # matches it and SIGTERM reaches it directly. GOMEMLIMIT keeps the Go runtime
  # under the 50 MB resident target (plan 0.4.2); HOME is the state directory,
  # which the fleetview user owns and which git and a PTY shell can write to.
  setpriv --reuid="$AGENT_USER" --regid="$AGENT_USER" --init-groups \
    env HOME="$STATE_DIR" \
    GOMEMLIMIT=48MiB \
    COMPOSE_PROJECT_NAME="$compose_project" \
    "$AGENT_BIN" --config "$AGENT_CONFIG" &
  agent_pid=$!
}

# ---------------------------------------------------------------------------
# Signals
# ---------------------------------------------------------------------------

# on_signal only records the request: the supervisor is blocked in `wait -n`,
# which bash interrupts the moment a trapped signal lands, so the shutdown path
# runs immediately and does the signalling itself. Stopping the children from
# inside the trap would re-enter the trap on a second signal and would have to
# be repeated in every path that leaves main.
on_signal() {
  if [ "$shutdown_requested" -eq 0 ]; then
    log "received SIG$1: stopping the agent first, then the host's services"
  fi
  shutdown_requested=1
}

# name_of_pid maps a supervised pid back to the name it was started under, for
# the line that reports its exit. `wait -n` reports only the pid.
name_of_pid() {
  local target=$1 i
  for i in "${!child_pids[@]}"; do
    if [ "${child_pids[$i]}" = "$target" ]; then
      printf '%s' "${child_names[$i]}"
      return 0
    fi
  done
  printf '%s' "an untracked child"
}

# wait_for_exit waits up to $2 seconds for pid $1 to exit, four times a second so
# a prompt exit is noticed at once. It fails only when the process is still alive
# at the deadline. bash reaps its own background children as they exit, so
# `kill -0` stops succeeding as soon as the child is gone.
wait_for_exit() {
  local pid=$1 deadline=$2 waited=0
  while [ "$waited" -lt $((deadline * 4)) ]; do
    if ! kill -0 "$pid" 2>/dev/null; then
      return 0
    fi
    sleep 0.25
    waited=$((waited + 1))
  done
  ! kill -0 "$pid" 2>/dev/null
}

# stop_agent sends SIGTERM to the agent and gives it AGENT_DRAIN_SECONDS: the
# agent's own SIGTERM path drains for up to 10 s (plan 0.4.2), and the report and
# log batch it is in the middle of are what that time is for. The status it
# exits with is logged, not returned: the caller decides what the container
# itself exits with.
stop_agent() {
  local status=0
  if [ -z "$agent_pid" ]; then
    return 0
  fi
  if kill -0 "$agent_pid" 2>/dev/null; then
    log "sending SIGTERM to the agent (pid $agent_pid) and waiting up to ${AGENT_DRAIN_SECONDS}s for it to drain"
    kill -s TERM "$agent_pid" 2>/dev/null || true
    if ! wait_for_exit "$agent_pid" "$AGENT_DRAIN_SECONDS"; then
      log "the agent (pid $agent_pid) had not exited ${AGENT_DRAIN_SECONDS}s after SIGTERM; sending SIGKILL"
      kill -s KILL "$agent_pid" 2>/dev/null || true
    fi
  fi
  if wait "$agent_pid" 2>/dev/null; then status=0; else status=$?; fi
  log "reaped child agent (pid $agent_pid) status=$status"
  agent_pid=""
  return 0
}

# stop_children sends SIGTERM to every service and loop, waits up to
# CHILD_STOP_SECONDS for the set, KILLs whatever is left and reaps each one,
# logging the status it exited with. loggen.sh stops at the end of the line it
# is writing on its own trap, nginx and redis-server exit on SIGTERM, and the
# two loops kill the sleep they are in when theirs fires.
stop_children() {
  local i pid status alive waited=0
  for pid in "${child_pids[@]}"; do
    if kill -0 "$pid" 2>/dev/null; then
      kill -s TERM "$pid" 2>/dev/null || true
    fi
  done
  while [ "$waited" -lt $((CHILD_STOP_SECONDS * 4)) ]; do
    alive=0
    for pid in "${child_pids[@]}"; do
      if kill -0 "$pid" 2>/dev/null; then
        alive=1
      fi
    done
    if [ "$alive" -eq 0 ]; then
      break
    fi
    sleep 0.25
    waited=$((waited + 1))
  done
  for i in "${!child_pids[@]}"; do
    pid=${child_pids[$i]}
    if kill -0 "$pid" 2>/dev/null; then
      log "child ${child_names[$i]} (pid $pid) ignored SIGTERM; sending SIGKILL"
      kill -s KILL "$pid" 2>/dev/null || true
    fi
    if wait "$pid" 2>/dev/null; then status=0; else status=$?; fi
    log "reaped child ${child_names[$i]} (pid $pid) status=$status"
  done
  child_names=()
  child_pids=()
}

# shutdown is the one way out: the agent first with its drain, then the
# services, then what this host put on the outer daemon — the seeded workload
# container and the deploy compose project — and the container exits with the
# status the caller names. The whole path is bounded by AGENT_DRAIN_SECONDS (10
# s) plus CHILD_STOP_SECONDS (5 s) plus the workload container's inspect and
# remove (two DOCKER_CLEANUP_TIMEOUT, 10 s) plus
# DOCKER_COMPOSE_CLEANUP_TIMEOUT (10 s) — 35 s in the worst case — which is the
# window the compose service's stop_grace_period has to cover. The common path
# takes a couple of seconds: every child answers promptly, and a down of a
# project nothing was deployed to returns at once.
shutdown() {
  local want_status=${1:-0}
  if [ "$shutdown_done" -eq 1 ]; then
    return 0
  fi
  shutdown_done=1
  stop_agent
  stop_children
  remove_workload_container
  remove_deploy_compose_project
  log "stopped with status $want_status"
  exit "$want_status"
}

# on_exit stops whatever was started on any path that leaves main without going
# through shutdown — a die during start-up, for instance — so a half-started
# host never outlives the entrypoint, and takes what it may already have put on
# the outer daemon back off it. `exit` inside the trap re-enters it, so the
# guard flag is what makes the second pass a no-op.
on_exit() {
  local status=$?
  if [ "$shutdown_done" -eq 0 ]; then
    shutdown_done=1
    log "leaving with status $status before the host was fully started; stopping what was started"
    stop_agent
    stop_children
    remove_workload_container
    remove_deploy_compose_project
  fi
}

# supervise blocks until a stop signal arrives or any supervised child dies.
# `wait -n` returns as soon as one child terminates and reports both its pid and
# its status, and the trap on SIGTERM/SIGINT makes bash interrupt it at once, so
# no poll is needed to notice a signal.
#
# A child that exits on its own ends the container with a non-zero status — this
# container's stand-in for systemd noticing a dead service. Nothing is restarted
# on purpose: an acceptance check that kills a service has to see the host go
# down, not a host that keeps reporting after losing what it serves.
supervise() {
  local done_pid status name
  while :; do
    if [ "$shutdown_requested" -eq 1 ]; then
      return 0
    fi
    done_pid=""
    if wait -n -p done_pid; then status=0; else status=$?; fi
    if [ "$shutdown_requested" -eq 1 ]; then
      return 0
    fi
    if [ -z "$done_pid" ]; then
      # Nothing to attribute the return to: a `wait` that failed for a reason
      # other than a child exiting must not spin here forever.
      log "wait returned status=$status without naming a child; stopping the simulated host"
      shutdown "$((status == 0 ? 1 : status))"
    fi
    if [ "$done_pid" = "$agent_pid" ]; then
      log "child agent (pid $done_pid) exited status=$status; stopping the simulated host"
      # Already gone, so the shutdown path has nothing to signal or wait for.
      agent_pid=""
      shutdown "$status"
    fi
    name=$(name_of_pid "$done_pid")
    log "child $name (pid $done_pid) exited status=$status; stopping the simulated host"
    # A service that exits cleanly is still a host that lost the service it
    # serves, so the container reports a failure rather than a clean stop.
    shutdown "$((status == 0 ? 1 : status))"
  done
}

# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

main() {
  resolve_identity

  # Trapped before anything starts, so a stop that arrives while the host is
  # still coming up is acted on: the readiness poll checks shutdown_requested and
  # the EXIT trap stops whatever has been started by then.
  trap 'on_signal TERM' TERM
  trap 'on_signal INT' INT
  trap on_exit EXIT

  prepare_directories
  render_agent_config
  install_token
  grant_docker_socket_access

  start_loggen
  start_nginx
  start_redis
  wait_for_listener "$NGINX_PORT" nginx
  wait_for_listener "$REDIS_PORT" redis-server
  if [ "$shutdown_requested" -eq 1 ]; then
    shutdown 0
  fi

  start_service logrotate_loop
  if [ "$HOST_NAME" = "$EDGE_SOURCE_HOST" ]; then
    start_service edge_holder
  else
    log "topology peer disabled: only $EDGE_SOURCE_HOST holds the inter-host edge"
  fi

  # Seeded before the agent starts, so the agent's first report already carries
  # the container in its inventory.
  seed_workload_container

  start_agent
  # What the rendered configuration points the agent at, read back from the file
  # the agent reads, so the log line states the scenario actually in play.
  rendered_backend_url=$(sed -n 's|^[[:space:]]*backend_url:[[:space:]]*||p' "$AGENT_CONFIG" | head -n 1 || true)
  rendered_scenario=$(sed -n 's|^[[:space:]]*scenario:[[:space:]]*||p' "$AGENT_CONFIG" | head -n 1 || true)
  log "agent started pid=$agent_pid config=$AGENT_CONFIG backend=${rendered_backend_url:-unset} scenario=${rendered_scenario:-none}"
  log "simulated host $HOST_NAME is up (host id $HOST_ID, agent pid $agent_pid)"

  supervise
  shutdown 0
}

main
