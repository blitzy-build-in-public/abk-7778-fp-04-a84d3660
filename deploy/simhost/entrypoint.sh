#!/bin/sh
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
#   identity       /seed/<host-name>.host_id and /seed/<host-name>.token are
#                  what the seed job wrote. The token is copied to the agent's
#                  token_file at mode 0600; the host id replaces the placeholder
#                  of the same name in the configuration template.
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
#   compose name   COMPOSE_PROJECT_NAME is exported to the agent, so the deploy
#                  runner's `docker compose -f <compose_file> up -d --no-deps
#                  <service>` (plan 0.4.3) acts inside this host's own project on
#                  the shared daemon instead of colliding with another host's.
#
# Signals. SIGTERM and SIGINT are trapped and forwarded to the agent and to
# every service; the script then reaps them and exits 0, so `docker stop` is
# clean and the agent receives the SIGTERM it drains on. If the agent exits on
# its own, the script stops the rest and exits with the agent's status, which is
# what makes the compose restart policy bring the container back. Either way the
# seeded workload container is stopped and removed from the outer daemon on the
# way out, by its exact name: `docker compose down` removes only the compose
# project's own containers, and the seeded one sits outside every project on the
# shared daemon.

set -eu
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
NGINX_PORT=8080
REDIS_PORT=6379
EDGE_SOURCE_HOST=sim-host-a
EDGE_TARGET_HOST=sim-host-b
EDGE_TARGET_PORT=8080
# How long a listener may take to appear before the container gives up, and how
# long a stopped child may take to exit before it is killed.
READY_ATTEMPTS=20
REAP_ATTEMPTS=10

HOST_NAME=""
HOST_ID=""
TOKEN=""
workload_container=""
agent_pid=""
child_pids=""
shutdown_requested=0

stamp() { date -u +%Y-%m-%dT%H:%M:%SZ; }
log() { printf '%s [%s] entrypoint: %s\n' "$(stamp)" "${HOST_NAME:-unset}" "$*"; }
die() {
  printf '%s [%s] entrypoint: FATAL: %s\n' "$(stamp)" "${HOST_NAME:-unset}" "$*" >&2
  exit 1
}

# ---------------------------------------------------------------------------
# Identity: the host name, its ULID and its agent token
# ---------------------------------------------------------------------------

resolve_identity() {
  if [ -z "${FLEETVIEW_HOST_NAME:-}" ]; then
    die "FLEETVIEW_HOST_NAME is not set. The compose service sets it to the simulated host's name (sim-host-a, sim-host-b or sim-host-c): the seed volume's file names, the rendered agent configuration and the container label filter are all derived from it."
  fi
  HOST_NAME=$FLEETVIEW_HOST_NAME

  # The name reaches a file name under /seed, a Docker label value and a sed
  # substitution below, so it is restricted to plain host-name characters.
  case "$HOST_NAME" in
  *[!A-Za-z0-9._-]*)
    die "FLEETVIEW_HOST_NAME '$HOST_NAME' is not a plain host name: letters, digits, '.', '_' and '-' only"
    ;;
  esac

  host_id_file="$SEED_DIR/$HOST_NAME.host_id"
  token_source="$SEED_DIR/$HOST_NAME.token"
  [ -r "$host_id_file" ] ||
    die "the seed volume has no readable host id at $host_id_file. The seed job writes /seed/<host-name>.host_id and /seed/<host-name>.token, and a simulated host starts only after that job exits successfully."
  [ -r "$token_source" ] ||
    die "the seed volume has no readable agent token at $token_source. The seed job writes /seed/<host-name>.host_id and /seed/<host-name>.token, and a simulated host starts only after that job exits successfully."

  # Both files hold one line. The trailing newline `cat` strips is not part of
  # either value, and the character classes reject anything a placeholder or a
  # truncated file could leave behind: the host id is a ULID (digits and
  # letters) and the token is opaque base64/URL-safe text.
  HOST_ID=$(cat "$host_id_file")
  case "$HOST_ID" in
  '' | *[!0-9A-Za-z]*)
    die "the host id in $host_id_file is not a ULID: it must be the one-line host id the seed job wrote"
    ;;
  esac

  # The name of the workload container this host seeds on the outer daemon: the
  # host's name plus the first 12 characters of its ULID. The ULID is issued per
  # seeded stack, so this host's container stays apart from the same-named host
  # of any other stack sharing the daemon, and a restart of this container finds
  # the container it seeded before rather than creating a second.
  workload_container="fleetview-workload-$HOST_NAME-$(printf '%.12s' "$HOST_ID")"

  TOKEN=$(cat "$token_source")
  case "$TOKEN" in
  '' | *[!A-Za-z0-9+/=_.-]*)
    die "the agent token in $token_source is empty or holds characters outside the token alphabet; the value itself is never printed"
    ;;
  esac
  # The value is not needed again: install_token copies the file verbatim.
  unset TOKEN

  # The control plane's row ids for this host. The agent tags every log batch
  # with log_sources.id and matches a deploy request against
  # deployment_targets.id, and the backend resolves both against the rows the
  # seed job created for this host alone, so these ids are per host and cannot
  # be derived from the image. The mapping is the seed's insertion order: hosts
  # in sim-host-a, sim-host-b, sim-host-c order, each host's two log sources
  # (app then access) and one deployment target. A name outside this table has
  # no ids to render, so it stops here rather than running with another host's.
  case "$HOST_NAME" in
  sim-host-a)
    log_source_app_id=1
    log_source_access_id=2
    deployment_target_id=1
    ;;
  sim-host-b)
    log_source_app_id=3
    log_source_access_id=4
    deployment_target_id=2
    ;;
  sim-host-c)
    log_source_app_id=5
    log_source_access_id=6
    deployment_target_id=3
    ;;
  *)
    die "no control-plane row ids are recorded for host '$HOST_NAME'. deploy/simhost/entrypoint.sh maps each seeded host name to its log_sources.id and deployment_targets.id rows; add the host's ids there."
    ;;
  esac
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

# install_token copies the host's token from the seed volume to the path the
# agent configuration names, at mode 0600 for the fleetview user (plan 0.4.2).
# The bytes are copied verbatim: the agent trims the file when it reads it.
install_token() {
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

# start_service launches "$@" in the background and records its pid as one of
# the children the signal handler forwards to.
start_service() {
  "$@" &
  started_pid=$!
  child_pids="$child_pids $started_pid"
  log "started $1 (pid $started_pid)"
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
    if ss -ltnH "sport = :$waiting_port" 2>/dev/null | grep -q .; then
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
logrotate_loop() {
  while :; do
    sleep 60
    if [ "$shutdown_requested" -eq 1 ]; then
      return 0
    fi
    if ! logrotate -f -s "$LOGROTATE_STATE" "$SIMHOST_DIR/logrotate.conf"; then
      log "a logrotate cycle exited non-zero; the next cycle runs in 60 seconds"
    fi
  done
}

# edge_holder keeps one TCP connection from sim-host-a to sim-host-b:8080 open,
# which is the inter-host edge fixtures/topology-expected.json expects. One
# attempt runs at a time and blocks while the connection lives, so the edge
# carries a single established connection; when nginx closes it (its
# keepalive_timeout is an hour) or the peer goes away, the next attempt
# re-opens it. The connection is made by bash's /dev/tcp, which is the only
# socket client the image carries beyond curl, and curl would drop the
# connection as soon as it had read a response.
edge_holder() {
  log "holding the inter-host edge $EDGE_SOURCE_HOST -> $EDGE_TARGET_HOST:$EDGE_TARGET_PORT"
  reported_failure=0
  while :; do
    if failure=$(bash -c '
      exec 3<>"/dev/tcp/$1/$2" || exit 1
      printf "GET /health HTTP/1.1\r\nHost: %s\r\nConnection: keep-alive\r\n\r\n" "$1" >&3 || exit 1
      while IFS= read -r _line <&3; do :; done
    ' fleetview-edge-holder "$EDGE_TARGET_HOST" "$EDGE_TARGET_PORT" 2>&1); then
      # The connection was established and has now been closed by the peer:
      # the next attempt re-opens it immediately.
      reported_failure=0
    elif [ "$reported_failure" -eq 0 ]; then
      log "the held connection to $EDGE_TARGET_HOST:$EDGE_TARGET_PORT is down ($failure); retrying every 5 seconds"
      reported_failure=1
    fi
    if [ "$shutdown_requested" -eq 1 ]; then
      return 0
    fi
    sleep 5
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

# remove_workload_container stops and removes this host's seeded container by its
# exact name: `docker compose down` removes only the compose project's own
# containers, and the seeded one is the host's own to clean up on the shared
# daemon. The exact name is the only match used, so a container another host or
# another stack seeded is never touched, and nothing is pruned. Every failure is
# logged and swallowed: the host is already on its way down.
remove_workload_container() {
  if [ -z "$workload_container" ] || [ ! -S "$DOCKER_SOCKET" ]; then
    return 0
  fi
  if ! timeout "$DOCKER_CLEANUP_TIMEOUT" docker container inspect "$workload_container" >/dev/null 2>&1; then
    return 0
  fi
  if timeout "$DOCKER_CLEANUP_TIMEOUT" docker stop --time 3 "$workload_container" >/dev/null 2>&1 &&
    timeout "$DOCKER_CLEANUP_TIMEOUT" docker rm "$workload_container" >/dev/null 2>&1; then
    log "stopped and removed the seeded workload container $workload_container"
    return 0
  fi
  if timeout "$DOCKER_CLEANUP_TIMEOUT" docker rm --force "$workload_container" >/dev/null 2>&1; then
    log "removed the seeded workload container $workload_container with a forced stop"
    return 0
  fi
  log "could not remove the seeded workload container $workload_container; it stays on the shared daemon"
  return 0
}

# ---------------------------------------------------------------------------
# The agent
# ---------------------------------------------------------------------------

start_agent() {
  # COMPOSE_PROJECT_NAME is inherited by the agent's deploy runner, which runs
  # `docker compose -f <compose_file> up -d --no-deps <service>` against the
  # outer daemon: the project name scopes that action to this simulated host.
  compose_project="fleetview-$HOST_NAME"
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

on_signal() {
  shutdown_requested=1
  log "received SIG$1: forwarding it to the agent and the services"
  if [ -n "$agent_pid" ]; then
    kill -s TERM "$agent_pid" 2>/dev/null || true
  fi
  stop_children
}

stop_children() {
  for pid in $child_pids; do
    kill -s TERM "$pid" 2>/dev/null || true
  done
}

# reap_children waits a bounded time for the children to exit after SIGTERM and
# kills whatever is left, so `docker stop` finishes inside its grace period.
reap_children() {
  waited=0
  while [ "$waited" -lt "$REAP_ATTEMPTS" ]; do
    alive=0
    for pid in $child_pids; do
      if kill -0 "$pid" 2>/dev/null; then
        alive=1
      fi
    done
    if [ "$alive" -eq 0 ]; then
      break
    fi
    waited=$((waited + 1))
    sleep 1
  done
  for pid in $child_pids; do
    if kill -0 "$pid" 2>/dev/null; then
      log "child $pid did not exit after SIGTERM; sending SIGKILL"
      kill -s KILL "$pid" 2>/dev/null || true
    fi
    wait "$pid" 2>/dev/null || true
  done
}

# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

main() {
  resolve_identity

  # Trapped before anything starts, so a stop that arrives while the host is
  # still coming up is forwarded to whatever has been started by then.
  trap 'on_signal TERM' TERM
  trap 'on_signal INT' INT

  prepare_directories
  render_agent_config
  install_token
  grant_docker_socket_access

  start_loggen
  start_nginx
  start_redis
  wait_for_listener "$NGINX_PORT" nginx
  wait_for_listener "$REDIS_PORT" redis-server
  # A stop signal that arrived while the host was still coming up ends the
  # startup here and takes the ordinary shutdown path below.
  if [ "$shutdown_requested" -eq 1 ]; then
    reap_children
    remove_workload_container
    log "stopped"
    exit 0
  fi

  start_service logrotate_loop
  if [ "$HOST_NAME" = "$EDGE_SOURCE_HOST" ]; then
    start_service edge_holder
  fi

  # Seeded before the agent starts, so the agent's first report already carries
  # the container in its inventory.
  seed_workload_container

  start_agent
  log "simulated host $HOST_NAME is up (host id $HOST_ID, agent pid $agent_pid)"

  # The agent is the process that makes this a monitored host, so its exit is
  # the container's exit. `wait` returns early when a trapped signal arrives;
  # shutdown_requested tells the two cases apart.
  agent_status=0
  while :; do
    if [ "$shutdown_requested" -eq 1 ]; then
      break
    fi
    if wait "$agent_pid"; then
      agent_status=0
    else
      agent_status=$?
    fi
    if [ "$shutdown_requested" -eq 1 ]; then
      break
    fi
    log "the agent exited with status $agent_status; stopping the simulated host's other processes"
    stop_children
    reap_children
    remove_workload_container
    exit "$agent_status"
  done

  reap_children
  remove_workload_container
  log "stopped"
  exit 0
}

main
