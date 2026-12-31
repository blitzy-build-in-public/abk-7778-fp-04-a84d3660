# Fleetview simulated managed host image — the stand-in for a Linux server that
# runs the real agent (plan 0.4.1, 0.5.5, 0.10.1, 0.11.1).
#
# One image serves all three simulated hosts (sim-host-a, sim-host-b,
# sim-host-c) of deploy/compose/docker-compose.yml. Everything that differs per
# host — its ULID, its agent token, the control plane's row ids and the host
# name in its container label filter — arrives at container start from the seed
# volume and the compose environment, and deploy/simhost/entrypoint.sh renders
# it into the agent configuration. The image itself is host-agnostic and is
# built once.
#
# The build context is the repository root (the compose service sets
# `context: ../..`), so every COPY path below is relative to the repository
# root and .dockerignore keeps secrets, .git and build output out of it.
#
# Three simulation compromises, stated here so a reader learns them from the
# image rather than from a surprise (plan 0.10.1; docs/acceptance.md puts the
# first two beside what is real rather than simulated for the reviewer):
#
#   (a) Containers come from the OUTER Docker daemon through the mounted
#       /var/run/docker.sock, not from a daemon belonging to this host. Each
#       agent's docker.container_label_filter (deploy/simhost/agent.yaml) narrows
#       that shared daemon to fleetview.host=<host-name>, which is the stand-in
#       for the per-host daemon isolation a real fleet has: this host's own
#       seeded container carries that label and the stack's other containers do
#       not, though a daemon shared by several stacks shows a host every
#       container labelled for its own name, whichever stack seeded it.
#
#   (b) There is no systemd: tini is PID 1 and deploy/simhost/entrypoint.sh
#       starts the services. The agent consequently reports systemd: false with
#       an empty unit list, service discovery runs on process and
#       listening-port signatures, and every deployment target here takes the
#       compose path (`docker compose -f /srv/app/docker-compose.yml up -d
#       --no-deps demo`). The systemd paths — the unit inventory and the
#       `systemctl restart` a deployment performs — are covered by the agent's
#       Go unit tests against recorded `systemctl show` fixtures and are not
#       exercised by this image.
#
#   (c) Daemon-socket privilege is settled at container start, not at install
#       time. The image is host-agnostic and the mounted socket carries the
#       host's GID, which no build step can know, so this image has no docker
#       group and the agent's user joins one at container start:
#       entrypoint.sh creates or finds a group holding the socket's GID and adds
#       the fleetview user to it. A real host's deploy/agent/install.sh instead
#       adds fleetview to the host's own docker group at install time. In both
#       cases the socket itself is never widened.
#
# Two stages: the agent is compiled from agent/ exactly as `make agent` and
# agent/Dockerfile build it, then the debian:13.8-slim runtime carries the
# simulated host's services and the binary, user and configuration directory the
# real installer deploy/agent/install.sh creates on a managed host (plan 0.4.2,
# 0.10.1).

# The version stamped into the binary. Compose passes no build args, so this
# default is what an unqualified `docker compose build` compiles in and the agent
# prints `dev` rather than a fabricated version; a release build overrides it
# with --build-arg VERSION=<version>.
ARG VERSION=dev

# ---------------------------------------------------------------------------
# Stage 1: the real agent binary (golang:1.27.5-alpine3.25, plan 0.5.5)
# ---------------------------------------------------------------------------

FROM golang:1.27.5-alpine3.25 AS agent-build

# Redeclared inside the stage: an ARG declared before the first FROM is out of
# scope in a build stage.
ARG VERSION

WORKDIR /src/agent

# The module graph first: go.mod and go.sum alone invalidate the download layer,
# so editing agent source never re-fetches it.
COPY agent/go.mod agent/go.sum ./
RUN go mod download

# The module's sources. agent/cmd/fleetview-agent is the entry point the plan
# names (0.8.2).
COPY agent/ ./

# Exactly the flags agent/Dockerfile and `make agent` use (plan 0.4.2, 0.8.1):
# CGO_ENABLED=0 is what leaves the binary with no libc dependency — N2's "no
# runtime dependency on the host" — and GOOS/GOARCH pin the linux/amd64 target
# the plan asks for instead of inheriting it from the build host; -trimpath and
# -s -w keep build paths and symbol tables out so two builds of one VERSION
# produce the same bytes; -X main.version is what `fleetview-agent -version`,
# the hello frame and every report's agent_version carry.
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath \
      -ldflags "-s -w -X main.version=${VERSION}" \
      -o /out/fleetview-agent ./cmd/fleetview-agent

# ---------------------------------------------------------------------------
# Stage 2: the simulated host (debian:13.8-slim, plan 0.5.5)
# ---------------------------------------------------------------------------

FROM debian:13.8-slim

# The host-side packages the plan lists (0.5.5), in one layer with one apt-get
# update and the package index dropped again. Each one exists for a mechanism
# the acceptance suite exercises:
#   ca-certificates  https trust for the Docker apt repository below
#   git              the deployment fixture in /srv/app and its bare remote
#   nginx            the host's HTTP surface on 0.0.0.0:8080
#   redis-server     the host's second service on 127.0.0.1:6379
#   procps           ps/pgrep: the compose healthcheck's `pgrep -x
#                    fleetview-agent`, the agent's process inventory and the
#                    process-presence health checks
#   iproute2         ss: the socket table the agent reports and the
#                    entrypoint's own gate on each service's listening port
#   tini             PID 1 (plan 0.10.1)
#   logrotate        the real rename-and-create rotation cycle the fixture logs
#                    go through
#
# deploy/simhost/loggen.sh needs bash, coreutils (date, wc, sort, tail), sed and
# grep, and adds nothing: every one of them is in this set or in the base, and
# the script deliberately depends on no other tool — no jq, no Python.
#
# systemd-standalone-sysusers is installed first, alone, and it is the one
# package here beyond the plan's list. logrotate needs a cron implementation
# (cron-daemon-common), which depends on
# "systemd | systemd-standalone-sysusers | systemd-sysusers"; resolved in one
# transaction, apt takes the first alternative and installs the systemd manager,
# which would put /usr/bin/systemctl on a host plan 0.10.1 says has no systemd —
# and the agent's one-time probe is a PATH lookup for systemctl, so it would
# report systemd: true with no manager behind it. With the standalone sysusers
# tool providing that dependency first, the manager is never installed, no
# systemctl exists in this image, and compromise (b) above is true of the image
# rather than assumed about it.
RUN apt-get update \
 && apt-get install -y --no-install-recommends systemd-standalone-sysusers \
 && apt-get install -y --no-install-recommends \
      ca-certificates \
      git \
      nginx \
      redis-server \
      procps \
      iproute2 \
      tini \
      logrotate \
 && rm -rf /var/lib/apt/lists/*

# The Docker CLI and its compose plugin, from Docker's own apt repository: the
# deploy path of a simulated host restarts the fixture repository's compose
# service (plan 0.4.3, 0.10.1) through the mounted /var/run/docker.sock, so
# `docker` and `docker compose` have to exist here.
#
# This is the only remote fetch in the runtime stage besides the Debian mirrors
# (stage 1 has the Go module proxy). The downloader it needs is installed in
# this layer and purged in this layer, together with everything autoremove then
# drops, so no curl, wget or gnupg is left in the final image. The key is
# trusted through a signed-by keyring in /etc/apt/keyrings, which needs no
# dearmoring and therefore no gnupg. The suite comes from the base's own
# VERSION_CODENAME: on debian:13.8-slim that is trixie, and a base whose suite
# the repository does not carry fails here, at apt-get update, instead of being
# quietly substituted. A second apt-get update is unavoidable in this layer
# because the new source list can only be written once the downloader that
# fetches its key is installed.
RUN apt-get update \
 && apt-get install -y --no-install-recommends curl \
 && install -m 0755 -d /etc/apt/keyrings \
 && curl -fsSL https://download.docker.com/linux/debian/gpg \
      -o /etc/apt/keyrings/docker.asc \
 && chmod a+r /etc/apt/keyrings/docker.asc \
 && printf 'deb [arch=%s signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/debian %s stable\n' \
      "$(dpkg --print-architecture)" \
      "$(. /etc/os-release && printf '%s' "$VERSION_CODENAME")" \
      > /etc/apt/sources.list.d/docker.list \
 && apt-get update \
 && apt-get install -y --no-install-recommends \
      docker-ce-cli \
      docker-compose-plugin \
 && apt-get purge -y curl \
 && apt-get autoremove -y --purge \
 && rm -rf /var/lib/apt/lists/*

# The agent binary from the build stage, at the path a real host installs it to
# and the path deploy/simhost/entrypoint.sh starts and the compose healthcheck
# probes (plan 0.4.2).
COPY --from=agent-build /out/fleetview-agent /usr/local/bin/fleetview-agent

# The runtime inputs, at the paths deploy/simhost/entrypoint.sh and
# deploy/simhost/loggen.sh name:
#
#   /opt/fleetview/simhost/entrypoint.sh    starts the services and the agent
#   /opt/fleetview/simhost/agent.yaml       the configuration template it renders
#                                           into /etc/fleetview/agent.yaml
#   /opt/fleetview/simhost/nginx.conf       a whole nginx main configuration,
#                                           started with `-c`
#   /opt/fleetview/simhost/loggen.sh        the deterministic log writer
#   /opt/fleetview/simhost/logrotate.conf   driven every 60 seconds with `-f -s`
#   /opt/fleetview/simhost/seed-repo.sh     the git fixture, run below
#   /opt/fleetview/agent/install.sh         the real installer, run below and
#                                           kept as the record of the path it ran
#   /opt/fleetview/agent/agent.yaml.example the documented configuration
#   /usr/local/bin/entrypoint.sh            the entrypoint's own path, which the
#                                           ENTRYPOINT line below names
#   /opt/fleetview/fixtures/log-corpus.ndjson  loggen.sh's default CORPUS, the
#                                           lines it seeds both fixture logs from
#                                           and the numbering deploy/simhost/
#                                           agent.yaml refers to
#   /opt/fleetview/fixtures/scenarios/*.yaml   the five synthetic scenarios; the
#                                           agent configuration's synthetic block
#                                           plays steady.yaml from here and an
#                                           operator moves a host to another one by
#                                           editing it (plan 0.10.1, 0.10.2 row 4)
#
# The seventh file of deploy/simhost, the Dockerfile itself, is deliberately not
# copied: a build recipe inside the runtime image would serve nothing. Every
# other file of that directory is here.
COPY deploy/simhost/entrypoint.sh /opt/fleetview/simhost/entrypoint.sh
COPY deploy/simhost/agent.yaml /opt/fleetview/simhost/agent.yaml
COPY deploy/simhost/nginx.conf /opt/fleetview/simhost/nginx.conf
COPY deploy/simhost/loggen.sh /opt/fleetview/simhost/loggen.sh
COPY deploy/simhost/logrotate.conf /opt/fleetview/simhost/logrotate.conf
COPY deploy/simhost/seed-repo.sh /opt/fleetview/simhost/seed-repo.sh
COPY deploy/simhost/entrypoint.sh /usr/local/bin/entrypoint.sh
COPY deploy/agent/install.sh /opt/fleetview/agent/install.sh
COPY deploy/agent/agent.yaml.example /opt/fleetview/agent/agent.yaml.example
COPY fixtures/log-corpus.ndjson /opt/fleetview/fixtures/log-corpus.ndjson
COPY fixtures/scenarios/ /opt/fleetview/fixtures/scenarios/

# Every mode stated rather than inherited from the build context, in one place,
# all of it root-owned. 0644 on logrotate.conf is a precondition and not a
# detail: logrotate ignores a configuration that a group or anyone else can
# write — "error: Ignoring <file> because it is writable by group or others" —
# so the rotation loop would silently do nothing. The scripts are 0755 because
# entrypoint.sh execs them; the configuration files are 0644 because they are
# read and never written.
RUN chown -R root:root /opt/fleetview /usr/local/bin/entrypoint.sh \
 && chmod 0755 /usr/local/bin/fleetview-agent \
               /usr/local/bin/entrypoint.sh \
               /opt/fleetview/agent/install.sh \
               /opt/fleetview/simhost/*.sh \
 && chmod 0644 /opt/fleetview/simhost/agent.yaml \
               /opt/fleetview/simhost/nginx.conf \
               /opt/fleetview/simhost/logrotate.conf \
               /opt/fleetview/agent/agent.yaml.example \
               /opt/fleetview/fixtures/log-corpus.ndjson \
               /opt/fleetview/fixtures/scenarios/*.yaml

# The directories the scripts and the agent write to, created here and
# root-owned so the container starts with every path it needs already present:
# the container may start with the token volume mounted read-only, and this is
# what lets everything outside /var/lib/fleetview and /etc/fleetview stay
# unwritable by the agent's own user.
#   /var/log/fleetview   root-owned: loggen.sh writes and the rotation runs as
#                        root (logrotate.conf's stanza sets `su root root`)
#   /var/lib/fleetview   the agent's state directory — spool, tailer positions,
#                        config.effective.json — handed to fleetview by install.sh
#   /var/log/nginx       nginx's error and access logs (deploy/simhost/nginx.conf)
#   /var/run/fleetview   the agent's runtime directory
#   /var/lib/logrotate   the directory logrotate keeps its state file in; it
#                        exits 3 and rotates nothing when the directory is absent
#   /srv                 the git fixture's root
RUN install -d -m 0755 -o root -g root \
      /var/log/fleetview \
      /var/lib/fleetview \
      /var/log/nginx \
      /var/run/fleetview \
      /var/lib/logrotate \
      /srv

# Install the agent through the installer a real managed host runs (plan 0.4.2,
# 0.10.1): it creates the fleetview system user and group, /etc/fleetview
# (root:fleetview 0750), the state directory (fleetview:fleetview 0750) and
# settles /usr/local/bin/fleetview-agent at 0755 root:root. --no-unit and
# --no-start because there is no systemd to install a unit into and tini
# supervises the entrypoint instead.
#
# The configuration is the placeholder-carrying template, copied to the very
# path install.sh installs to: when --binary or --config names the destination
# itself, install.sh keeps the file in place and applies the mode and ownership
# — 0755 root:root for the binary, 0640 root:fleetview for the configuration,
# which is the mode the agent reads it at. deploy/simhost/entrypoint.sh renders
# those placeholders per host on the container's first start.
#
# No token, no endpoint and no credential is written by any of this: the agent
# token arrives at run time on the read-only seed volume and is installed at
# mode 0600 by the entrypoint (plan 0.4.7).
COPY deploy/simhost/agent.yaml /etc/fleetview/agent.yaml
RUN /opt/fleetview/agent/install.sh --no-unit --no-start \
      --binary /usr/local/bin/fleetview-agent \
      --config /etc/fleetview/agent.yaml

# The deployment fixture, built into the image rather than created at container
# start (plan 0.10.1, 0.10.2 row 7): a bare remote at /srv/git/demo.git whose
# main is one commit ahead of the clean checkout at /srv/app on branch main.
# seed-repo.sh pins the commit identities and dates, so every container of this
# image — and every rebuild of it — starts from the same two commit SHAs, which
# is what makes the deploy and rollback assertions exact; each container then
# moves only its own copy-on-write layer when a deploy resets HEAD.
# deploy/simhost/entrypoint.sh only verifies that /srv/app exists and fails
# loudly when it does not, so the fixture has to be part of the image.
#
# seed-repo.sh leaves /srv owned by root and world-readable, and writes its
# safe.directory exemptions into /root/.gitconfig, which the agent never reads:
# it runs as the fleetview user. A deploy runs `git fetch` and `git reset
# --hard` inside /srv/app, which writes the object store and the work tree, so
# the checkout is handed to fleetview outright, while the bare remote stays
# root-owned and readable enough for git-upload-pack to serve a fetch. Both
# fixture paths are also exempted from git's ownership check in the system
# configuration, which git honours whatever HOME the agent runs with.
RUN /opt/fleetview/simhost/seed-repo.sh \
 && chown -R fleetview:fleetview /srv/app \
 && git config --system --add safe.directory /srv/app \
 && git config --system --add safe.directory /srv/git/demo.git

# The resident-set ceiling the plan sets for the agent (N2, plan 0.4.2): the Go
# runtime keeps itself under 48 MiB against the 50 MB target.
# deploy/agent/fleetview-agent.service exports the same value for the systemd
# unit, and entrypoint.sh passes it to the agent it starts; declaring it here
# keeps a bare `fleetview-agent` run inside this image honest too.
ENV GOMEMLIMIT=48MiB

# No USER switch: tini's child is the entrypoint, which runs as root — it
# installs the token at 0600 for the fleetview user, writes the configuration
# root:fleetview, starts nginx, loggen.sh and the rotation loop as root, and
# drops only the agent itself to the fleetview user with setpriv, the way the
# systemd unit's User= does on a real host.
WORKDIR /opt/fleetview

# tini forwards the signal `docker stop` sends; the entrypoint then stops the
# agent first and gives it the 10 s drain its own SIGTERM path performs (plan
# 0.4.2), then the host's services.
STOPSIGNAL SIGTERM

# tini as PID 1 with the entrypoint as its single child (plan 0.10.1), in exec
# form: no shell sits between the signal and the process that handles it, so
# tini really is PID 1 and reaps every orphan this host's services leave.
#
# No CMD: the entrypoint takes no argument. No EXPOSE: the simulated hosts
# publish no port (plan 0.10.1) — nginx's 8080 and redis's 6379 are reached on
# the compose network by the co-located agent and, for the held
# sim-host-a -> sim-host-b:8080 edge, by the peer simulated host — so an EXPOSE
# would claim an intent the stack does not have. No HEALTHCHECK: the health
# signal of a simulated host is its agent's first accepted report, visible in
# GET /hosts (plan 0.10.1), and the compose service probes the agent process
# itself; a Docker-level probe here would be invented tooling asserting
# something the product already reports.
ENTRYPOINT ["/usr/bin/tini", "--", "/usr/local/bin/entrypoint.sh"]
