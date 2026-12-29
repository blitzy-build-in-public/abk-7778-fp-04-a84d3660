# Fleetview simulated managed host image (plan 0.4.1, 0.5.5, 0.10.1).
#
# One image serves all three simulated hosts (sim-host-a, sim-host-b,
# sim-host-c) of deploy/compose/docker-compose.yml. Everything that differs per
# host — its ULID, its agent token and the control plane's row ids — arrives at
# container start from the seed volume and the compose environment, and
# deploy/simhost/entrypoint.sh renders it into the agent configuration. The
# image itself is host-agnostic and is built once.
#
# The build context is the repository root (the compose anchor sets
# `context: ../..`), so every COPY path below is relative to the repository
# root, and .dockerignore keeps secrets, .git and build output out of it.
#
# Two stages: the agent is compiled from agent/ exactly as `make agent` builds
# it, then installed into a debian:13.8-slim runtime through the same
# deploy/agent/install.sh path a real managed host uses (plan 0.4.2, 0.10.1).
# The runtime stage carries the simulated host's services as Debian packages and
# nothing else.

# The agent version stamped into the binary. compose passes no build args, so
# this default is what an unqualified `docker compose build` compiles in; a
# release build overrides it with --build-arg VERSION=<version>.
ARG VERSION=dev

# ---------------------------------------------------------------------------
# Stage 1: the real agent binary (golang:1.27.5-alpine3.25, plan 0.5.5)
# ---------------------------------------------------------------------------

FROM golang:1.27.5-alpine3.25 AS agent-build

ARG VERSION

WORKDIR /src/agent

# Module cache first: go.mod and go.sum alone invalidate the download layer, so
# editing agent source never re-fetches the module graph.
COPY agent/go.mod agent/go.sum ./
RUN go mod download

# The module's sources. agent/cmd/fleetview-agent is the entry point the plan
# names (0.8.2); the binary is a static build (CGO_ENABLED=0), which is what the
# alpine stage produces and what the debian runtime stage runs.
COPY agent/ ./
RUN CGO_ENABLED=0 go build -trimpath \
      -ldflags "-s -w -X main.version=${VERSION}" \
      -o /out/fleetview-agent ./cmd/fleetview-agent

# ---------------------------------------------------------------------------
# Stage 2: the simulated host (debian:13.8-slim, plan 0.5.5 line 568)
# ---------------------------------------------------------------------------

FROM debian:13.8-slim

# The host-side packages the plan lists, installed from Debian 13.8 (trixie)
# with --no-install-recommends so the image carries no dependency nobody asked
# for. Each one exists for a mechanism the acceptance suite exercises (0.5.5):
#   nginx          the host's HTTP surface on 8080 (deploy/simhost/nginx.conf)
#   redis-server   the host's second service on 127.0.0.1:6379
#   git            the deployment fixture in /srv/app and its remote
#   procps         pgrep/ps: the compose healthcheck runs `pgrep -x
#                  fleetview-agent` and the agent's inventory reads the process
#                  table
#   iproute2       ss/ip: socket and address facts, and the entrypoint's own
#                  readiness gate on each service's listening socket
#   tini           PID 1, because systemd is absent inside a container
#   logrotate      the real rotation cycle the fixture logs go through
#   ca-certificates, curl, gnupg
#                  https trust and the two tools the Docker apt repository below
#                  needs: the image that must carry the Docker CLI is the one
#                  that has to fetch and trust Docker's signing key first
# tini is also what makes signal forwarding to entrypoint.sh work: it reaps
# orphans and forwards SIGTERM/SIGINT to the entrypoint as PID 1.
#
# systemd-standalone-sysusers is installed FIRST, and on its own, because
# logrotate needs cron and cron's cron-daemon-common depends on
# "systemd | systemd-standalone-sysusers | systemd-sysusers". Resolved in one
# transaction apt picks the first alternative and installs the systemd manager,
# which would put /usr/bin/systemctl on the host: the agent's one-time probe is
# a PATH lookup for systemctl (internal/collector), so the simulated host would
# report systemd: true with no manager behind it, where plan 0.10.1 states these
# hosts report systemd: false because systemd is absent. With the standalone
# sysusers tool satisfying the dependency first, the systemd manager is never
# installed and no systemctl exists — the boundary plan 0.10.1 draws is then
# true of the image rather than assumed about it.
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      systemd-standalone-sysusers \
 && apt-get install -y --no-install-recommends \
      ca-certificates \
      git \
      nginx \
      redis-server \
      procps \
      iproute2 \
      tini \
      logrotate \
      curl \
      gnupg \
 && rm -rf /var/lib/apt/lists/*

# The Docker CLI and its compose plugin, from Docker's own apt repository: the
# deploy path of a simulated host restarts the fixture repository's compose
# service (plan 0.4.3, 0.10.1 — `docker compose -f <compose_file> up -d
# --no-deps <service>` through the mounted /var/run/docker.sock), so `docker`
# and `docker compose` have to exist in the image. The repository is trusted
# through a signed-by keyring rather than an apt key ID, and the suites'
# /var/lib/apt/lists is dropped again so the image carries no package index.
RUN install -m 0755 -d /etc/apt/keyrings \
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
 && rm -rf /var/lib/apt/lists/*

# The simulated host's own files. deploy/simhost/entrypoint.sh runs them by
# absolute path under /opt/fleetview/simhost:
#   nginx.conf      a complete nginx main configuration, started with `-c`
#   loggen.sh       the deterministic writer of /var/log/fleetview/*.log
#   logrotate.conf  driven by entrypoint.sh every 60 seconds with `-f -s`
#   seed-repo.sh    the git fixture, run below
#   agent.yaml      the agent configuration template entrypoint.sh renders
#   entrypoint.sh   starts the services and the agent, and forwards signals
#
# The modes are stated rather than inherited from the build context because
# logrotate refuses a configuration that group or world can write
# (deploy/simhost/logrotate.conf states this as a precondition): 0644 for the
# two configurations, 0755 for the three scripts.
COPY deploy/simhost/ /opt/fleetview/simhost/
RUN chown -R root:root /opt/fleetview \
 && chmod 0644 /opt/fleetview/simhost/nginx.conf \
               /opt/fleetview/simhost/logrotate.conf \
               /opt/fleetview/simhost/agent.yaml \
 && chmod 0755 /opt/fleetview/simhost/entrypoint.sh \
               /opt/fleetview/simhost/loggen.sh \
               /opt/fleetview/simhost/seed-repo.sh

# The fixtures the simulated host reads at runtime, at the paths it names:
# deploy/simhost/loggen.sh seeds its two log files from
# /opt/fleetview/fixtures/log-corpus.ndjson (its default CORPUS), and the agent
# configuration's synthetic block plays
# /opt/fleetview/fixtures/scenarios/steady.yaml (plan 0.10.1). Both are static
# test inputs, so they ship inside the image and never depend on the host the
# container runs on.
COPY fixtures/log-corpus.ndjson /opt/fleetview/fixtures/log-corpus.ndjson
COPY fixtures/scenarios/ /opt/fleetview/fixtures/scenarios/
RUN chown -R root:root /opt/fleetview/fixtures \
 && chmod 0755 /opt/fleetview/fixtures /opt/fleetview/fixtures/scenarios \
 && chmod 0644 /opt/fleetview/fixtures/log-corpus.ndjson \
               /opt/fleetview/fixtures/scenarios/*.yaml

# Install the agent through the installer a real host runs (plan 0.4.2,
# 0.10.1): install.sh creates the fleetview system user and group, /etc/fleetview
# (root:fleetview 0750), the state directory /var/lib/fleetview
# (fleetview:fleetview 0750) and the binary at /usr/local/bin/fleetview-agent.
# --no-unit and --no-start because this image has no systemd and tini supervises
# the entrypoint instead. install.sh names /etc/fleetview/agent.yaml as its
# destination itself, which is how it is run here: the template is already at
# that path, so the installer takes it in place, owns it root:fleetview and
# sets it to 0640 — the mode the agent reads. entrypoint.sh re-renders that file
# per host on every container start from the pristine copy in
# /opt/fleetview/simhost/agent.yaml. The build-time binary and installer are
# removed again: the installed binary is the one at /usr/local/bin.
COPY --from=agent-build /out/fleetview-agent /opt/fleetview/fleetview-agent
COPY deploy/agent/install.sh /opt/fleetview/install.sh
COPY deploy/simhost/agent.yaml /etc/fleetview/agent.yaml
RUN chmod 0755 /opt/fleetview/install.sh \
 && /opt/fleetview/install.sh --no-unit --no-start \
      --binary /opt/fleetview/fleetview-agent \
      --config /etc/fleetview/agent.yaml \
 && rm -f /opt/fleetview/fleetview-agent /opt/fleetview/install.sh

# The deployment fixture: a bare remote at /srv/git/demo.git whose main is two
# commits ahead of the clean checkout at /srv/app on branch main (plan 0.10.1,
# 0.10.2 row 7). It is built at image build time, so every container of every
# simulated host starts from the same two commit SHAs — the deploy and rollback
# assertions name them — and gets its own private copy of the trees through the
# image layers, so one host's deploy cannot move another host's checkout.
#
# seed-repo.sh records its safe.directory exemptions in /root/.gitconfig, which
# the agent never reads: it runs as the unprivileged fleetview user. The two
# fixes below make the same fixture usable by that user. /srv/app is given to
# fleetview outright, because a deploy runs `git fetch` and `git reset --hard`
# in it, which write the object store and the work tree; /srv/git/demo.git stays
# root-owned and world-readable (seed-repo.sh ends with `chmod -R a+rX /srv`),
# which is enough for git-upload-pack to serve a fetch, and it is exempted from
# git's ownership check in the system configuration so the agent's
# `git -C /srv/app fetch origin` works whatever HOME it runs with.
RUN /opt/fleetview/simhost/seed-repo.sh \
 && chown -R fleetview:fleetview /srv/app \
 && git config --system --add safe.directory /srv/app \
 && git config --system --add safe.directory /srv/git/demo.git

# The two sockets a simulated host serves on the compose network. Nothing is
# published to the host: the compose service publishes no ports (plan 0.10.1),
# and the ports are reached by the co-located agent and, for the held
# sim-host-a -> sim-host-b:8080 edge, by the peer simulated host.
EXPOSE 8080 6379

# tini as PID 1 (plan 0.10.1) and the entrypoint as its single child. exec form,
# so tini is the process that receives `docker stop`'s SIGTERM and forwards it
# to entrypoint.sh, which forwards it to the agent and the services.
ENTRYPOINT ["/usr/bin/tini", "--", "/opt/fleetview/simhost/entrypoint.sh"]
