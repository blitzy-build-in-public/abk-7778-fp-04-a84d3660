# Fleetview host agent image: the agent binary built from agent/ and installed
# the way a managed host installs it (plan 0.4.2, 0.8.1, 0.9.1, 0.11.1).
#
# It is the packaging counterpart of `make agent`: the same static binary, the
# same deploy/agent/install.sh and the same agent.yaml.example, laid down in the
# paths the systemd unit and the simulated hosts use (plan 0.4.2, 0.10.1).
#
# The build context is the repository root, as it is for backend/Dockerfile and
# deploy/simhost/Dockerfile (the compose anchors set `context: ../..`), so every
# COPY path below is relative to the repository root, and the root .dockerignore
# keeps secrets, .git and build output out of the context.
#
#   docker build -f agent/Dockerfile -t fleetview-agent:dev .
#   docker build -f agent/Dockerfile --build-arg VERSION=<version> -t fleetview-agent:<version> .
#
# Two stages: the agent is compiled on golang:1.27.5-alpine3.25 (plan 0.5.5) and
# then installed into debian:13.8-slim (plan 0.5.5) through install.sh. The
# runtime stage carries the CA trust store the agent's HTTPS client verifies
# against and nothing else.

# The agent version stamped into the binary. A bare `docker build` compiles in
# this default, the same dev `make agent` falls back to when git cannot describe
# the checkout; a release build overrides it with --build-arg VERSION=<version>.
ARG VERSION=dev

# ---------------------------------------------------------------------------
# Stage 1: the agent binary (golang:1.27.5-alpine3.25, plan 0.5.5)
# ---------------------------------------------------------------------------

FROM golang:1.27.5-alpine3.25 AS agent-build

ARG VERSION

WORKDIR /src/agent

# Module cache first: go.mod and go.sum alone invalidate the download layer, so
# editing agent source never re-fetches the module graph. go.sum is verified
# against the module cache before any source is compiled.
COPY agent/go.mod agent/go.sum ./
RUN go mod download \
 && go mod verify

# The module's sources. agent/cmd/fleetview-agent is the entry point the plan
# names (0.8.2). The build is the cross-compile `make agent` runs (plan 0.4.2):
# CGO_ENABLED=0 with GOOS=linux GOARCH=amd64 yields a static binary that needs
# no libc, no Python and no package manager at runtime (plan 0.5.5). -trimpath
# keeps build paths out of the binary and -X main.version stamps the version the
# agent reports in its hello frame and in every report.
COPY agent/ ./
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath \
      -ldflags "-s -w -X main.version=${VERSION}" \
      -o /out/fleetview-agent ./cmd/fleetview-agent

# ---------------------------------------------------------------------------
# Stage 2: the runtime image (debian:13.8-slim, plan 0.5.5)
# ---------------------------------------------------------------------------

FROM debian:13.8-slim

# Why this stage is debian:13.8-slim and not scratch, even though the binary is
# static: the agent reports the host's OS from /etc/os-release (gopsutil
# host.Info in internal/collector), and its PTY sessions run the shell the
# installed configuration names (/bin/bash, with /bin/sh alongside it). The image
# runs the agent alone, with no service manager behind it.
#
# ca-certificates is the one package this stage adds: the agent accepts an
# https:// backend_url (plan 0.9.2) and its HTTP client verifies the control
# plane against the system trust store, which the bare debian:13.8-slim image
# carries nothing of. --no-install-recommends because no recommends entry is
# used at runtime, and the apt lists are dropped again so the image carries no
# package index.
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      ca-certificates \
 && rm -rf /var/lib/apt/lists/*

# Install the agent through the installer a real host runs, exactly as the
# simulated hosts do (plan 0.4.2, 0.10.1): install.sh creates the fleetview
# group and system user, /etc/fleetview (root:fleetview 0750) and the state
# directory /var/lib/fleetview (fleetview:fleetview 0750), installs the binary at
# /usr/local/bin/fleetview-agent (mode 0755) and writes /etc/fleetview/agent.yaml
# (root:fleetview 0640) verbatim from the configuration it is handed.
# --no-unit and --no-start because the container has no systemd: the agent is
# the entrypoint, in the foreground. agent.yaml.example is the configuration
# installed: it carries every key the strict decoder accepts, and the agent reads
# its one-time token from the token_file path it names. The staging directory is
# removed again, the installed binary being the one at /usr/local/bin.
COPY --from=agent-build /out/fleetview-agent /opt/fleetview/fleetview-agent
COPY deploy/agent/install.sh /opt/fleetview/install.sh
COPY deploy/agent/agent.yaml.example /opt/fleetview/agent.yaml
RUN chmod 0755 /opt/fleetview/install.sh \
 && /opt/fleetview/install.sh --no-unit --no-start \
      --binary /opt/fleetview/fleetview-agent \
      --config /opt/fleetview/agent.yaml \
 && rm -rf /opt/fleetview

# The ceiling the plan sets for the agent's resident set: target RSS <= 50 MB
# with GOMEMLIMIT=48MiB (plan 0.4.2), the same value the systemd unit exports.
ENV GOMEMLIMIT=48MiB

# Unprivileged, as the unit runs it: User=fleetview, Group=fleetview.
USER fleetview

# The binary as PID 1 with the configuration path the unit's ExecStart passes
# (deploy/agent/fleetview-agent.service), so `docker stop`'s SIGTERM reaches the
# agent directly and it shuts down cleanly.
ENTRYPOINT ["/usr/local/bin/fleetview-agent"]
CMD ["--config", "/etc/fleetview/agent.yaml"]
