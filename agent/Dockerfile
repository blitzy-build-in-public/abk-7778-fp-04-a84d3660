# Fleetview host agent image: the static fleetview-agent binary on the Debian
# userspace a managed host provides (AAP §0.4.1, §0.4.2, §0.5.5, §0.11.1).
#
# THE BUILD CONTEXT IS agent/, NOT THE REPOSITORY ROOT. This file is the agent
# module's own Dockerfile, so every COPY path below is relative to agent/, and
# the agent directory is the only supported build context:
#
#   docker build -t fleetview-agent:dev agent/
#   docker build --build-arg VERSION=1.2.3 -t fleetview-agent:1.2.3 agent/
#
# `docker build -f agent/Dockerfile .` does not work: with the repository root
# as context the paths below would each need an `agent/` prefix, and the whole
# repository — including deploy/ and the fixture data — would enter the build
# context of an image that compiles one Go module.
#
# Two stages: golang:1.27.5-alpine3.25 compiles the binary (AAP §0.5.5 names
# that image as the agent build stage) and debian:13.8-slim runs it (the base
# the simulated hosts use, AAP §0.5.5, so the binary is exercised in the
# userspace it ships for).
#
# This image is the containerised counterpart of the release tarball `make
# agent` builds (binary, systemd unit, agent.yaml.example, install.sh). A real
# managed host installs that tarball through deploy/agent/install.sh (AAP
# §0.4.2); this image carries the binary alone and leaves configuration,
# identity and the service account to the deployment that starts it.

# The agent version stamped into main.version and reported in the hello frame
# and in every report (AAP §0.4.2). A bare `docker build` compiles in the "dev"
# default main.go carries; a release build overrides it with --build-arg.
ARG VERSION=dev

# ---------------------------------------------------------------------------
# Stage 1: the agent binary (golang:1.27.5-alpine3.25 is the AAP §0.5.5 tag)
# ---------------------------------------------------------------------------

FROM golang:1.27.5-alpine3.25 AS build

# Redeclared inside the stage: an ARG declared before the first FROM is out of
# scope in a build stage.
ARG VERSION

# The CA bundle the runtime stage copies below. The agent's only TLS need is
# verifying the control plane's https:// and wss:// endpoint (AAP §0.3.3), and
# debian:13.8-slim carries no trust store of its own. Fetching the bundle here,
# in the one stage that already talks to the network for the Go module proxy,
# keeps the runtime layer free of a package transaction.
RUN apk add --no-cache ca-certificates

WORKDIR /src

# go.mod and go.sum alone invalidate the download layer, so editing agent source
# never re-fetches the module graph. A go.sum that disagrees with the module
# graph fails here, at the cheapest point in the build, rather than halfway
# through compiling the module.
COPY go.mod go.sum ./
RUN go mod download \
 && go mod verify

# The module's sources, as directories rather than a hand-maintained file list,
# so a new package needs no Dockerfile edit. cmd/fleetview-agent is the entry
# point AAP §0.8.2 names.
COPY cmd ./cmd
COPY internal ./internal

# The cross-compile `make agent` runs, with AAP §0.4.2's flags verbatim:
# CGO_ENABLED=0 is what makes the binary independent of the host's libc, Python
# and package manager (AAP N2, §0.5.5); -trimpath keeps build paths out of the
# binary and makes two builds of the same VERSION produce the same bytes; -s -w
# drops the symbol and DWARF tables; -X main.version stamps the version. GOOS and
# GOARCH are pinned to the linux/amd64 target the plan asks for rather than
# inherited from the build host.
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath \
      -ldflags "-s -w -X main.version=${VERSION}" \
      -o /out/fleetview-agent ./cmd/fleetview-agent

# ---------------------------------------------------------------------------
# Stage 2: the runtime image (debian:13.8-slim, AAP §0.5.5)
# ---------------------------------------------------------------------------

FROM debian:13.8-slim

# Why this stage is debian:13.8-slim and not scratch, static binary or not: the
# agent is not a passive collector. It opens a PTY running the login shell its
# configuration names (internal/channel/pty.go), runs git and systemctl or
# docker compose as argv commands (internal/channel/deploy.go) and resolves the
# shell user through /etc/passwd — none of which exist on scratch, which would
# leave the browser terminal and the deploy path (AAP §0.1.1 F2 and F7,
# §0.4.3) unexercisable in this image.
#
# The userspace is all this stage adds; the managed host's services are not
# here on purpose. git, nginx, redis-server, procps, iproute2, tini, logrotate
# and the Docker CLI belong to deploy/simhost/Dockerfile (AAP §0.5.5), and
# duplicating any of them here would let the two images disagree about what a
# managed host provides.
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt

# The fixed path contract: /usr/local/bin/fleetview-agent, which is where
# deploy/agent/install.sh installs the binary on a real host (AAP §0.4.2), mode
# 0755 and root-owned as an installed binary is. deploy/simhost/Dockerfile and
# any containerised agent copy the binary from this path.
COPY --from=build /out/fleetview-agent /usr/local/bin/fleetview-agent
RUN chmod 0755 /usr/local/bin/fleetview-agent

# The resident-set ceiling the plan sets for the agent: <= 50 MB RSS with
# GOMEMLIMIT=48MiB (AAP N2, §0.4.2), the same value
# deploy/agent/fleetview-agent.service exports. The Go runtime reads it
# natively, so no code change and no build tag is involved.
ENV GOMEMLIMIT=48MiB

# No USER switch. The privileges the agent exercises are the ones the host
# administrator granted its account — docker group membership, read access to
# the configured log paths, permission to restart the configured units (AAP
# §0.4.3) — and which account holds them is the deployment's decision:
# deploy/agent/install.sh creates the fleetview user on a real host, a compose
# service sets it for a container. Switching user here would also strip every
# privilege either of them granted.
#
# No configuration and no secrets. /etc/fleetview/agent.yaml,
# /etc/fleetview/agent.token (mode 0600) and the /var/lib/fleetview state
# directory are written at run time by deploy/agent/install.sh on a real host or
# rendered per host by deploy/simhost/entrypoint.sh in the simulated fleet. A
# token or a backend URL baked into a layer would be a credential leak in the
# image and would make one image's configuration another host's (AAP §0.4.3,
# "Key and credential custody"), so this image carries neither and names no
# secret in any ARG or ENV.
#
# No EXPOSE: the agent listens on no port and both of its channels are outbound
# (AAP §0.4.1). No HEALTHCHECK: there is no listener to probe, and the agent's
# liveness is its report recency on the control plane, hosts.last_report_at
# (AAP §0.4.2), which a container-level probe would assert in place of the
# product.

# The binary as PID 1, taking the configuration path the systemd unit's
# ExecStart passes (deploy/agent/fleetview-agent.service), so `docker stop`'s
# SIGTERM reaches the agent directly and it drains and exits cleanly. CMD is
# cleared so the base image's default command cannot be appended as arguments to
# the entrypoint.
ENTRYPOINT ["/usr/local/bin/fleetview-agent", "-config", "/etc/fleetview/agent.yaml"]
CMD []
