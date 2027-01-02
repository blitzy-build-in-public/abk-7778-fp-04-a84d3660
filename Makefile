# Fleetview local stack and toolchain entry points.
#
# This Makefile is the entry point the README documents. From a clean checkout the
# whole product comes up with
#
#   cp .env.example .env && make up
#
# `make up` builds the agent, the SPA and the backend image, brings up the eight
# long-running services, runs the seed job and leaves the dashboard at the URL
# FLEETVIEW_PUBLIC_URL names in .env (http://localhost:8000 unless that key has
# been moved). `make verify` runs the end-to-end acceptance suite against that
# running stack. `make` with no target runs `up`.

.DEFAULT_GOAL := up

# The project name scopes the containers, the network, the volumes and the built
# image tags, so a second stack on one host stays apart from the first:
#   COMPOSE_PROJECT_NAME=fleetview-2 make up
#   make up PROJECT=fleetview-2
# It is exported under the name compose itself reads, which keeps the compose
# command line below exactly the one the plan documents.
COMPOSE_PROJECT_NAME ?= fleetview
PROJECT ?= $(COMPOSE_PROJECT_NAME)
export COMPOSE_PROJECT_NAME := $(PROJECT)

COMPOSE ?= docker compose
COMPOSE_FILE ?= deploy/compose/docker-compose.yml
ENV_FILE ?= .env
# The compose file lives under deploy/compose/, so compose would look for
# deploy/compose/.env on its own. The environment file is passed explicitly, as
# `.env.example`'s local-stack section documents, so one .env at the repository
# root serves the whole stack — `up`, `down`, `seed` and `verify` alike.
COMPOSE_CMD = $(COMPOSE) -f $(COMPOSE_FILE) --env-file $(ENV_FILE)

GO ?= go
GOFMT ?= gofmt
# The backend and end-to-end suites run under a repository-local .venv when
# there is one and under python3 on PATH otherwise; override with
#   make test PYTHON=/path/to/python
PYTHON ?= $(if $(wildcard .venv/bin/python),.venv/bin/python,python3)
# pytest runs through the interpreter's module entry point, which is the form
# that resolves backend/pyproject.toml from backend/ and tests/e2e/pytest.ini
# from the repository root. An interpreter with no pytest module falls back to
# the pytest binary on PATH.
PYTEST ?= $(shell $(PYTHON) -c "import pytest" >/dev/null 2>&1 && echo "$(PYTHON) -m pytest" || echo pytest)

# The eight long-running services, each with a healthcheck in the compose file.
# The seed job is checked separately: its health signal is its exit code, not a
# healthcheck.
SERVICES ?= postgres influxdb backend mailpit slackstub sim-host-a sim-host-b sim-host-c
# How many seconds `make verify` waits for those services to become healthy, and
# then for the published health signals to answer:
#   make verify STACK_WAIT=180
STACK_WAIT ?= 90

# The agent's -X main.version. 1.0.0 is the agent_version the plan's report
# example carries; `make agent VERSION=<tag>` overrides it for a release.
VERSION ?= 1.0.0
DIST ?= dist

# What `make verify` hands to pytest, so one feature module can be re-run on its
# own: make verify E2E_PATHS=tests/e2e/test_logs.py
E2E_PATHS ?= tests/e2e
E2E_MARK ?= e2e

# Read one key out of the environment file, so every URL this Makefile prints or
# probes follows a stack whose published host ports were moved instead of sending
# the operator to another stack's dashboard. Before the first `make up` has
# created $(ENV_FILE) the template is read: it carries the same keys at their
# defaults.
ENV_SOURCE = $(if $(wildcard $(ENV_FILE)),$(ENV_FILE),.env.example)
env_get = $(shell sed -n 's/^$(1)=//p' $(ENV_SOURCE) 2>/dev/null | tail -n 1 | tr -d '\r')
# Each URL may also be given on the command line:
#   make up DASHBOARD_URL=http://host:8000
DASHBOARD_URL ?= $(or $(strip $(call env_get,FLEETVIEW_PUBLIC_URL)),http://localhost:8000)
MAILPIT_URL ?= http://localhost:$(or $(strip $(call env_get,FLEETVIEW_MAILPIT_HTTP_HOST_PORT)),8025)
SLACKSTUB_URL ?= http://localhost:$(or $(strip $(call env_get,FLEETVIEW_SLACKSTUB_HOST_PORT)),8099)

.PHONY: up down seed verify agent test lint fmt

# An existing .env is never overwritten: a target with no prerequisites is
# rebuilt only when it is missing, so this bootstraps the file on a clean
# checkout and leaves an operator's own values alone afterwards.
$(ENV_FILE):
	@echo "Creating $@ from .env.example"
	@echo "  $@ holds local placeholder credentials and ports; review it before any non-local use."
	cp .env.example $@

# Compose builds the images (the simulated hosts' agent, and the backend image
# whose Node stage builds the SPA), starts postgres and influxdb and waits for
# them to be healthy, starts the backend and waits for it, and starts the three
# simulated hosts only once the one-shot seed job has exited 0. Chaining
# `$(MAKE) seed` puts that job in this target's command chain as well, so
# `make up` leaves a seeded stack whether compose's ordering ran the job or not;
# the seed command is idempotent, so a second run changes nothing.
up: $(ENV_FILE)
	$(COMPOSE_CMD) up -d --build
	$(MAKE) --no-print-directory seed
	@echo "Fleetview is up. Sign in as the bootstrap administrator in $(ENV_FILE):"
	@echo "  dashboard   $(DASHBOARD_URL)"
	@echo "  Mailpit UI  $(MAILPIT_URL)"
	@echo "  Slack stub  $(SLACKSTUB_URL)"
	@echo "Run 'make verify' to assert the stack."

# `-v` is deliberately absent: the postgres-data, influxdb-data, influxdb-config
# and seed-data volumes hold the seeded hosts, their agent tokens and the metric
# series, so `make down` stops the containers and the network and the next
# `make up` resumes instead of starting from nothing.
down: $(ENV_FILE)
	$(COMPOSE_CMD) down

# `run --rm` propagates the CLI's exit code, which is the seed job's health
# signal, and leaves the running services alone. The command is idempotent: it
# creates the bootstrap administrator, the three simulated host records with
# their agent tokens, the four default alert rules (CPU above 90 %, disk above
# 85 %, memory above 95 %, process not running), the service checks and the
# deployment targets, and changes nothing on a second run.
seed: $(ENV_FILE)
	$(COMPOSE_CMD) run --rm seed

# The preflight is bounded by STACK_WAIT and fails fast, before any test runs. It
# polls compose until all eight long-running services report `running healthy`
# and the one-shot seed job reports `exited 0`; a seed job that exited non-zero
# fails immediately with its log, because the simulated hosts wait on it and no
# acceptance test can pass without it. It then probes the published health
# signals from this host, which is what the suite dials: a container that is
# healthy inside the network but unpublished still fails a run.
#
# The service check reads stopped containers too (`compose ps -a`), so a service
# that exists but is not running is named with its own state — `mailpit[exited]`
# — rather than reported as absent; `no container` means compose holds no
# container for that service at all.
#
# tests/e2e drives a composed stack that is already running, so it needs both
# the stack and a Docker daemon. Where a runner has no daemon the suite is
# excluded by marker, `-m "not e2e"`, which is what the agent, backend and
# frontend CI jobs pass (plan 0.10.1).
verify: $(ENV_FILE)
	@deadline=$$(($$(date +%s) + $(STACK_WAIT))); \
	while :; do \
	  seed_state=$$($(COMPOSE_CMD) ps -a --format '{{.State}} {{.ExitCode}}' seed 2>&1) || { \
	    echo "verify: '$(COMPOSE_CMD) ps -a' failed while checking the seed job:" >&2; \
	    echo "$$seed_state" >&2; \
	    exit 1; \
	  }; \
	  seed_state=$$(printf '%s\n' "$$seed_state" | head -n 1); \
	  case "$$seed_state" in \
	    "exited "[1-9]*) \
	      echo "verify: the seed job did not complete: '$$seed_state'" >&2; \
	      echo "verify: its log follows" >&2; \
	      $(COMPOSE_CMD) logs seed >&2 || true; \
	      echo "verify: fix the cause, re-run 'make seed', then run 'make verify' again." >&2; \
	      exit 1; \
	      ;; \
	  esac; \
	  not_ready=""; \
	  for svc in $(SERVICES); do \
	    state=$$($(COMPOSE_CMD) ps -a --format '{{.State}} {{.Health}}' "$$svc" 2>&1) || { \
	      echo "verify: '$(COMPOSE_CMD) ps -a' failed while checking service '$$svc':" >&2; \
	      echo "$$state" >&2; \
	      exit 1; \
	    }; \
	    state=$$(printf '%s\n' "$$state" | head -n 1 | sed -e 's/[[:space:]]*$$//'); \
	    if [ "$$state" != "running healthy" ]; then \
	      not_ready="$$not_ready $$svc[$${state:-no container}]"; \
	    fi; \
	  done; \
	  if [ -z "$$not_ready" ] && [ "$$seed_state" = "exited 0" ]; then \
	    break; \
	  fi; \
	  if [ "$$(date +%s)" -ge "$$deadline" ]; then \
	    echo "verify: the stack was not ready within $(STACK_WAIT)s" >&2; \
	    if [ -n "$$not_ready" ]; then \
	      echo "verify: services not running healthy:$$not_ready" >&2; \
	    fi; \
	    echo "verify: seed job state: '$${seed_state:-no container}' (expected 'exited 0')" >&2; \
	    echo "verify: bring the stack up with 'make up', then run 'make verify' again." >&2; \
	    exit 1; \
	  fi; \
	  sleep 2; \
	done; \
	echo "verify: $(words $(SERVICES)) services running healthy and the seed job exited 0"
	@deadline=$$(($$(date +%s) + $(STACK_WAIT))); \
	probe() { \
	  name="$$1"; shift; \
	  while ! "$$@" >/dev/null 2>&1; do \
	    if [ "$$(date +%s)" -ge "$$deadline" ]; then \
	      echo "verify: '$$name' is not answering its published health signal within $(STACK_WAIT)s:" >&2; \
	      echo "verify:   $$*" >&2; \
	      exit 1; \
	    fi; \
	    sleep 2; \
	  done; \
	  echo "verify: '$$name' answers"; \
	}; \
	probe backend curl -fsS "$(DASHBOARD_URL)/healthz"; \
	probe mailpit curl -fsS "$(MAILPIT_URL)/api/v1/info"; \
	probe slackstub curl -fsS "$(SLACKSTUB_URL)/_health"; \
	probe postgres $(COMPOSE_CMD) exec -T postgres pg_isready -U "$${POSTGRES_USER:-fleetview}"
	$(PYTEST) $(E2E_PATHS) -m '$(E2E_MARK)'

# The binary is cross-compiled for Linux amd64 with CGO disabled because it runs
# on hosts with no runtime dependency. The tarball carries exactly what a target
# host unpacks, flat at the archive root: the binary, the systemd unit, the
# example configuration and both installers. $(DIST) is git-ignored, so neither
# the binary nor the tarball can be committed.
agent:
	@mkdir -p $(DIST)
	cd agent && CGO_ENABLED=0 GOOS=linux GOARCH=amd64 $(GO) build -trimpath -ldflags "-s -w -X main.version=$(VERSION)" -o $(abspath $(DIST))/fleetview-agent ./cmd/fleetview-agent
	cp deploy/agent/fleetview-agent.service deploy/agent/agent.yaml.example deploy/agent/install.sh deploy/agent/uninstall.sh $(DIST)/
	cd $(DIST) && tar -czf fleetview-agent_$(VERSION)_linux_amd64.tar.gz fleetview-agent fleetview-agent.service agent.yaml.example install.sh uninstall.sh
	@echo "Built $(DIST)/fleetview-agent_$(VERSION)_linux_amd64.tar.gz"

# Every layer runs in its own recipe step, so a failure names the layer. The
# backend integration tests that need PostgreSQL skip themselves when
# FLEETVIEW_DATABASE_URL is unset, so this target runs with or without a
# database; export the DSN to exercise them.
#
# The frontend steps depend on npm scripts that frontend/package.json defines and
# owns: `dev` (vite), `build` (vite build), `test` (vitest run), `test:coverage`
# (vitest run --coverage), `lint` (eslint) and `typecheck` (tsc --noEmit).
# Renaming or removing one of them breaks `make test` and `make lint` here.
test:
	cd agent && $(GO) test ./...
	cd backend && $(PYTEST) tests/unit tests/integration -q
	@test -d frontend/node_modules || npm --prefix frontend ci
	npm --prefix frontend run test

# `gofmt -l` prints the unformatted files and nothing when the tree is clean, so
# this check names what needs formatting and fails instead of passing silently.
# Zero warnings are tolerated (plan 0.14.2): eslint runs with --max-warnings 0
# and the ruff ruleset selects its rules with no ignore for them.
#
# tests/e2e is checked from the repository root with --config, which is the only
# form that applies backend/pyproject.toml's ruleset and line length to it while
# keeping its per-file-ignores: from backend/ the `tests/**` patterns stop
# matching the e2e suite, and one invocation over both trees loses them for
# backend/tests.
lint:
	@out=$$(cd agent && $(GOFMT) -l .); if [ -n "$$out" ]; then echo "lint: gofmt needed on:"; echo "$$out"; exit 1; fi
	cd agent && $(GO) vet ./...
	cd backend && $(PYTHON) -m ruff check . && $(PYTHON) -m ruff format --check . && $(PYTHON) -m mypy app
	$(PYTHON) -m ruff check --config backend/pyproject.toml tests/e2e
	$(PYTHON) -m ruff format --check --config backend/pyproject.toml tests/e2e
	npm --prefix frontend run typecheck
	npm --prefix frontend run lint

# `fmt` rewrites the sources and `lint` only checks them, so CI runs `lint`. The
# frontend has no formatter of its own: eslint is the only style gate it has,
# and it runs from `lint`.
fmt:
	cd agent && $(GOFMT) -w .
	cd backend && $(PYTHON) -m ruff format .
	$(PYTHON) -m ruff format --config backend/pyproject.toml tests/e2e
