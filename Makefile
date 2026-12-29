# Fleetview local stack and toolchain entry points.
#
# From a clean checkout the whole product comes up with:
#
#   cp .env.example .env && make up
#
# `make up` builds the agent, the SPA and the backend image, brings up the eight
# long-running services, runs the seed job and leaves the dashboard at
# http://localhost:8000. `make verify` runs the end-to-end acceptance suite
# against that running stack.

# The compose file names its project `fleetview`. Passing -p explicitly keeps a
# second stack on the same host separate from the first:
#   COMPOSE_PROJECT_NAME=fleetview-2 make up
PROJECT ?= $(if $(COMPOSE_PROJECT_NAME),$(COMPOSE_PROJECT_NAME),fleetview)
COMPOSE ?= docker compose
COMPOSE_FILE ?= deploy/compose/docker-compose.yml
ENV_FILE ?= .env
# The compose file lives under deploy/compose/, so compose would look for
# deploy/compose/.env on its own. The environment file is always passed
# explicitly so one .env at the repository root serves the whole stack.
COMPOSE_RUN = $(COMPOSE) -p $(PROJECT) -f $(COMPOSE_FILE) --env-file $(ENV_FILE)

GO ?= go
GOFMT ?= gofmt
# The backend and e2e suites run under a repository-local .venv when there is
# one, and under python3 on PATH otherwise; override with
#   make test PYTHON=/path/to/python
PYTHON ?= $(if $(wildcard .venv/bin/python),.venv/bin/python,python3)

# The eight long-running services, each with a healthcheck in the compose file.
# The seed job is checked separately because its health signal is its exit code,
# not a healthcheck.
STACK_SERVICES ?= postgres influxdb backend sim-host-a sim-host-b sim-host-c mailpit slackstub
# How many seconds `make verify` waits for those services to become healthy.
STACK_WAIT ?= 90

VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
DIST ?= dist

# What `make verify` hands to pytest, so one feature module can be re-run on its
# own: make verify E2E_PATHS=tests/e2e/test_logs.py
E2E_PATHS ?= tests/e2e
E2E_MARK ?= e2e

.DEFAULT_GOAL := help
.PHONY: help up down seed verify agent test lint fmt

help:
	@echo "Fleetview targets:"
	@echo "  up      Build the images and start the eight services; the seed job runs as part of that chain"
	@echo "  down    Stop the stack, keeping the postgres, influxdb and seed volumes"
	@echo "  seed    Run the one-shot seed job alone against the running stack"
	@echo "  verify  Assert the stack is healthy and seeded, then run the end-to-end suite"
	@echo "  agent   Cross-compile the Linux agent into $(DIST)/ together with its install tarball"
	@echo "  test    Run the agent, backend and frontend test suites"
	@echo "  lint    Run gofmt, go vet, ruff check, ruff format --check, mypy, eslint and tsc"
	@echo "  fmt     Format the Go and Python sources in place"

# An existing .env is never overwritten: a target with no prerequisites is
# rebuilt only when it is missing, so this bootstraps the file on a clean
# checkout and leaves an operator's own values alone afterwards.
$(ENV_FILE):
	@echo "Creating $@ from .env.example"
	cp .env.example $@

# Compose builds the images (the agent for the simulated hosts, and the backend
# image whose Node stage builds the SPA), starts postgres and influxdb and waits
# for them to be healthy, starts the backend and waits for it, runs the one-shot
# seed job, and starts the three simulated hosts only once that job succeeded.
# The seed job is part of this chain, so nothing remains to be run by hand.
up: $(ENV_FILE)
	$(COMPOSE_RUN) up -d --build
	@echo "Fleetview is starting; the dashboard answers at http://localhost:8000. Run 'make verify' to assert the stack."

# `-p $(PROJECT)` scopes the teardown to this project's containers, and `-v` is
# deliberately absent: postgres-data, influxdb-data, influxdb-config and
# seed-data hold the seeded hosts, their agent tokens and the metric series, so
# the next `make up` resumes instead of starting from nothing.
down: $(ENV_FILE)
	$(COMPOSE_RUN) down

# `run --rm` propagates the CLI's exit code, which is the seed job's health
# signal, and leaves the running services alone; compose builds the backend
# image first if it is missing.
seed: $(ENV_FILE)
	$(COMPOSE_RUN) run --rm seed

# The preflight is bounded by STACK_WAIT. It polls until all eight services
# report `running healthy` and the one-shot seed job reports `exited 0`. A seed
# job that exited non-zero fails immediately, because the simulated hosts wait
# on it and no acceptance test can pass without it; a service that never
# becomes healthy is named when the deadline expires. Only once both hold does
# the end-to-end suite run.
verify: $(ENV_FILE)
	@deadline=$$(($$(date +%s) + $(STACK_WAIT))); \
	while :; do \
	  seed_state=$$($(COMPOSE_RUN) ps -a --format '{{.State}} {{.ExitCode}}' seed 2>&1) || { \
	    echo "verify: '$(COMPOSE) -p $(PROJECT) -f $(COMPOSE_FILE) --env-file $(ENV_FILE) ps -a' failed while checking the seed job:" >&2; \
	    echo "$$seed_state" >&2; \
	    exit 1; \
	  }; \
	  seed_state=$$(printf '%s\n' "$$seed_state" | head -n 1); \
	  case "$$seed_state" in \
	    "exited "[1-9]*) \
	      echo "verify: the seed job did not complete: '$$seed_state'" >&2; \
	      echo "verify: see why with: $(COMPOSE) -p $(PROJECT) -f $(COMPOSE_FILE) --env-file $(ENV_FILE) logs seed" >&2; \
	      echo "verify: fix the cause, re-run 'make seed', then run 'make verify' again." >&2; \
	      exit 1; \
	      ;; \
	  esac; \
	  not_ready=""; \
	  for svc in $(STACK_SERVICES); do \
	    state=$$($(COMPOSE_RUN) ps --format '{{.State}} {{.Health}}' "$$svc" 2>&1) || { \
	      echo "verify: '$(COMPOSE) -p $(PROJECT) -f $(COMPOSE_FILE) --env-file $(ENV_FILE) ps' failed while checking service '$$svc':" >&2; \
	      echo "$$state" >&2; \
	      exit 1; \
	    }; \
	    state=$$(printf '%s\n' "$$state" | head -n 1); \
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
	echo "verify: stack ready, $(words $(STACK_SERVICES)) services running healthy and the seed job exited 0"
	$(PYTHON) -m pytest $(E2E_PATHS) -m '$(E2E_MARK)'

# The binary is cross-compiled for Linux amd64 with CGO disabled because it runs
# on hosts with no runtime dependency. The tarball carries exactly what
# install.sh's target host unpacks, flat at the archive root: the binary, the
# systemd unit, the example configuration and the installer itself. $(DIST) is
# git-ignored, so neither the binary nor the tarball can be committed.
agent:
	@mkdir -p $(DIST)
	cd agent && CGO_ENABLED=0 GOOS=linux GOARCH=amd64 $(GO) build -trimpath -ldflags "-s -w -X main.version=$(VERSION)" -o $(abspath $(DIST))/fleetview-agent ./cmd/fleetview-agent
	cp deploy/agent/fleetview-agent.service deploy/agent/agent.yaml.example deploy/agent/install.sh $(DIST)/
	cd $(DIST) && tar -czf fleetview-agent_$(VERSION)_linux_amd64.tar.gz fleetview-agent fleetview-agent.service agent.yaml.example install.sh

# Backend integration tests that need PostgreSQL skip themselves when
# FLEETVIEW_DATABASE_URL is unset, so this target runs with or without a
# database; export the DSN in the environment to exercise them.
test:
	cd agent && $(GO) test ./...
	cd backend && $(PYTHON) -m pytest tests -q
	cd frontend && npm test

# `gofmt -l` prints the unformatted files and nothing when the tree is clean, so
# the check names what needs formatting and fails instead of passing silently.
lint:
	@out=$$(cd agent && $(GOFMT) -l .); if [ -n "$$out" ]; then echo "gofmt needed on:"; echo "$$out"; exit 1; fi
	cd agent && $(GO) vet ./...
	cd backend && $(PYTHON) -m ruff check . && $(PYTHON) -m ruff format --check . && $(PYTHON) -m mypy app
	cd frontend && npm run lint && npm run typecheck

# The frontend ships no formatter of its own; eslint is the only style gate it
# has, and it runs from `make lint`.
fmt:
	cd agent && $(GOFMT) -w .
	cd backend && $(PYTHON) -m ruff format .
