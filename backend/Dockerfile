# Fleetview control plane image: the FastAPI backend plus the built dashboard,
# served by one uvicorn process (plan 0.4.1, 0.11.1).
#
# The build context is the repository root, not backend/, because the same build
# compiles the SPA from frontend/ and packages the Python app from backend/.
# .dockerignore keeps node_modules, dist, .env and the test suites out of that context.
#
# Two stages: `frontend-build` compiles the SPA with Node 22, `runtime` runs the
# app on Python 3.12 and receives only the compiled bundle from the first stage.

# ---------------------------------------------------------------------------
# Stage 1: build the dashboard bundle (plan 0.5.4, 0.5.5)
# ---------------------------------------------------------------------------
FROM node:22.24.0-alpine3.25 AS frontend-build

WORKDIR /build/frontend

# The manifests go first so a source edit does not invalidate the dependency layer.
# package-lock.json is committed, so `npm ci` installs the exact tree from the pins
# in package.json rather than resolving ranges.
# NODE_ENV is deliberately left unset: the build needs the devDependencies
# (vite and its React plugin), which an install under NODE_ENV=production omits.
COPY frontend/package.json frontend/package-lock.json ./
RUN npm ci

COPY frontend/ ./

# The only build-time value compiled into the browser bundle, and not a secret
# (plan 0.4.7): blank means same-origin, which is where the backend serves the SPA.
# The compose build passes ${VITE_API_BASE_URL}; this default covers a bare build.
ARG VITE_API_BASE_URL=
ENV VITE_API_BASE_URL=${VITE_API_BASE_URL}

# The bundle is built through frontend/vite.config.ts, which holds build.target at
# es2021 with esbuild.minifySyntax off so @xterm/xterm's mode-report path survives
# minification (plan 0.2.3); no bundler flag is passed here that could override it.
RUN npm run build

# ---------------------------------------------------------------------------
# Stage 2: the runtime image (plan 0.4.1: python:3.12.16-slim-trixie)
# ---------------------------------------------------------------------------
FROM python:3.12.16-slim-trixie AS runtime

# Unbuffered so `docker logs` shows the app's JSON lines as they are written;
# no .pyc files in the image; pip leaves no wheel cache in a layer and skips its
# version-check request, which nobody can act on inside a built image.
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

# Everything the app addresses is relative to /app: alembic.ini resolves its
# script_location through %(here)s/alembic and its prepend_sys_path through
# %(here)s (so alembic/env.py can `import app.settings`), and backend/app/main.py
# serves the SPA from the literal STATIC_DIR = /app/static.
WORKDIR /app

# Runtime pins only. requirements-dev.txt (pytest, ruff, mypy and their pins) is
# development-only by its own header and is never installed in this image.
# The manifest is copied on its own so an application edit does not reinstall
# every wheel.
COPY backend/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

# alembic.ini and alembic/ land side by side under /app exactly as they sit beside
# each other in backend/, which is what makes script_location = %(here)s/alembic
# and prepend_sys_path = %(here)s resolve inside the image.
COPY backend/alembic.ini ./alembic.ini
COPY backend/alembic ./alembic

COPY backend/app ./app

# The SPA bundle built in the first stage. The node stage is not shipped: only
# this directory crosses stages, and it is what STATIC_DIR = /app/static names.
COPY --from=frontend-build /build/frontend/dist ./static

# The process needs no host device, no socket and no port below 1024 — it listens
# on 8000 and reaches its stores and SMTP over the network — so it runs as an
# unprivileged user rather than as root.
#
# /seed is the mountpoint of the seed-data named volume that
# deploy/compose/docker-compose.yml mounts for the one-shot `seed` job, which
# reuses this image to run `python -m app.cli seed`. Docker creates a mountpoint
# the image does not carry as root:root, and app/cli.py proves the directory is
# writable before it touches the database, so the directory is created here owned
# by the runtime user: a fresh named volume inherits that owner, and the seed job
# writes its two files per host without root.
RUN useradd --system --create-home --uid 10001 fleetview \
    && mkdir -p /seed \
    && chown fleetview:fleetview /seed \
    && chown -R fleetview:fleetview /app

# HTTP and WebSocket traffic for the API, the agent control channel and the SPA.
EXPOSE 8000

# The readiness probe of plan 0.4.1: `GET /healthz` reports database and storage
# reachability separately. It runs on the image's own python — the runtime stage
# carries no curl — so a bare `docker run` of this image has a probe of its own;
# deploy/compose/docker-compose.yml declares a tighter one for the composed stack,
# and a compose healthcheck replaces this one rather than running beside it.
HEALTHCHECK --interval=10s --timeout=3s --start-period=30s --retries=5 \
    CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=3).status == 200 else 1)"

USER fleetview

# Startup order is the contract the rest of the stack depends on: the schema must
# exist before the app's lifespan queries it, and the seed job, the simulated hosts
# and the dashboard are all gated on /healthz, which only answers once uvicorn is
# serving. So migrations run first and uvicorn starts only after they succeed; a
# failed migration exits non-zero and the container restarts instead of serving
# against a half-migrated schema. Bucket and Flux-task creation is not repeated
# here: uvicorn's startup runs app.main's lifespan, whose bootstrap_influx creates
# them if absent (plan 0.4.1, 0.7.4).
#
# --ws-ping-interval 20 --ws-ping-timeout 10 are the server-side WebSocket ping
# that backend/app/agent_hub/protocol.py names as uvicorn's protocol-level
# keepalive (its defaults would leave the pong timeout at 20s, not the 10s the
# protocol comment states).
#
# --proxy-headers makes uvicorn honour X-Forwarded-* from the TLS-terminating
# proxy that plan 0.9.2 puts outside this stack, and --no-server-header keeps it
# from advertising itself; the app's own security headers come from app.main's
# middleware.
#
# There is deliberately NO CMD. An image CMD would be appended to this ENTRYPOINT
# and to any entrypoint that replaces it; the compose seed job replaces the
# entrypoint with ["python", "-m", "app.cli", "seed"] and passes no arguments, so a
# CMD here would arrive at the CLI as stray argv. `exec` replaces the shell with
# uvicorn once migrations succeed, so uvicorn is PID 1 and `docker stop`'s SIGTERM
# reaches it directly for a clean lifespan shutdown.
ENTRYPOINT ["sh", "-c", "python -m alembic upgrade head && exec python -m uvicorn app.main:app --host 0.0.0.0 --port 8000 --proxy-headers --no-server-header --ws-ping-interval 20 --ws-ping-timeout 10"]
