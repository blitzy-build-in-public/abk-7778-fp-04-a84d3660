"""Business logic for the Fleetview control plane.

Every module in this package is an async service that takes primitives and ORM
rows rather than a FastAPI request object — except ``health``, the shared health
composition both ``app.main`` and ``app.api.routes_system`` import, which takes the
application to read the dashboard bundle root cached on its state — raises
``AppError`` from ``app.schemas.common`` for anything a caller should branch on,
writes PostgreSQL through the session it is handed, and reaches the time-series
store only through ``app.influx.client``. The package holds ``ingest``, ``alerting``,
``notifications``, ``discovery``, ``topology``, ``logs``, ``uptime``, ``sla``,
``deployments``, ``actions``, ``audit``, ``realtime`` and ``health``; importing it
loads no sibling module, constructs no client and reads no configuration, so it
cannot put an import cycle in front of ``import app.main``.
"""

__all__: list[str] = []
