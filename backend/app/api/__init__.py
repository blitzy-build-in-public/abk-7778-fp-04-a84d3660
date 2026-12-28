"""Thin HTTP and WebSocket routers for the Fleetview control plane.

One module per API domain under ``/api/v1`` (``routes_hosts``, ``routes_alerts``,
``routes_agent``, ...). A router parses the request, resolves the caller through
:mod:`app.api.deps` and delegates to :mod:`app.services`; business logic does not
live here. ``deps`` is the only place identities, roles, agent tokens, rate
limits and WebSocket tickets are resolved. No module is referenced at package
level: pulling the routers in here would cycle ``app.api -> app.api.routes_* ->
app.services.* -> app.api.deps`` the moment the package loads.
"""

__all__: list[str] = []
