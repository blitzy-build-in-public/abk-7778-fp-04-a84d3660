"""The auto-discovered topology graph: ``GET /api/v1/topology``.

``router`` carries the ``/topology`` prefix and is mounted by ``app.main`` under
``/api/v1``, so the single route below answers ``/api/v1/topology`` with the snapshot
the topology screen draws as a force graph (plan 0.7.3): one node per managed host and
per external endpoint the fleet connects to, one edge per established connection
between two nodes, when that graph was last rebuilt, and whether it is stale. It is
readable by any authenticated role, as the plan's viewer+ row for the endpoint says.

Where the graph comes from
--------------------------
The graph is :mod:`app.services.topology`'s: ingest hands every accepted report's
inventory to that module, and ``app.workers.topology_worker`` rebuilds the snapshot
from those inventories plus the ``hosts`` rows every 30 seconds (plan 0.7.4). This
router is one call to that module's ``snapshot`` — it issues no SQL of its own, builds
no node and no edge, and mutates no cache, which is the thin-router rule plan 0.14.1
sets for the dashboard API. Nothing behind this path is persisted: plan 0.4.4 keeps no
topology table, so there is no row to write and no InfluxDB read to make (plan 0.4.2
collects the listening sockets and established connections in the agent's report, not
in the time-series store). The first request after the process starts builds the
snapshot on demand, so a fleet that has reported is never answered with an empty graph
merely because the worker has not ticked yet.

``include_external`` is the only query parameter
-----------------------------------------------
It defaults to true, which is what the bare ``GET /api/v1/topology`` serves: the
fixture the acceptance suite compares the response against field by field expects the
external leaf nodes to be present (``fixtures/topology-expected.json``), so excluding
them cannot be the default. Passing ``false`` drops every external leaf and every edge
that touches one, leaving the managed hosts and the edges between them; the dashboard
sends the parameter explicitly on every poll, because whether external endpoints are
drawn at all is a view choice the topology screen owns. The host and port filters that
screen also offers (plan 0.7.5) are applied in the browser over the nodes this answer
carries: plan 0.7.3 publishes the endpoint's request as ``?include_external=`` alone, and
the graph is sized at one node per host (plan 0.3.3), so there is no server-side filter
parameter here.

What ``stale`` means
--------------------
``stale`` on the response is true when the last rebuild failed, so the previous
in-memory snapshot is still being served, when the snapshot is missing the inventory of
a host that is reporting, or when the snapshot is older than three refresh cadences —
90 seconds — because a worker that stopped must not leave a graph that presents itself
as current. The middle case is the window right after a backend restart: the inventory
cache is memory-only (plan 0.4.4 keeps no topology table), so until each reporting
host's next report lands the empty ports and links are not yet the fleet's truth. The
screen says the graph is old instead of drawing an empty fleet: an unreachable database
is "we do not know right now", not "there are no hosts" (plan 0.7.4, plan 0.7.5). A
node carries its own ``stale`` for a different reason: a host that stopped reporting
keeps its last known ports on the graph, marked, rather than disappearing from it, and
a reporting host whose inventory this process has not received yet is marked the same
way so its empty port list reads as "not yet received" rather than "no open ports"
(plan 0.4.8 feature 8).

Refusals and empty answers
--------------------------
The Bearer access token and the viewer role are enforced in :mod:`app.api.deps` —
``get_current_user`` refuses a request presenting no valid token with ``401
unauthorized`` and ``require_role("viewer")`` refuses a role below viewer with ``403
forbidden`` — and nothing in this path raises an :class:`app.schemas.common.AppError`
of its own, because the snapshot never raises: a failed refresh degrades to the previous
snapshot marked stale. An empty answer is therefore never an error either. A fleet that
has not reported yet answers ``200`` with an empty ``nodes`` list and ``stale`` false,
which the topology screen renders as its own state rather than as a failure (plan
0.4.8, plan 0.7.5).

No user rules govern this file (plan 0.12 records that none were provided).
"""

from __future__ import annotations

from typing import Annotated, Any

from fastapi import APIRouter, Query

from app.api.deps import SessionDep, ViewerDep
from app.schemas.common import ErrorEnvelope
from app.schemas.topology import TopologyResponse
from app.services import topology

__all__ = ["router"]

router = APIRouter(prefix="/topology", tags=["topology"])

# The two refusals this path can answer with, declared so the OpenAPI document describes
# them: FastAPI documents only the success shape otherwise. The 401 is
# ``get_current_user``'s — no valid, unexpired access token — and the 403 is
# ``require_role("viewer")``'s, returned for a role below viewer and for a deactivated
# account. The handler raises neither itself; both come from the dependency.
_VIEWER_RESPONSES: dict[int | str, dict[str, Any]] = {
    401: {"model": ErrorEnvelope, "description": "No valid access token was presented."},
    403: {"model": ErrorEnvelope, "description": "The caller's role does not include viewer."},
}


@router.get(
    "",
    response_model=TopologyResponse,
    summary="Read the topology snapshot",
    responses=_VIEWER_RESPONSES,
)
async def read_topology(
    session: SessionDep,
    _viewer: ViewerDep,
    include_external: Annotated[
        bool,
        Query(
            description=(
                "Include the external endpoints the fleet connects to as leaf nodes; "
                "false drops every external leaf and every edge that touches one."
            ),
        ),
    ] = True,
) -> TopologyResponse:
    """Return the topology graph, rebuilding the snapshot on demand when it is cold.

    The answer is ``app.services.topology``'s snapshot as it stands: the nodes, the
    established-connection edges between them, the instant the snapshot was last
    rebuilt in ``generated_at``, and ``stale`` when that rebuild failed, when the
    snapshot lacks the inventory of a host that is reporting — the window right after a
    restart, until that host reports again — or when the snapshot is older than three
    refresh cadences. Nothing is filtered, re-derived or cached here —
    ``include_external=false`` is passed through to that module, which drops the
    external leaves and every edge touching one, and a host whose inventory has not
    arrived yet carries its own ``stale`` marker so its empty port list is not read as
    "no open ports". A fleet that has not reported yet answers ``200`` with an empty
    ``nodes`` list and ``stale`` false.
    """
    return await topology.snapshot(session, include_external=include_external)
