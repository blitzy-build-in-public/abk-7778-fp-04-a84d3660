"""Wire contract for the auto-discovered network topology graph.

``GET /api/v1/topology`` answers with one :class:`TopologyResponse`: the nodes of
the graph — the managed hosts and the external endpoints they connect to — the
established-connection edges between them, when the in-memory snapshot was last
rebuilt, and whether that snapshot is stale (plan 0.7.3, plan 0.7.4).

The graph is derived, never configured (plan 0.4.8 feature 8): a node's ports come
from the listening sockets its agent reported, and an edge comes from an
established connection resolved by address to host identity, so killing the
connection removes the edge on the next 30-second refresh. Nothing here is
persisted — plan 0.4.4 stores no topology entity — which is why these models carry
no ``from_attributes`` configuration: ``app.services.topology`` builds the snapshot
in memory and these models only carry it to the client. There is no request model
either: ``include_external`` is the one query parameter on the router (plan 0.7.3
publishes the request as ``?include_external=``), and the host and port filters the
topology screen offers are applied to these nodes in the browser.

No field may carry a secret. An external endpoint appears as the address and port
its remote side was observed on (``93.184.216.34:443``), never as a URL that might
carry credentials, and an external node carries no host detail beyond that address.
"""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from app.schemas.common import UtcDatetime

__all__ = ["TopologyLink", "TopologyNode", "TopologyResponse"]


class TopologyNode(BaseModel):
    """One node of the topology graph: a managed host or an external endpoint."""

    model_config = ConfigDict(extra="forbid")

    # A host node is keyed on the host's ULID; an external endpoint is keyed on a
    # stable synthetic id such as "external:93.184.216.34:443". The force graph
    # keys a node on this id, so it has to survive a refresh rather than being
    # re-minted per snapshot.
    id: str
    # "host" for a managed host, "external" for an endpoint outside the fleet.
    kind: Literal["host", "external"]
    # The display name: the host's name for a host node, "<address>:<port>" for
    # an external endpoint.
    label: str
    # The host's `HostStatus` spelling ("up", "degraded", "down", ...) for a host
    # node, and null for an external leaf. An external endpoint has no host state
    # to report, and the dashboard declares the same null case
    # (`TopologyNode.status: HostStatus | null`), so an external leaf sends null
    # rather than a placeholder state; the field stays a plain string so this
    # contract does not import the storage layer's enum, and the frontend maps the
    # value to a `StatusBadge` tone.
    status: str | None = None
    # The listening ports the node currently exposes, drawn on the node. A host
    # that stopped reporting keeps its last known ports here, flagged by `stale`,
    # instead of losing them from the graph (plan 0.4.8 feature 8).
    ports: list[int] = Field(default_factory=list)
    # Marks a host whose ports cannot be trusted as current: one that stopped
    # reporting, whose last known ports are drawn with a staleness marker rather
    # than removed, or one that is reporting but whose inventory this process has
    # not received yet — right after a restart, before the host's next report — so
    # its empty `ports` means "not yet received", not "no open ports".
    stale: bool = False


class TopologyLink(BaseModel):
    """One edge of the graph: an established connection between two nodes.

    An edge is point-in-time, not a historical flow: it exists for as long as the
    connection it was derived from does and disappears on the next refresh once
    that connection is gone (plan 0.4.8).
    """

    model_config = ConfigDict(extra="forbid")

    # Node ids from the same snapshot, which is the source/target shape
    # react-force-graph-2d consumes for its links.
    source: str
    target: str
    # The remote ports observed on this edge.
    ports: list[int] = Field(default_factory=list)
    # How many established connections collapsed into this one edge, so a busy
    # link is visibly busier than a single connection.
    established_count: int = 1


class TopologyResponse(BaseModel):
    """The whole graph as ``GET /api/v1/topology`` serves it.

    ``generated_at`` is when the in-memory snapshot was last rebuilt; the refresh
    worker rebuilds it every 30 seconds (plan 0.7.4). ``stale`` is true when that
    rebuild failed and this is the previous snapshot still being served: the screen
    must say so rather than showing an empty fleet. It is true too while the snapshot
    lacks the inventory of a host that is reporting — the inventory cache is
    memory-only (plan 0.4.4), so right after a restart the empty ports and links are
    not yet the fleet's truth until those hosts report again. An empty ``nodes`` list
    with ``stale=False`` is the legitimate answer for a fleet whose hosts have not
    reported yet.
    """

    model_config = ConfigDict(extra="forbid")

    nodes: list[TopologyNode] = Field(default_factory=list)
    links: list[TopologyLink] = Field(default_factory=list)
    generated_at: UtcDatetime
    stale: bool = False
