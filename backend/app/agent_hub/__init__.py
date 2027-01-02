"""Agent control channel of the Fleetview control plane.

Owns the frame protocol shared with the agent's `agent/internal/channel/frames.go`
and the single in-process map from `host_id` to its live WSS connection (plan 0.4.5,
multiplexing; plan 0.8.2, registry).

Deliberately import-free: an eager re-export would build the registry singleton at
package import time and pull pydantic in through `app.schemas.common`, so consumers
import `app.agent_hub.registry` and `app.agent_hub.protocol` directly.
"""

__all__: list[str] = []
