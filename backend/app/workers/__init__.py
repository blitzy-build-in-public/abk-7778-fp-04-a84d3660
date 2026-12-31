"""Supervised periodic loops of the Fleetview control plane.

The package owns every loop that runs inside the backend process itself --
``liveness``, ``evaluation``, ``log_partitions``, ``retention``, the InfluxDB
task bootstrap, ``topology_worker``, the agent-channel sweep, the housekeeping
tick that purges expired stream tickets and closes idle terminal sessions, and the
uptime interval closer that reconciles orphaned open availability intervals --
with no Celery, broker or replica coordination. ``scheduler.py`` is their only
entry point.
"""

__all__: list[str] = []
