"""Supervised periodic loops of the Fleetview control plane.

The package owns the six loops that run inside the backend process itself --
``liveness``, ``evaluation``, ``log_partitions``, ``retention``, the InfluxDB
task bootstrap and ``topology_worker`` -- with no Celery, broker or replica
coordination. ``scheduler.py`` is their only entry point.
"""

__all__: list[str] = []
