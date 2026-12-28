"""InfluxDB access for the control plane.

Holds the time-series write path, the Flux query builders with the server-side
resolution rule, and the definitions of the two rollup tasks the backend
ensures exist at startup.
"""

__all__: list[str] = []
