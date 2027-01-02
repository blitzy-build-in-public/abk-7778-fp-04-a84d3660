"""PostgreSQL persistence layer of the Fleetview control plane.

``session.py`` owns the async engine and the request-scoped session machinery, and
``models.py`` declares the SQLAlchemy 2.0 declarative entities the services, workers
and routers query. This package marker deliberately imports neither: importing
``app.db`` must not build the ORM graph or construct an engine before settings are
validated.
"""

__all__: list[str] = []
