"""Pydantic request and response contracts for the Fleetview API.

Response models defined in this package are the only serialisation path toward a client,
so no secret can leak by accident; import concrete schemas from their own module, as in
``from app.schemas.common import AppError``, never from this package.
"""

__all__: list[str] = []
