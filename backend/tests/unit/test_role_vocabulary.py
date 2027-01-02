"""Pin the dashboard role vocabulary across the layers that hold a copy of it.

Plan 0.7.2 fixes ``users.role`` to ``admin``, ``operator`` and ``viewer``, and plan
0.9.1 requires that vocabulary to be enforced on every route. Three modules name
those values: ``app.schemas.users`` (the single declaration: the ``Role`` literal
and the ``ROLES`` tuple), ``app.security.jwt`` (the membership set token signing
and verification probe) and ``app.db.models.Role`` (the ``StrEnum`` the ``users``
column stores, in a persistence layer that cannot import the schemas). Only the
first two can share a declaration, so the third is pinned to them here: a fourth
role or a rename made in one place alone fails this test instead of drifting into
a token the API refuses or a column the database cannot hold.
"""

from __future__ import annotations

from typing import get_args

from app.db.models import Role as ModelRole
from app.schemas.users import ROLES, Role
from app.security import jwt


def test_the_three_layers_declare_the_same_role_vocabulary() -> None:
    assert set(ROLES) == {"admin", "operator", "viewer"}
    assert set(jwt.ROLES) == set(ROLES)
    assert {member.value for member in ModelRole} == set(ROLES)
    assert set(get_args(Role)) == set(ROLES)


def test_jwt_derives_its_role_set_from_the_single_declaration() -> None:
    assert frozenset(ROLES) == jwt.ROLES
    assert isinstance(jwt.ROLES, frozenset)
