## Alembic's default revision template, matched to this repository's Python
## 3.12 source style: `from __future__ import annotations`, PEP 604 unions,
## `collections.abc.Sequence` and double-quoted literals, with `op`/`sa`
## imported only when a generated body uses them. A script from a plain
## `alembic revision` therefore passes `ruff check` and `ruff format --check` as
## written; an `--autogenerate` body keeps Alembic's own rendering and is
## reviewed after generation, as its "please adjust!" markers say.
<%!
def _literal(value):
    """Render a revision identifier the way the hand-authored revisions spell it."""
    if value is None:
        return "None"
    if isinstance(value, str):
        escaped = value.replace("\\", "\\\\").replace('"', '\\"')
        return f'"{escaped}"'
    if isinstance(value, (tuple, list)):
        rendered = ", ".join(_literal(item) for item in value)
        return f"({rendered},)" if len(value) == 1 else f"({rendered})"
    return repr(value)
%>"""${message}

Revision ID: ${up_revision}
Revises: ${down_revision | comma,n}
Create Date: ${create_date}

"""

from __future__ import annotations

from collections.abc import Sequence
<%
uses_ops = "op." in (upgrades or "") or "op." in (downgrades or "")
third_party = []
if uses_ops:
    third_party += ["import sqlalchemy as sa", "from alembic import op"]
if imports and imports.strip():
    third_party += [line for line in imports.strip().splitlines() if line.strip()]
%>\
% if third_party:

${"\n".join(third_party)}
% endif

# revision identifiers, used by Alembic.
revision: str = ${_literal(up_revision)}
down_revision: str | Sequence[str] | None = ${_literal(down_revision)}
branch_labels: str | Sequence[str] | None = ${_literal(branch_labels)}
depends_on: str | Sequence[str] | None = ${_literal(depends_on)}


def upgrade() -> None:
    """Upgrade schema."""
    ${upgrades if upgrades else "pass"}


def downgrade() -> None:
    """Downgrade schema."""
    ${downgrades if downgrades else "pass"}
