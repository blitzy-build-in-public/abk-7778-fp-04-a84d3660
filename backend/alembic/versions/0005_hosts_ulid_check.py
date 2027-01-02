"""The ULID-format check on ``hosts.id``: the primary key's shape held at the store as well.

``hosts.id`` is a 26-character uppercase Crockford base32 ULID minted Python-side by
:func:`app.schemas.common.new_ulid` (plan 0.7.2), and every read path validates the id against
that same pattern before it reaches SQL or Flux: the request and response models type it as
``app.schemas.common.ULID``, and ``app.influx.queries._validated_host_id`` raises
``invalid_host_id`` for anything outside the pattern. The column itself was ``varchar(26)`` and
nothing more, so PostgreSQL accepted any string of up to 26 characters — a row with the id
``'short-id-1'`` inserted cleanly — and such a row is unreachable through the API: every lookup
that names it is refused before the query is built, while the row still holds its name and its
place in the fleet listing.

``ck_hosts_id_ulid`` is ``id ~ '^[0-9A-HJKMNP-TV-Z]{26}$'``, the canonical ULID spelling: the
Crockford alphabet omits ``I``, ``L``, ``O`` and ``U``, the encoding is uppercase with no
padding, and the length is exactly 26 characters. The constraint is declared in
``app.db.models.Host.__table_args__`` as ``name="id_ulid"``, which the metadata naming convention
renders as ``ck_hosts_id_ulid``; the rendered name is passed through :func:`alembic.op.f` so the
``ck`` template is not applied to an already finished name a second time — the reason
``0001_initial`` wraps its own check names in ``sqlalchemy.sql.elements.conv``. Where this file
and ``app.db.models`` ever disagree, the model is the contract and this file is corrected.

**The upgrade validates every existing row.** PostgreSQL checks a newly added ``CHECK``
constraint against the whole table, so a ``hosts`` row whose id is not a ULID makes ``upgrade``
fail with SQLSTATE 23514 and the constraint's name. That is the intended outcome rather than
something to bypass with ``NOT VALID``: the row such a failure finds is already unreachable
through the API, and an operator decides whether to correct or delete it before the schema
moves on. A fresh database, and any database whose hosts were created through the API or the
seed command, already satisfies the constraint because ``new_ulid`` is the only generator in
the code.

The revision is schema-only: it creates no table, adds no column and creates no index, writes no
row and moves no data. Every statement carries a literal name, a literal table and a literal
expression — nothing is interpolated in Python (plan 0.4.3's no-interpolated-text rule, applied
to the database). ``downgrade()`` drops exactly this constraint, so ``upgrade head`` →
``downgrade 0004`` → ``upgrade head`` and ``downgrade base`` → ``upgrade head`` are both
repeatable.
"""

from __future__ import annotations

from alembic import op

revision = "0005"
down_revision: str | None = "0004"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    """Add ``ck_hosts_id_ulid`` to ``hosts``, validating the rows the table already holds."""
    # Host.__table_args__ declares this check as name="id_ulid"; op.f marks the rendered name as
    # final so the ck_ naming template does not re-apply to it (0001_initial.py's docstring
    # explains the same requirement for conv). Deliberately no NOT VALID: a pre-existing
    # non-ULID row must fail the upgrade rather than be grandfathered into the schema.
    op.create_check_constraint(
        op.f("ck_hosts_id_ulid"),
        "hosts",
        "id ~ '^[0-9A-HJKMNP-TV-Z]{26}$'",
    )


def downgrade() -> None:
    """Drop ``ck_hosts_id_ulid``, returning ``hosts`` to the schema of revision ``0004``."""
    op.drop_constraint(op.f("ck_hosts_id_ulid"), "hosts", type_="check")
