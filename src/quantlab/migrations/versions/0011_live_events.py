"""live_events: append-only record of live trading activations (LIVE-003)

Revision ID: 0011 Revises: 0010 Create Date: 2026-11-09
"""

import sqlalchemy as sa
from alembic import op

from quantlab.core.db import UTCDateTime

revision = "0011"
down_revision = "0010"
branch_labels = None
depends_on = None
TABLE = "live_events"


def upgrade() -> None:
    op.create_table(
        TABLE,
        sa.Column("id", sa.String(26), nullable=False),
        sa.Column("account", sa.String(64), nullable=False),
        sa.Column("seq", sa.Integer(), nullable=False),
        sa.Column("kind", sa.String(12), nullable=False),
        sa.Column("actor", sa.String(64), nullable=False),
        sa.Column("created_at", UTCDateTime(), nullable=False),
        sa.Column("expires_at", UTCDateTime(), nullable=True),
        sa.Column("details", sa.Text(), nullable=False),
        sa.PrimaryKeyConstraint("id", name=f"pk_{TABLE}"),
        sa.UniqueConstraint("account", "seq", name="uq_live_events_seq"),
    )
    op.create_index(f"ix_{TABLE}_account", TABLE, ["account"])
    dialect = op.get_bind().dialect.name
    if dialect == "sqlite":
        for verb, name in (("UPDATE", "no_update"), ("DELETE", "no_delete")):
            op.execute(
                f"CREATE TRIGGER {TABLE}_{name} BEFORE {verb} ON {TABLE} "
                f"BEGIN SELECT RAISE(ABORT, '{TABLE} is append-only'); END;"
            )
    elif dialect == "postgresql":
        op.execute(
            f"CREATE TRIGGER {TABLE}_append_only BEFORE UPDATE OR DELETE ON {TABLE} "
            "FOR EACH ROW EXECUTE FUNCTION quantlab_reject();"
        )
    else:
        raise NotImplementedError(f"integrity triggers not implemented for dialect {dialect!r}")


def downgrade() -> None:
    raise NotImplementedError("trading records are permanent; downgrade would destroy them")
