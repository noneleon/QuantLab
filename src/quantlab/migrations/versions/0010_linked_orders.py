"""orders.parent_order_id + orders.oco_group: bracket and one-cancels-other orders (OMS-001)

Revision ID: 0010 Revises: 0009 Create Date: 2026-11-09

Nullable columns, set when an order is created and never changed; existing orders keep NULL (not linked).
"""

import sqlalchemy as sa
from alembic import op

revision = "0010"
down_revision = "0009"
branch_labels = None
depends_on = None


def upgrade() -> None:
    with op.batch_alter_table("orders", recreate="never") as batch:
        batch.add_column(sa.Column("parent_order_id", sa.String(26), nullable=True))
        batch.add_column(sa.Column("oco_group", sa.String(26), nullable=True))


def downgrade() -> None:
    raise NotImplementedError("trading records are permanent; downgrade would destroy them")
