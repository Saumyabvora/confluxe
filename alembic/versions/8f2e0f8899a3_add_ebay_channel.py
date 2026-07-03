"""add ebay channel

Revision ID: 8f2e0f8899a3
Revises: 4b045139dd4a
Create Date: 2026-07-03 16:24:00.000000

"""
from typing import Sequence, Union

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "8f2e0f8899a3"
down_revision: Union[str, None] = "4b045139dd4a"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.execute("ALTER TYPE sourcechannel ADD VALUE IF NOT EXISTS 'EBAY'")
    op.execute("ALTER TYPE eventsource ADD VALUE IF NOT EXISTS 'EBAY_WEBHOOK'")


def downgrade() -> None:
    # PostgreSQL enum values cannot be removed safely without rebuilding dependent columns.
    pass
