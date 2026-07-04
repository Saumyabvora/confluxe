"""add ebay channel

Revision ID: a8d2f4c9e1b7
Revises: 4b045139dd4a
Create Date: 2026-07-03 00:00:00.000000

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

# revision identifiers, used by Alembic.
revision: str = "a8d2f4c9e1b7"
down_revision: Union[str, None] = "4b045139dd4a"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.execute("ALTER TYPE sourcechannel ADD VALUE IF NOT EXISTS 'EBAY'")
    op.execute("ALTER TYPE eventsource ADD VALUE IF NOT EXISTS 'EBAY_WEBHOOK'")


def downgrade() -> None:
    op.execute("ALTER TYPE sourcechannel RENAME TO sourcechannel_old")
    source_channel = sa.Enum("SHOPIFY", "AMAZON", "LEGACY_3PL", name="sourcechannel")
    source_channel.create(op.get_bind(), checkfirst=False)
    op.execute(
        "ALTER TABLE unified_orders "
        "ALTER COLUMN source_channel TYPE sourcechannel "
        "USING source_channel::text::sourcechannel"
    )
    op.execute(
        "ALTER TABLE raw_ingests "
        "ALTER COLUMN source_channel TYPE sourcechannel "
        "USING source_channel::text::sourcechannel"
    )
    op.execute("DROP TYPE sourcechannel_old")

    op.execute("ALTER TYPE eventsource RENAME TO eventsource_old")
    event_source = sa.Enum(
        "SYSTEM",
        "SHOPIFY_WEBHOOK",
        "AMAZON_WEBHOOK",
        "LEGACY_3PL_POLL",
        "AGENT",
        "MANUAL",
        name="eventsource",
    )
    event_source.create(op.get_bind(), checkfirst=False)
    op.execute(
        "ALTER TABLE order_events "
        "ALTER COLUMN source TYPE eventsource "
        "USING source::text::eventsource"
    )
    op.execute("DROP TYPE eventsource_old")
