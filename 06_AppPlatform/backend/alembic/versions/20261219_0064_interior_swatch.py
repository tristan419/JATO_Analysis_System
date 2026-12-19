"""Optional shared interior swatch. No backfill of existing photos."""
from alembic import op
import sqlalchemy as sa

revision = "20261219_0064"
down_revision = "20261101_0063"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("material_asset_group", sa.Column("interior_hex", sa.String(15)), schema="ordering")


def downgrade() -> None:
    op.drop_column("material_asset_group", "interior_hex", schema="ordering")
