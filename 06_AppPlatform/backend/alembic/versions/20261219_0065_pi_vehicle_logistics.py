"""Independent shipment identifiers, customs declarations and physical countries."""
from alembic import op
import sqlalchemy as sa

revision = "20261219_0065"
down_revision = "20261219_0064"
branch_labels = None
depends_on = None


def upgrade() -> None:
    for field in ("logistics_no", "customs_status", "physical_country_code"):
        op.add_column("pi_vehicle_unit", sa.Column(field, sa.Text(), nullable=True), schema="ordering")


def downgrade() -> None:
    for field in ("physical_country_code", "customs_status", "logistics_no"):
        op.drop_column("pi_vehicle_unit", field, schema="ordering")
