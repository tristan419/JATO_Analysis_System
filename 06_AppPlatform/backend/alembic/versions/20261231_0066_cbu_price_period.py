"""Keep undated CBU rows and identify dated rows by their stable FOB period."""
from alembic import op
import sqlalchemy as sa

revision = "20261231_0066"
down_revision = "20261219_0065"
branch_labels = None
depends_on = None

TABLE = "country_material_finance"
REGULAR = "uq_ordering_country_material_finance_active"
PHASE = "uq_country_material_finance_period"


def upgrade() -> None:
    for table in (TABLE, TABLE + "_history"):
        op.add_column(table, sa.Column("period_id", sa.UUID(), nullable=True), schema="ordering")
    op.drop_index(REGULAR, table_name=TABLE, schema="ordering")
    op.create_index(REGULAR, TABLE, ["country_code", "material_code"], unique=True, schema="ordering",
                    postgresql_where=sa.text("is_active = true AND period_id IS NULL"))
    op.create_index(PHASE, TABLE, ["period_id"], unique=True, schema="ordering",
                    postgresql_where=sa.text("is_active = true AND period_id IS NOT NULL"))


def downgrade() -> None:
    for table in (TABLE, TABLE + "_history"):
        if op.get_bind().scalar(sa.text(f"SELECT 1 FROM ordering.{table} WHERE period_id IS NOT NULL LIMIT 1")):
            raise RuntimeError("Downgrade would discard the link to dated CBU values")
    op.drop_index(PHASE, table_name=TABLE, schema="ordering")
    op.drop_index(REGULAR, table_name=TABLE, schema="ordering")
    op.create_index(REGULAR, TABLE, ["country_code", "material_code"], unique=True, schema="ordering",
                    postgresql_where=sa.text("is_active = true"))
    for table in (TABLE, TABLE + "_history"):
        op.drop_column(table, "period_id", schema="ordering")
