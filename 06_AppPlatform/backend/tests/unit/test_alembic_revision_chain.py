from __future__ import annotations

import ast
import importlib.util
import re
from io import StringIO
from pathlib import Path

from alembic.migration import MigrationContext
from alembic.operations import Operations


VERSIONS_DIR = Path(__file__).resolve().parents[2] / "alembic" / "versions"
ALEMBIC_ENV = Path(__file__).resolve().parents[2] / "alembic" / "env.py"


def _literal_assignment(module: ast.Module, name: str) -> object:
    for node in module.body:
        if not isinstance(node, ast.Assign):
            continue
        if any(isinstance(target, ast.Name) and target.id == name for target in node.targets):
            return ast.literal_eval(node.value)
    raise AssertionError(f"missing Alembic assignment: {name}")


def _revision_values(value: object) -> set[str]:
    if value is None:
        return set()
    if isinstance(value, str):
        return {value}
    if isinstance(value, (tuple, list)):
        return {item for item in value if isinstance(item, str)}
    raise AssertionError(f"unsupported down_revision value: {value!r}")


def test_alembic_revision_chain_has_no_missing_parents() -> None:
    revisions: set[str] = set()
    parents_by_revision: dict[str, set[str]] = {}

    for path in VERSIONS_DIR.glob("*.py"):
        module = ast.parse(path.read_text(encoding="utf-8"))
        revision = _literal_assignment(module, "revision")
        assert isinstance(revision, str)
        assert revision not in revisions
        revisions.add(revision)
        parents_by_revision[revision] = _revision_values(
            _literal_assignment(module, "down_revision")
        )

    missing = {
        revision: sorted(parent for parent in parents if parent not in revisions)
        for revision, parents in parents_by_revision.items()
        if any(parent not in revisions for parent in parents)
    }
    assert missing == {}


def test_alembic_revision_chain_has_single_head() -> None:
    revisions: set[str] = set()
    parent_revisions: set[str] = set()

    for path in VERSIONS_DIR.glob("*.py"):
        module = ast.parse(path.read_text(encoding="utf-8"))
        revision = _literal_assignment(module, "revision")
        assert isinstance(revision, str)
        revisions.add(revision)
        parent_revisions.update(
            _revision_values(_literal_assignment(module, "down_revision"))
        )

    assert sorted(revisions - parent_revisions) == ["20261219_0065"]


def test_vehicle_logistics_migration_only_adds_nullable_fields() -> None:
    spec = importlib.util.spec_from_file_location(
        "pi_logistics_0065", VERSIONS_DIR / "20261219_0065_pi_vehicle_logistics.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    output = StringIO()
    module.op = Operations(MigrationContext.configure(dialect_name="postgresql", opts={"as_sql": True, "output_buffer": output}))
    module.upgrade()
    statements = [line.strip() for line in output.getvalue().splitlines() if line.strip()]
    assert sorted(statements) == [
        f"ALTER TABLE ordering.pi_vehicle_unit ADD COLUMN {name} TEXT;"
        for name in ("customs_status", "logistics_no", "physical_country_code")
    ]


def test_material_asset_trash_migration_only_adds_nullable_metadata_and_renditions() -> None:
    spec = importlib.util.spec_from_file_location("material_assets_0063", VERSIONS_DIR / "20261101_0063_material_asset_trash.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    output = StringIO()
    module.op = Operations(MigrationContext.configure(dialect_name="postgresql", opts={"as_sql": True, "output_buffer": output}))
    module.upgrade()
    sql = output.getvalue().upper()
    assert sql.count("ADD COLUMN DELETED_AT_UTC") == 3
    assert "ADD COLUMN THUMBNAIL BYTEA" in sql and "ADD COLUMN DISPLAY_IMAGE BYTEA" in sql
    assert not any(word in sql for word in ("UPDATE ", "DELETE FROM", "DROP TABLE", "CREATE TABLE"))


def test_material_assets_migration_matches_frozen_model_columns() -> None:
    spec = importlib.util.spec_from_file_location("material_assets_0062", VERSIONS_DIR / "20261031_0062_material_assets.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    output = StringIO()
    module.op = Operations(MigrationContext.configure(dialect_name="postgresql", opts={"as_sql": True, "output_buffer": output}))
    module.upgrade()
    sql = output.getvalue().upper()
    assert sql.count("CREATE TABLE ORDERING.MATERIAL_ASSET_") == 3
    assert sql.count("CREATED_AT_UTC") == 3 and sql.count("UPDATED_AT_UTC") == 3
    assert "VALUES_SNAPSHOT_JSON JSONB" in sql and "CONTENT BYTEA" in sql
    assert all(word not in sql for word in ("UPDATE ", "DELETE FROM", "INSERT INTO", "DROP TABLE"))


def test_country_column_trash_revision_only_extends_existing_constraints() -> None:
    spec = importlib.util.spec_from_file_location("country_trash_0061", VERSIONS_DIR / "20261028_0061_country_column_trash.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    output = StringIO()
    module.op = Operations(MigrationContext.configure(dialect_name="postgresql", opts={"as_sql": True, "output_buffer": output}))
    module.upgrade()
    sql = output.getvalue().upper()
    assert "COUNTRY_DELETED" in sql
    assert sql.count("ALTER TABLE ORDERING.COUNTRY_TEMPLATE_FOB_PERIOD") == 4
    assert all(word not in sql for word in ("UPDATE ", "DELETE FROM", "INSERT INTO", "CREATE TABLE", "DROP TABLE", "ALTER COLUMN"))


def test_custom_columns_revision_has_no_business_backfill() -> None:
    spec = importlib.util.spec_from_file_location("custom_columns_0060", VERSIONS_DIR / "20261018_0060_vehicle_custom_columns.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    output = StringIO()
    module.op = Operations(MigrationContext.configure(dialect_name="postgresql", opts={"as_sql": True, "output_buffer": output}))
    module.upgrade()
    sql = output.getvalue().upper()
    assert "CREATE TABLE ORDERING.VEHICLE_CUSTOM_COLUMN" in sql
    assert "ADD COLUMN CUSTOM_VALUES JSONB" in sql
    assert not any(re.search(rf"\b{word}\b", sql) for word in ("UPDATE", "DELETE", "TRUNCATE", "INSERT"))


def test_vehicle_engine_revision_only_adds_nullable_column() -> None:
    spec = importlib.util.spec_from_file_location("vehicle_engine_0059", VERSIONS_DIR / "20261017_0059_vehicle_engine_id.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    output = StringIO()
    module.op = Operations(MigrationContext.configure(dialect_name="postgresql", opts={"as_sql": True, "output_buffer": output}))
    module.upgrade()
    sql = output.getvalue().upper()
    assert "ALTER TABLE ORDERING.PI_VEHICLE_UNIT ADD COLUMN ENGINE_ID TEXT" in sql
    assert all(word not in sql for word in ("UPDATE", "DELETE", "TRUNCATE", "NOT NULL", "DEFAULT", "CREATE TABLE"))


def test_period_colour_release_revision_only_adds_nullable_scope() -> None:
    spec = importlib.util.spec_from_file_location(
        "period_colour_release_0057", VERSIONS_DIR / "20261015_0057_period_colour_release.py",
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    output = StringIO()
    module.op = Operations(MigrationContext.configure(
        dialect_name="postgresql", opts={"as_sql": True, "output_buffer": output},
    ))
    module.upgrade()
    sql = output.getvalue()
    assert "ALTER TABLE ordering.country_template_fob_period ADD COLUMN allowed_colour_codes JSONB" in sql
    assert all(word not in sql.upper() for word in ("UPDATE", "DELETE", "TRUNCATE", "NOT NULL", "DEFAULT", "CREATE TABLE"))


def test_default_colour_scope_revision_only_changes_existing_table_constraints() -> None:
    spec = importlib.util.spec_from_file_location("default_scope_0058", VERSIONS_DIR / "20261015_0058_default_colour_scope.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    output = StringIO()
    module.op = Operations(MigrationContext.configure(dialect_name="postgresql", opts={"as_sql": True, "output_buffer": output}))
    module.upgrade()
    sql = output.getvalue().upper()
    assert "ALTER COLUMN VALID_FROM DROP NOT NULL" in sql
    assert "ALTER COLUMN BASE_FOB_EUR DROP NOT NULL" in sql
    assert "CREATE UNIQUE INDEX" in sql and "VALID_FROM IS NULL" in sql
    assert all(word not in sql for word in ("UPDATE ", "DELETE ", "INSERT ", "TRUNCATE ", "CREATE TABLE"))


def test_optional_colour_hex_revision_only_changes_existing_nullability() -> None:
    spec = importlib.util.spec_from_file_location(
        "colour_standard_revision_0054", VERSIONS_DIR / "20261008_0054_colour_standard_optional_hex.py",
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    output = StringIO()
    module.op = Operations(MigrationContext.configure(
        dialect_name="postgresql", opts={"as_sql": True, "output_buffer": output},
    ))
    module.upgrade()
    assert "ALTER TABLE ordering.brand_colour_swatch_rule ALTER COLUMN colour_hex DROP NOT NULL" in output.getvalue()
    assert "UPDATE" not in output.getvalue()
    assert "DELETE" not in output.getvalue()
    module.downgrade()
    assert "ALTER COLUMN colour_hex SET NOT NULL" in output.getvalue()


def test_fob_period_deletion_intent_revision_preserves_active_periods_and_history() -> None:
    spec = importlib.util.spec_from_file_location(
        "fob_period_revision_0052", VERSIONS_DIR / "20261001_0052_fob_period_deletion_intent.py",
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    output = StringIO()
    module.op = Operations(MigrationContext.configure(
        dialect_name="postgresql", opts={"as_sql": True, "output_buffer": output},
    ))
    module.upgrade()
    sql = output.getvalue()
    assert "ADD COLUMN status TEXT DEFAULT 'active' NOT NULL" in sql
    assert "DROP CONSTRAINT uq_country_template_fob_period_start" in sql
    assert "CREATE UNIQUE INDEX uq_country_template_fob_period_start" in sql
    assert "WHERE status = 'active'" in sql
    assert "DELETE FROM" not in sql


def test_governance_revision_generates_isolated_postgresql_sql() -> None:
    revision_path = (
        VERSIONS_DIR / "20260714_0044_msrp_source_governance_foundation.py"
    )
    spec = importlib.util.spec_from_file_location(
        "governance_revision_0044",
        revision_path,
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    output = StringIO()
    context = MigrationContext.configure(
        dialect_name="postgresql",
        opts={"as_sql": True, "output_buffer": output},
    )
    module.op = Operations(context)

    module.upgrade()

    sql = output.getvalue()
    assert "CREATE TABLE msrp.governance_gate_decisions" in sql
    assert "CREATE TABLE msrp.result_correction_decisions" in sql
    assert "CREATE TABLE msrp.fx_normalization_runs" in sql
    assert "gate_decision_id UUID NOT NULL" in sql

    downgrade_output = StringIO()
    downgrade_context = MigrationContext.configure(
        dialect_name="postgresql",
        opts={"as_sql": True, "output_buffer": downgrade_output},
    )
    module.op = Operations(downgrade_context)
    module.downgrade()

    downgrade_sql = downgrade_output.getvalue()
    assert "DROP TABLE msrp.result_correction_decisions" in downgrade_sql
    assert "DROP TABLE msrp.fx_normalization_runs" in downgrade_sql
    assert "DROP TABLE msrp.governance_gate_decisions" in downgrade_sql


def test_evidence_contract_revision_generates_postgresql_sql() -> None:
    revision_path = (
        VERSIONS_DIR / "20260715_0045_msrp_observation_evidence_contract.py"
    )
    spec = importlib.util.spec_from_file_location(
        "evidence_contract_revision_0045",
        revision_path,
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    output = StringIO()
    context = MigrationContext.configure(
        dialect_name="postgresql",
        opts={"as_sql": True, "output_buffer": output},
    )
    module.op = Operations(context)

    module.upgrade()

    sql = output.getvalue()
    assert "ADD COLUMN source_version_id UUID" in sql
    assert "CREATE TABLE msrp.observation_evidence_links" in sql
    assert "evidence_refs_json JSONB DEFAULT '[]'::jsonb NOT NULL" in sql
    assert "ON DELETE CASCADE" not in sql


def test_template_lifecycle_revision_preserves_legacy_month_boundaries() -> None:
    revision_path = (
        VERSIONS_DIR / "20260929_0051_template_lifecycle_dates.py"
    )
    spec = importlib.util.spec_from_file_location(
        "template_lifecycle_revision_0051",
        revision_path,
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    output = StringIO()
    context = MigrationContext.configure(
        dialect_name="postgresql",
        opts={"as_sql": True, "output_buffer": output},
    )
    module.op = Operations(context)

    module.upgrade()

    sql = output.getvalue()
    assert "ADD COLUMN effective_from_date DATE" in sql
    assert "ADD COLUMN effective_to_date DATE" in sql
    assert "effective_from_month || '-01'" in sql
    assert "interval '1 month - 1 day'" in sql


def test_materialization_revision_adds_fk_backed_approval_provenance() -> None:
    revision_path = (
        VERSIONS_DIR
        / "20260715_0046_msrp_materialization_approval_gate.py"
    )
    spec = importlib.util.spec_from_file_location(
        "materialization_revision_0046",
        revision_path,
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    output = StringIO()
    context = MigrationContext.configure(
        dialect_name="postgresql",
        opts={"as_sql": True, "output_buffer": output},
    )
    module.op = Operations(context)

    module.upgrade()

    sql = output.getvalue()
    assert "CREATE TABLE msrp.materialization_approvals" in sql
    assert "CREATE TABLE msrp.materialization_approval_items" in sql
    assert "CREATE TABLE msrp.materialization_executions" in sql
    assert "governance_gate_decisions" in sql
    assert "idempotency_key TEXT NOT NULL" in sql
    assert "before_fact_refs_json JSONB" in sql
    assert "after_fact_refs_json JSONB" in sql
    assert "reserved_at_utc TIMESTAMP WITH TIME ZONE" in sql
    assert "executed_by_actor TEXT NOT NULL" in sql
    assert "editor_identity_source TEXT NOT NULL" in sql
    assert "executed_by_identity_source TEXT NOT NULL" in sql

    downgrade_output = StringIO()
    downgrade_context = MigrationContext.configure(
        dialect_name="postgresql",
        opts={"as_sql": True, "output_buffer": downgrade_output},
    )
    module.op = Operations(downgrade_context)
    module.downgrade()

    downgrade_sql = downgrade_output.getvalue()
    assert "DROP TABLE msrp.materialization_executions" in downgrade_sql
    assert "DROP TABLE msrp.materialization_approval_items" in downgrade_sql
    assert "DROP TABLE msrp.materialization_approvals" in downgrade_sql


def test_alembic_metadata_registers_governance_and_materialization_models() -> None:
    env_text = ALEMBIC_ENV.read_text(encoding="utf-8")
    assert "import app.db.msrp_source_governance_models" in env_text
    assert "import app.db.msrp_materialization_models" in env_text

    from app.db.base import Base
    import app.db.msrp_materialization_models  # noqa: F401
    import app.db.msrp_source_governance_models  # noqa: F401

    assert "msrp.governance_gate_decisions" in Base.metadata.tables
    assert "msrp.materialization_approvals" in Base.metadata.tables
    assert "msrp.materialization_executions" in Base.metadata.tables


def test_alembic_env_uses_the_application_sync_database_url_normalizer() -> None:
    env_text = ALEMBIC_ENV.read_text(encoding="utf-8")

    assert "from app.db.session import _sync_database_url" in env_text
    assert "_sync_url = _sync_database_url(_raw_url)" in env_text
    assert "psycopg2" not in env_text
