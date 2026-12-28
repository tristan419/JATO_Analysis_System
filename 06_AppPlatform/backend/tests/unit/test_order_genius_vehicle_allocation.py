import json
import re
import os
import subprocess
import sys
from io import BytesIO
from datetime import date, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import uuid4
from zipfile import ZipFile

import openpyxl
import pytest
from fastapi import HTTPException, UploadFile
from sqlalchemy import MetaData, create_engine
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import Session

from app.db import models
from app.core.security import UserContext, validate_country_access
from app.api.routes import order_genius_vehicle_allocation as vehicle_route
from app.api.routes import order_genius as colour_route
from app.api.routes.order_genius_vehicle_allocation import _normalise_import_rows_payload
from app.infra import order_genius_repository as order_repo
from app.infra import order_genius_vehicle_repository as vehicle_repo
from app.services import order_genius_service as order_service
from app.services import order_genius_vehicle_service as vehicle_service
from app.services.order_genius_vehicle_exporter import generate_vehicle_allocation_excel, generate_vehicle_pivot_excel
from app.services.order_genius_vehicle_import_parser import (
    parse_vehicle_allocation_xlsx,
    parse_vehicle_vin_list_xlsx,
)
from app.services.order_genius_vehicle_service import (
    _ensure_vehicle_units_for_line_allocations,
    _line_items_from_order_quantities,
    _line_payload_from_material,
    _resolve_pi_pricing_date,
    _market_country_codes_for_line_items,
    build_car_code,
    build_pi_code,
    build_pi_line_code,
    bulk_update_vehicle_units,
    generate_from_order_matrix,
    get_order_matrix_allocation_plan,
    parse_car_code,
    parse_pi_code,
)
from app.services.vehicle_status_flow_config import get_vehicle_status_flow_config


@compiles(JSONB, "sqlite")
def compile_vehicle_jsonb_sqlite(_type, _compiler, **_kw):
    return "JSON"


@pytest.fixture
def vehicle_db():
    database_url = os.environ.get("JATO_TEST_VEHICLE_DATABASE_URL", "sqlite://")
    if database_url != "sqlite://":
        assert database_url.rsplit("/", 1)[-1].startswith("jato_test_"), "Use a disposable test database"
    engine = create_engine(
        database_url,
        execution_options={"schema_translate_map": {"ordering": None, "auth": None}},
    )
    metadata = MetaData()
    for model in (
        models.User,
        models.RoleUpgradeRequest,
        models.MaterialBaselineVersion,
        models.MaterialSkuMaster,
        models.MaterialSkuRemarkHistory,
        models.CountrySkuFobResolved,
        models.BrandColourSurchargeRule,
        models.BrandColourSwatchRule,
        models.SpecialColourSurchargeRule,
        models.CountryTemplateFobPeriod,
        models.OrderQuantityCell,
        models.QuantityCellHistory,
        models.PiOrderHeader,
        models.PiOrderLine,
        models.PiOrderLineAllocation,
        models.PiVehicleUnit,
        models.VehicleCustomColumn,
        models.CountryMaterialFinance,
        models.CountryMaterialFinanceHistory,
    ):
        table = model.__table__.to_metadata(metadata)
        for column in table.columns:
            if isinstance(column.type, JSONB) and column.server_default is not None:
                column.server_default = None
        for index in table.indexes:
            predicate = index.dialect_options["postgresql"].get("where")
            if predicate is not None:
                index.dialect_options["sqlite"]["where"] = predicate
    metadata.create_all(engine)
    if engine.dialect.name == "sqlite":
        with engine.connect() as connection:
            connection.exec_driver_sql("PRAGMA foreign_keys=ON")
            connection.connection.driver_connection.create_function("substring", 2, lambda value, pattern:
                (match.group(0) if (match := re.search(pattern, value or "")) else None))
    with Session(engine) as session:
        baseline = order_repo.create_baseline_version(
            session,
            "historical-test.xlsx",
            None,
            "historical-test",
            "tester",
        )
        session.flush()
        session.info["baseline"] = baseline.baseline_version_id
        yield session
    if engine.dialect.name != "sqlite":
        metadata.drop_all(engine)
    engine.dispose()


def test_vehicle_allocation_code_generation_rules() -> None:
    pi_code = build_pi_code("ro", 2026, 7, 1)
    line_code = build_pi_line_code(pi_code, 2)
    car_code = build_car_code("ro", 2026, 7, 1, 2, 12)

    assert pi_code == "PI-RO-202607-001"
    assert line_code == "PI-RO-202607-001-L02"
    assert car_code == "CAR-RO-2607-001-L02-0012"
    assert parse_pi_code(pi_code) == {
        "countryCode": "RO",
        "scopeCode": "RO",
        "year": 2026,
        "month": 7,
        "sequence": 1,
        "orderMonth": "2026-07",
    }
    assert parse_pi_code(build_pi_code("NORDIC", 2026, 7, 1)) == {
        "countryCode": "NORDIC",
        "scopeCode": "NORDIC",
        "year": 2026,
        "month": 7,
        "sequence": 1,
        "orderMonth": "2026-07",
    }
    assert parse_car_code(car_code) == {
        "countryCode": "RO",
        "yearSuffix": 26,
        "month": 7,
        "piSequence": 1,
        "lineSequence": 2,
        "unitSequence": 12,
    }


def test_vehicle_status_flow_config_exposes_default_contract() -> None:
    config = get_vehicle_status_flow_config("se", None)

    assert config["countryCode"] == "SE"
    assert config["orderingAccountCode"] is None
    assert config["source"] == "default"
    assert [item["key"] for item in config["logistics"]][:2] == ["pending", "in_production"]
    assert config["logistics"][-1]["terminal"] is True
    assert config["allocation"][0]["allowedTransitions"] == ["reserved", "allocated", "cancelled"]


def test_vehicle_status_flow_config_prefers_ordering_account_override() -> None:
    config = get_vehicle_status_flow_config("dk", "ncg")

    assert config["countryCode"] == "DK"
    assert config["orderingAccountCode"] == "NCG"
    assert config["source"] == "ordering_account"
    labels_by_key = {item["key"]: item["labelZh"] for item in config["logistics"]}
    assert labels_by_key["pending"] == "已下单"
    assert labels_by_key["on_vessel"] == "海运途中"
    assert labels_by_key["in_warehouse"] == "总代库存"
    assert labels_by_key["ready_for_pickup"] == "经销商库存"
    assert labels_by_key["delivered"] == "已交付并注册"
    assert config["allocation"][0]["allowedTransitions"] == ["reserved", "allocated", "cancelled"]


def test_vehicle_status_flow_config_returns_independent_steps() -> None:
    first = get_vehicle_status_flow_config("se", None)
    first["logistics"][0]["allowedTransitions"].append("mutated")

    second = get_vehicle_status_flow_config("se", None)

    assert "mutated" not in second["logistics"][0]["allowedTransitions"]


def test_vehicle_status_flow_route_validates_country_access(monkeypatch) -> None:
    calls: list[tuple[str, str, str]] = []

    def fake_validate_country_access(session, username, role, country):
        calls.append((username, role, country))

    monkeypatch.setattr(vehicle_route, "validate_country_access", fake_validate_country_access)

    config = vehicle_route.get_status_flow_config(
        country="dk",
        ordering_account="ncg",
        session=object(),
        user=SimpleNamespace(name="tester", role="viewer"),
    )

    assert calls == [("tester", "viewer", "DK")]
    assert config["countryCode"] == "DK"
    assert config["orderingAccountCode"] == "NCG"
    assert config["source"] == "ordering_account"


def test_vehicle_status_flow_route_allows_default_viewer_without_country(monkeypatch) -> None:
    calls: list[tuple[str, str, str]] = []

    def fake_validate_country_access(session, username, role, country):
        calls.append((username, role, country))

    monkeypatch.setattr(vehicle_route, "validate_country_access", fake_validate_country_access)

    config = vehicle_route.get_status_flow_config(
        country=None,
        ordering_account=None,
        session=object(),
        user=SimpleNamespace(name="tester", role="viewer"),
    )

    assert calls == []
    assert config["countryCode"] is None
    assert config["source"] == "default"


def test_vehicle_allocation_export_has_eta_column_after_etd() -> None:
    buffer = generate_vehicle_allocation_excel([
        {
            "piCode": "PI-RO-202607-001",
            "officialPiNo": "OFF-1",
            "carCode": "CAR-RO-2607-001-L02-0012",
            "vin": None,
            "materialCode": "T7151RYKUMH0001",
            "etd": "2026-07-12",
            "eta": "2026-08-02",
            "countryCode": "RO",
        }
    ])
    workbook = openpyxl.load_workbook(buffer, data_only=True)
    try:
        ws = workbook["Vehicle Allocation"]
        headers = [ws.cell(row=1, column=col).value for col in range(1, ws.max_column + 1)]
        assert headers[headers.index("ETD") + 1] == "ETA"
        assert headers.count("ETD") == 1
        assert ws.cell(row=2, column=headers.index("ETD") + 1).value == "2026-07-12"
        assert ws.cell(row=2, column=headers.index("ETA") + 1).value == "2026-08-02"
    finally:
        workbook.close()


def test_vehicle_allocation_import_parser_maps_eta(tmp_path: Path) -> None:
    workbook = openpyxl.Workbook()
    ws = workbook.active
    ws.append(["PI Code", "Car Code", "VIN", "ETD", "ETA", "Country"])
    ws.append([
        "PI-RO-202607-001",
        "CAR-RO-2607-001-L02-0012",
        "",
        "2026-07-12",
        "2026-08-02",
        "RO",
    ])
    path = tmp_path / "vehicle-allocation.xlsx"
    workbook.save(path)
    workbook.close()

    rows = parse_vehicle_allocation_xlsx(path)

    assert rows == [
        {
            "sourceRow": 2,
            "pi_code": "PI-RO-202607-001",
            "car_code": "CAR-RO-2607-001-L02-0012",
            "vin": None,
            "etd": "2026-07-12",
            "eta": "2026-08-02",
            "country_code": "RO",
        }
    ]


def test_export_visible_columns_preserves_order_and_price_snapshot():
    buffer = generate_vehicle_allocation_excel([{"carCode": "CAR-1", "fobEur": 12345, "remark": "=unsafe", "modelName": "JAECOO5", "version": "Select"}], ["remark", "fobEur", "config", "carCode"])
    workbook = openpyxl.load_workbook(buffer, data_only=False)
    try:
        assert list(workbook.active.values) == [("Note / 备注", "FOB (EUR)", "Config", "Car Code"), ("'=unsafe", 12345, "JAECOO5 / Select", "CAR-1")]
    finally:
        workbook.close()
    from xml.etree import ElementTree
    with ZipFile(buffer) as archive:
        fonts = ElementTree.fromstring(archive.read("xl/styles.xml")).find("{http://schemas.openxmlformats.org/spreadsheetml/2006/main}fonts")
        assert [child.tag.rsplit("}", 1)[-1] for child in fonts[1]] == ["b", "sz", "color", "name"]
    with pytest.raises(ValueError, match="Invalid export columns"):
        generate_vehicle_allocation_excel([], ["not-a-column"])


def test_cross_pi_pivot_exports_formulas_caches_and_exact_source_without_repricing():
    rows = [{"carCode": "A", "piCode": "PI-A", "countryCode": "CH", "orderMonth": "2026-08", "vin": "VIN-A", "fobEur": 12345},
            {"carCode": "B", "piCode": "PI-B", "countryCode": "SE", "orderMonth": "2026-09", "vin": None, "fobEur": None},
            {"carCode": "C", "piCode": "PI-C", "countryCode": "CH", "orderMonth": "2026-09", "vin": None, "fobEur": 100}]
    data = generate_vehicle_pivot_excel(rows + rows[:1], {"rows": ["countryCode"], "columns": ["orderMonth"], "measures": ["fob"], "filters": {}}).getvalue()
    wb = openpyxl.load_workbook(BytesIO(data), data_only=True)
    assert wb.sheetnames == ["Pivot", "Source vehicles"]
    assert wb["Pivot"]["D4"].value == 12445
    assert wb["Source vehicles"].max_row == 4
    assert "missing FOB: 1" in wb["Pivot"]["A6"].value
    formulas = openpyxl.load_workbook(BytesIO(data), data_only=False)
    assert formulas["Pivot"]["B2"].value.startswith("=SUMIFS(")
    with pytest.raises(ValueError, match="Invalid pivot"):
        generate_vehicle_pivot_excel(rows, {"rows": ["countryCode"], "column": [], "measure": "fob"})


def test_joint_export_retains_only_chosen_pi_codes_and_rejects_foreign_targets(vehicle_db, mixed_market_pi):
    first, cars = mixed_market_pi
    second, other = _vin_fill_pi(vehicle_db, quantity=2)
    view = vehicle_service.list_vehicle_units(vehicle_db, pi_codes=[second], page=1, page_size=50000)
    assert {row["carCode"] for row in view["items"]} == {car.car_code for car in other}
    result = vehicle_service.export_vehicle_units(vehicle_db, pi_codes=[first, second], car_codes=[cars[0].car_code, other[0].car_code], page=1, page_size=50000)
    wb = openpyxl.load_workbook(result, data_only=True)
    assert wb.active.max_row == 3
    with pytest.raises(HTTPException) as denied:
        vehicle_route.export_vehicle_allocation({"piCodes": [first, second], "carCodes": [cars[-1].car_code]}, vehicle_db,
                                               UserContext(role="order_filler", name="ch-filler"))
    assert denied.value.status_code == 403
    with pytest.raises(HTTPException) as stale:
        vehicle_service.export_vehicle_units(vehicle_db, pi_codes=[second], car_codes=[cars[0].car_code], page=1, page_size=50000)
    assert stale.value.status_code == 409


def test_vehicle_allocation_vin_list_parser_reads_single_column_without_header(tmp_path: Path) -> None:
    workbook = openpyxl.Workbook()
    ws = workbook.active
    ws.append(["LVUGTBHD5TC114629"])
    ws.append(["LNNBDDEH0TG030197"])
    path = tmp_path / "vin-only.xlsx"
    workbook.save(path)
    workbook.close()

    rows = parse_vehicle_vin_list_xlsx(path)

    assert rows == [
        "LVUGTBHD5TC114629",
        "LNNBDDEH0TG030197",
    ]


def test_vehicle_allocation_vin_list_parser_prefers_vin_header_column(tmp_path: Path) -> None:
    workbook = openpyxl.Workbook()
    ws = workbook.active
    ws.append(["Material", "VIN", "Remark"])
    ws.append(["T7000", "LVUGTBHD5TC114629", "ready"])
    ws.append(["T7001", "LNNBDDEH0TG030197", ""])
    path = tmp_path / "vin-column.xlsx"
    workbook.save(path)
    workbook.close()

    rows = parse_vehicle_vin_list_xlsx(path)

    assert rows == [
        "LVUGTBHD5TC114629",
        "LNNBDDEH0TG030197",
    ]


def test_vehicle_allocation_import_preview_rejects_invalid_vin(monkeypatch) -> None:
    monkeypatch.setattr(vehicle_repo, "get_vehicle_by_vin", lambda session, vin: None)

    preview = vehicle_service.preview_vehicle_import(
        object(),
        [{"sourceRow": 2, "vin": "SHORTVIN"}],
    )

    assert preview["status"] == "error"
    assert preview["errors"] == ["Row 2: VIN format is invalid"]
    assert preview["previewRows"][0]["vin"] == "SHORTVIN"


def test_vehicle_allocation_import_rows_payload_adds_source_rows() -> None:
    rows = _normalise_import_rows_payload({
        "rows": [
            {"pi_code": "PI-SE-202607-001", "vin": "LVTDB21B9RD123456"},
            {"sourceRow": 9, "pi_code": "PI-SE-202607-001", "vin": "LVTDB21B9RD123457"},
        ],
    })

    assert rows == [
        {"sourceRow": 1, "pi_code": "PI-SE-202607-001", "vin": "LVTDB21B9RD123456"},
        {"sourceRow": 9, "pi_code": "PI-SE-202607-001", "vin": "LVTDB21B9RD123457"},
    ]


def test_vehicle_allocation_import_rows_payload_rejects_non_objects() -> None:
    with pytest.raises(HTTPException) as exc:
        _normalise_import_rows_payload({"rows": ["bad-row"]})

    assert exc.value.status_code == 400
    assert "rows[0] must be an object" in exc.value.detail


@pytest.mark.parametrize("wrapped", [True, False])
def test_vehicle_allocation_import_rows_preview_creates_apply_session(tmp_path: Path, monkeypatch, wrapped: bool) -> None:
    preview_rows: list[dict] = []

    def fake_preview(session, rows):
        preview_rows.extend(rows)
        return {
            "totalRows": len(rows),
            "newHeaders": 0,
            "newLines": 0,
            "newUnits": 0,
            "updatedUnits": len(rows),
            "warnings": [],
            "errors": [],
            "previewRows": [],
            "status": "ok",
        }

    monkeypatch.setattr(vehicle_route, "IMPORT_SESSION_DIR", tmp_path)
    monkeypatch.setattr(vehicle_route, "uuid4", lambda: "parsed-rows-session")
    monkeypatch.setattr(vehicle_route, "_validate_import_access", lambda session, user, rows: None)
    monkeypatch.setattr(vehicle_route, "preview_vehicle_import", fake_preview)

    rows = [{"pi_code": "PI-SE-202607-001", "vin": "LVTDB21B9RD123456"}]
    result = vehicle_route.preview_import_rows(
        {"rows": rows} if wrapped else rows,
        session=object(),
        user=SimpleNamespace(name="tester", role="admin"),
    )

    session_path = tmp_path / "parsed-rows-session.json"

    assert result["importId"] == "parsed-rows-session"
    assert preview_rows == [{"sourceRow": 1, "pi_code": "PI-SE-202607-001", "vin": "LVTDB21B9RD123456"}]
    assert json.loads(session_path.read_text()) == {
        "rows": [{"sourceRow": 1, "pi_code": "PI-SE-202607-001", "vin": "LVTDB21B9RD123456"}],
        "source": "parsed_rows",
    }


def test_line_payload_uses_bom_admin_and_country_fob(monkeypatch) -> None:
    sku = SimpleNamespace(
        material_code="T7151RYKUMH0001",
        bom_template="O9-EX-BLACK",
        brand="OMODA",
        model_name="OMODA9",
        version="Exclusive",
        powertrain="PHEV",
        exterior_color_name="Black Warrior",
        exterior_color_code="CL",
        interior_color_name="Black Red",
        interior_colour_code="BR",
    )
    fob = SimpleNamespace(final_fob_eur=21200)
    monkeypatch.setattr(order_repo, "get_sku_by_material_code_any_status", lambda session, material_code: sku)
    monkeypatch.setattr(order_repo, "get_fob_for_country_sku", lambda session, country, material_code: fob)

    payload = _line_payload_from_material(
        session=object(),
        country="RO",
        material_code="T7151RYKUMH0001",
        item={"materialCode": "T7151RYKUMH0001", "quantity": 2},
    )

    assert payload["bom"] == "O9-EX-BLACK"
    assert payload["brand"] == "OMODA"
    assert payload["modelName"] == "OMODA9"
    assert payload["exteriorColorName"] == "Black Warrior"
    assert payload["interiorColorName"] == "Black Red"
    assert payload["fobEur"] == 21200


def test_line_payload_uses_order_date_period_and_saved_colour_tier(monkeypatch) -> None:
    sku = SimpleNamespace(
        material_code="T7151RYKUMH0001",
        bom_template="T7151R**MH0001",
        brand="JAECOO",
        model_name="JAECOO7",
        version="Luxury",
        powertrain="PHEV",
        exterior_color_name="Black & White",
        exterior_color_code="ZE",
        interior_color_name="Black",
        interior_colour_code="BK",
        colour_tier="dual",
    )
    period = SimpleNamespace(
        country_template_fob_period_id="period-1",
        valid_from=date(2026, 7, 1),
        valid_to=date(2026, 7, 31),
        base_fob_eur=19000,
        allowed_colour_codes=None,
    )
    monkeypatch.setattr(order_repo, "get_sku_by_material_code_any_status", lambda *_args: sku)
    monkeypatch.setattr(order_repo, "get_fob_for_country_sku", lambda *_args: SimpleNamespace(final_fob_eur=19000))
    monkeypatch.setattr(order_repo, "resolve_country_template_fob_period", lambda *_args, **_kwargs: period)
    monkeypatch.setattr(order_repo, "resolve_effective_colour_tier", lambda _sku: "dual")
    monkeypatch.setattr(
        order_repo,
        "resolve_colour_surcharge_for_sku",
        lambda *_args: {"status": "matched_amount", "amount": 300, "source": "brand_tier"},
    )

    payload = _line_payload_from_material(
        object(),
        "CH",
        sku.material_code,
        {"materialCode": sku.material_code},
        pricing_date=date(2026, 7, 20),
    )

    assert payload["fobEur"] == 19300


def test_historical_undated_fob_requires_explicit_confirmation(monkeypatch) -> None:
    sku = SimpleNamespace(
        material_code="OLD",
        bom_template="OLD**001",
        brand="JAECOO",
        model_name="JAECOO7",
        version="Luxury",
        powertrain="PHEV",
        exterior_color_name="Khaki white",
        exterior_color_code="BW",
        interior_color_name="Black",
        interior_colour_code="BK",
    )
    monkeypatch.setattr(order_repo, "get_current_baseline_sku_by_code", lambda *_args: sku)
    monkeypatch.setattr(order_repo, "get_fob_for_country_sku", lambda *_args: SimpleNamespace(final_fob_eur=19000))
    monkeypatch.setattr(
        vehicle_service,
        "resolve_date_effective_fob",
        lambda *_args, **_kwargs: (None, None, None),
    )

    with pytest.raises(HTTPException, match="undated legacy FOB"):
        _line_payload_from_material(
            object(), "CH", "OLD", {"materialCode": "OLD"},
            pricing_date=date(2026, 8, 20), historical_backfill=True,
        )

    payload = _line_payload_from_material(
        object(), "CH", "OLD", {"materialCode": "OLD"},
        pricing_date=date(2026, 8, 20), historical_backfill=True,
        confirm_undated_default=True,
    )
    assert payload["fobEur"] == 19000


def test_historical_pi_scope_requires_confirmation_date_and_nonfuture_month(monkeypatch) -> None:
    sku = SimpleNamespace(material_code="OLD")
    monkeypatch.setattr(order_repo, "get_current_baseline_sku_by_code", lambda *_args: sku)
    monkeypatch.setattr(order_repo, "resolve_effective_lifecycle_status", lambda *_args: "historical")
    monkeypatch.setattr(order_repo, "resolve_effective_colour_tier", lambda *_args: "single")
    monkeypatch.setattr(
        order_repo,
        "resolve_colour_surcharge_for_sku",
        lambda *_args: {"amount": 0, "source": "single"},
    )
    monkeypatch.setattr(
        order_repo,
        "get_fob_for_country_sku",
        lambda *_args: SimpleNamespace(colour_surcharge_eur=None),
    )
    today = date.today()
    items = [{"materialCode": "OLD", "quantity": 1}]

    with pytest.raises(HTTPException, match="explicit confirmation"):
        vehicle_service._validate_historical_backfill_request(
            object(), "CH", items, today.year, today.month, today, True, False, True,
        )
    with pytest.raises(HTTPException, match="requires an orderDate"):
        vehicle_service._validate_historical_backfill_request(
            object(), "CH", items, today.year, today.month, None, True, True, True,
        )

    future_year = today.year + (1 if today.month == 12 else 0)
    future_month = 1 if today.month == 12 else today.month + 1
    with pytest.raises(HTTPException, match="future month"):
        vehicle_service._validate_historical_backfill_request(
            object(), "CH", items, future_year, future_month, today, True, True, True,
        )

    assert vehicle_service._validate_historical_backfill_request(
        object(), "CH", items, today.year, today.month, today, True, True, True,
    ) == {"OLD"}


def test_historical_pi_requires_surcharge_confirmation_when_evidence_differs(monkeypatch) -> None:
    sku = SimpleNamespace(material_code="OLD")
    monkeypatch.setattr(order_repo, "get_current_baseline_sku_by_code", lambda *_args: sku)
    monkeypatch.setattr(order_repo, "resolve_effective_lifecycle_status", lambda *_args: "historical")
    monkeypatch.setattr(order_repo, "resolve_effective_colour_tier", lambda *_args: "dual")
    monkeypatch.setattr(
        order_repo,
        "resolve_colour_surcharge_for_sku",
        lambda *_args: {"amount": 300, "source": "brand_tier"},
    )
    monkeypatch.setattr(
        order_repo,
        "get_fob_for_country_sku",
        lambda *_args: SimpleNamespace(colour_surcharge_eur=200),
    )
    today = date.today()
    items = [{"materialCode": "OLD", "quantity": 1}]

    with pytest.raises(HTTPException, match="surcharge evidence differs"):
        vehicle_service._validate_historical_backfill_request(
            object(), "CH", items, today.year, today.month, today, True, True, False,
        )

    assert vehicle_service._validate_historical_backfill_request(
        object(), "CH", items, today.year, today.month, today, True, True, True,
    ) == {"OLD"}


def test_historical_fob_override_requires_reason_and_is_saved_in_line_remark() -> None:
    with pytest.raises(HTTPException, match="requires a reason"):
        vehicle_service._apply_historical_price_override(
            {"fobEur": 19000}, {"historicalFobOverrideEur": 19100}, True,
        )

    payload = vehicle_service._apply_historical_price_override(
        {"fobEur": 19000, "remark": "Imported history"},
        {"historicalFobOverrideEur": 19100, "historicalPriceReason": "signed PI evidence"},
        True,
    )
    assert payload["fobEur"] == 19100
    assert payload["remark"] == "Imported history | Historical price override: signed PI evidence"


def test_historical_override_survives_country_allocation_normalisation() -> None:
    allocations = vehicle_service._line_item_allocations(
        {
            "quantity": 2,
            "historicalFobOverrideEur": 19100,
            "historicalPriceReason": "signed PI evidence",
            "allocations": [{"countryCode": "CH", "quantity": 2}],
        },
        "CH",
    )

    assert allocations == [{
        "countryCode": "CH",
        "quantity": 2,
        "fobEur": None,
        "historicalFobOverrideEur": 19100,
        "historicalPriceReason": "signed PI evidence",
    }]


def test_pi_requires_order_date_when_one_month_crosses_fob_periods(monkeypatch) -> None:
    sku = SimpleNamespace(bom_template="T7151R**MH0001", colour_tier="single", lifecycle_status="active")
    periods = [
        SimpleNamespace(valid_from=date(2026, 7, 1), valid_to=date(2026, 7, 14), base_fob_eur=1000, allowed_colour_codes=None),
        SimpleNamespace(valid_from=date(2026, 7, 20), valid_to=None, base_fob_eur=1000, allowed_colour_codes=None),
    ]
    monkeypatch.setattr(order_repo, "get_sku_by_material_code_any_status", lambda *_args: sku)
    monkeypatch.setattr(order_repo, "list_country_template_fob_periods", lambda *_args: periods)

    with pytest.raises(HTTPException) as exc:
        _resolve_pi_pricing_date(object(), "CH", "SKU", 2026, 7, None)

    assert exc.value.status_code == 409
    assert "choose an available orderDate" in str(exc.value.detail)


def test_pi_can_use_single_period_covering_whole_month_without_order_date(monkeypatch) -> None:
    sku = SimpleNamespace(bom_template="T7151R**MH0001", colour_tier="single", lifecycle_status="active")
    periods = [SimpleNamespace(valid_from=date(2026, 7, 1), valid_to=date(2026, 7, 31), base_fob_eur=1000, allowed_colour_codes=None)]
    monkeypatch.setattr(order_repo, "get_sku_by_material_code_any_status", lambda *_args: sku)
    monkeypatch.setattr(order_repo, "list_country_template_fob_periods", lambda *_args: periods)

    assert _resolve_pi_pricing_date(object(), "CH", "SKU", 2026, 7, None) == date(2026, 7, 1)


def test_pi_does_not_fall_back_when_configured_periods_leave_month_gap(monkeypatch) -> None:
    sku = SimpleNamespace(bom_template="T**001")
    periods = [SimpleNamespace(valid_from=date(2026, 1, 1), valid_to=date(2026, 1, 31), base_fob_eur=1000)]
    monkeypatch.setattr(order_repo, "get_sku_by_material_code_any_status", lambda *_args: sku)
    monkeypatch.setattr(order_repo, "list_country_template_fob_periods", lambda *_args: periods)

    with pytest.raises(HTTPException) as exc:
        _resolve_pi_pricing_date(object(), "CH", "SKU", 2026, 2, None)

    assert exc.value.status_code == 409
    assert "No country FOB" in str(exc.value.detail)


def test_header_pricing_date_reuses_pi_month_and_order_date(monkeypatch) -> None:
    calls = []
    header = SimpleNamespace(
        country_code="CH",
        order_month="2026-07",
        order_date=date(2026, 7, 20),
    )

    def fake_resolve(session, country, material_code, year, month, requested_date):
        calls.append((country, material_code, year, month, requested_date))
        return requested_date

    monkeypatch.setattr(vehicle_service, "_resolve_pi_pricing_date", fake_resolve)

    resolved = vehicle_service._resolve_header_pricing_date(object(), header, "SKU")

    assert resolved == date(2026, 7, 20)
    assert calls == [("CH", "SKU", 2026, 7, date(2026, 7, 20))]


def test_updating_pi_line_metadata_does_not_reprice_saved_fob(monkeypatch) -> None:
    line = SimpleNamespace(
        pi_code="PI-CH-202607-001",
        pi_line_id=uuid4(),
        material_code="SKU",
        fob_eur=1300,
        quantity=2,
        amount_eur=2600,
        remark=None,
        row_version=0,
        updated_by=None,
    )
    header = SimpleNamespace(country_code="CH")
    session = SimpleNamespace(flush=lambda: None)
    monkeypatch.setattr(vehicle_repo, "get_line_by_code", lambda *_args: line)
    monkeypatch.setattr(vehicle_repo, "get_header_by_code", lambda *_args: header)
    monkeypatch.setattr(vehicle_repo, "list_allocations_by_line", lambda *_args: [])
    monkeypatch.setattr(vehicle_service, "_sync_vehicles_from_line", lambda *_args: None)
    monkeypatch.setattr(vehicle_service, "_pi_colour_hex_map", lambda _: {})
    monkeypatch.setattr(vehicle_service, "line_to_dict", lambda row, _colours: {"fobEur": float(row.fob_eur)})
    monkeypatch.setattr(
        vehicle_service,
        "_line_payload_from_material",
        lambda *_args, **_kwargs: pytest.fail("metadata-only update must not reprice the line"),
    )

    result = vehicle_service.update_pi_line(session, "PI-CH-202607-001-L01", {"remark": "checked"}, "tester")

    assert result["fobEur"] == 1300
    assert line.amount_eur == 2600
    assert line.remark == "checked"


def test_line_items_can_be_built_from_selection_quantities(monkeypatch) -> None:
    cells = [
        SimpleNamespace(material_code="A", quantity=2, fob_eur=100),
        SimpleNamespace(material_code="B", quantity=1, fob_eur=200),
    ]
    calls = []

    def fake_list_quantities(session, country_code, order_year, order_month, positive_only):
        calls.append((country_code, order_year, order_month, positive_only))
        return cells

    monkeypatch.setattr(order_repo, "list_quantities_for_country_month", fake_list_quantities)

    items = _line_items_from_order_quantities(object(), "RO", 2026, 7)

    assert calls == [("RO", 2026, 7, True)]
    assert items == [
        {"materialCode": "A", "quantity": 2, "fobEur": 100.0},
        {"materialCode": "B", "quantity": 1, "fobEur": 200.0},
    ]


def test_order_matrix_plan_uses_remaining_quantities(monkeypatch) -> None:
    cells = [
        SimpleNamespace(material_code="A", quantity=3, fob_eur=100),
        SimpleNamespace(material_code="B", quantity=1, fob_eur=200),
    ]
    existing_allocation = SimpleNamespace(
        pi_line_allocation_id="alloc-1",
        pi_code="PI-RO-202607-001",
        pi_line_code="PI-RO-202607-001-L01",
        market_country_code="RO",
        order_year=2026,
        order_month=7,
        material_code="A",
        quantity=2,
        fob_eur=100,
    )

    monkeypatch.setattr(
        order_repo,
        "list_quantities_for_country_month",
        lambda session, country_code, order_year, order_month, positive_only: cells,
    )
    monkeypatch.setattr(
        vehicle_repo,
        "list_allocations_for_country_month",
        lambda session, country_code, order_year, order_month: [existing_allocation],
    )
    monkeypatch.setattr(
        vehicle_repo,
        "list_lines_without_allocations_for_country_month",
        lambda session, country_code, order_month: [],
    )
    monkeypatch.setattr(
        vehicle_repo,
        "count_vehicles_for_line_country",
        lambda session, pi_line_code, country_code: 2,
    )
    monkeypatch.setattr(
        vehicle_service,
        "_line_payload_from_material",
        lambda session, country, material_code, item: {
            **item,
            "materialCode": material_code,
            "modelName": f"Model {material_code}",
        },
    )
    monkeypatch.setattr(
        vehicle_service,
        "allocation_to_dict",
        lambda allocation: {
            "materialCode": allocation.material_code,
            "quantity": allocation.quantity,
            "piLineCode": allocation.pi_line_code,
        },
    )

    plan = get_order_matrix_allocation_plan(object(), "ro", 2026, 7)

    assert plan["countryCode"] == "RO"
    assert plan["orderMonth"] == "2026-07"
    assert plan["status"] == "pending"
    assert plan["totals"] == {
        "selectedQuantity": 4,
        "generatedQuantity": 2,
        "generatedVehicleCount": 2,
        "remainingQuantity": 2,
        "overGeneratedQuantity": 0,
    }
    assert {
        item["materialCode"]: item["quantity"]
        for item in plan["remainingLineItems"]
    } == {"A": 1, "B": 1}


def test_historical_backfill_persists_qpr_across_multiple_pi_batches(vehicle_db) -> None:
    today = date.today()
    if today.month == 1:
        year, month = today.year - 1, 12
    else:
        year, month = today.year, today.month - 1
    order_date = date(year, month, 15)
    material_code = "HIST-001"
    vehicle_db.add(models.MaterialSkuMaster(
        baseline_version_id=vehicle_db.info["baseline"],
        material_code=material_code,
        brand="JAECOO",
        model_name="JAECOO7 SHS",
        version="Premium",
        powertrain="PHEV",
        bom_template="HIST**001",
        exterior_color_code="BW",
        exterior_color_name="Khaki white",
        exterior_color_type="single",
        colour_tier="single",
        lifecycle_status="historical",
        is_active=True,
        effective_from_date=order_date - timedelta(days=365),
        effective_to_date=order_date - timedelta(days=1),
    ))
    vehicle_db.add(models.CountrySkuFobResolved(
        baseline_version_id=vehicle_db.info["baseline"],
        country_code="CH",
        material_code=material_code,
        payment_term_code="TT",
        base_fob_eur=18_000,
        uploaded_fob_eur=18_000,
        final_fob_eur=18_000,
        fob_source_mode="template_base",
    ))
    vehicle_db.flush()

    first_quantity = order_service.update_quantity_cell(
        vehicle_db,
        "CH",
        year,
        month,
        material_code,
        5,
        "tester",
        0,
        include_historical=True,
    )
    first_pi = generate_from_order_matrix(
        vehicle_db,
        {
            "countryCode": "CH",
            "orderYear": year,
            "orderMonth": month,
            "orderDate": order_date.isoformat(),
            "lineItems": [{"materialCode": material_code, "quantity": 2}],
            "includeHistorical": True,
            "confirmHistorical": True,
            "confirmUndatedDefaultFob": True,
        },
        "tester",
    )
    after_first_pi = get_order_matrix_allocation_plan(vehicle_db, "CH", year, month)

    expanded_quantity = order_service.update_quantity_cell(
        vehicle_db,
        "CH",
        year,
        month,
        material_code,
        7,
        "tester",
        first_quantity["row_version"],
        include_historical=True,
    )
    second_pi = generate_from_order_matrix(
        vehicle_db,
        {
            "countryCode": "CH",
            "orderYear": year,
            "orderMonth": month,
            "orderDate": order_date.isoformat(),
            "lineItems": [{"materialCode": material_code, "quantity": 3}],
            "includeHistorical": True,
            "confirmHistorical": True,
            "confirmUndatedDefaultFob": True,
        },
        "tester",
    )
    after_second_pi = get_order_matrix_allocation_plan(vehicle_db, "CH", year, month)

    assert first_pi["piCode"].endswith("-001")
    assert second_pi["piCode"].endswith("-002")
    assert after_first_pi["totals"] == {
        "selectedQuantity": 5,
        "generatedQuantity": 2,
        "generatedVehicleCount": 2,
        "remainingQuantity": 3,
        "overGeneratedQuantity": 0,
    }
    assert expanded_quantity["quantity"] == 7
    assert after_second_pi["totals"] == {
        "selectedQuantity": 7,
        "generatedQuantity": 5,
        "generatedVehicleCount": 5,
        "remainingQuantity": 2,
        "overGeneratedQuantity": 0,
    }
    assert order_repo.get_current_baseline_sku_by_code(
        vehicle_db,
        material_code,
    ).lifecycle_status == "historical"

    with pytest.raises(HTTPException, match="requested 3, remaining 2"):
        generate_from_order_matrix(
            vehicle_db,
            {
                "countryCode": "CH",
                "orderYear": year,
                "orderMonth": month,
                "orderDate": order_date.isoformat(),
                "lineItems": [{"materialCode": material_code, "quantity": 3}],
                "includeHistorical": True,
                "confirmHistorical": True,
                "confirmUndatedDefaultFob": True,
            },
            "tester",
        )

    vehicle_service.delete_pi(vehicle_db, first_pi["piCode"])
    vehicle_db.commit()
    released = get_order_matrix_allocation_plan(vehicle_db, "CH", year, month)
    assert released["totals"]["selectedQuantity"] == 7
    assert released["totals"]["generatedQuantity"] == 3
    assert released["totals"]["remainingQuantity"] == 4
    assert not vehicle_repo.list_vehicles_for_bulk_update(vehicle_db, pi_code=first_pi["piCode"])


def test_explicit_pi_line_items_cannot_exceed_remaining_quantities(monkeypatch) -> None:
    monkeypatch.setattr(order_repo, "get_quantity_cell", Mock())
    cells = [SimpleNamespace(material_code="A", quantity=3, fob_eur=100)]
    existing_allocation = SimpleNamespace(
        pi_line_allocation_id="alloc-1",
        pi_code="PI-RO-202607-001",
        pi_line_code="PI-RO-202607-001-L01",
        market_country_code="RO",
        order_year=2026,
        order_month=7,
        material_code="A",
        quantity=2,
        fob_eur=100,
    )
    monkeypatch.setattr(
        order_repo,
        "list_quantities_for_country_month",
        lambda session, country_code, order_year, order_month, positive_only: cells,
    )
    monkeypatch.setattr(
        vehicle_repo,
        "list_allocations_for_country_month",
        lambda session, country_code, order_year, order_month: [existing_allocation],
    )
    monkeypatch.setattr(
        vehicle_repo,
        "list_lines_without_allocations_for_country_month",
        lambda session, country_code, order_month: [],
    )
    monkeypatch.setattr(
        vehicle_repo,
        "count_vehicles_for_line_country",
        lambda session, pi_line_code, country_code: 2,
    )
    monkeypatch.setattr(
        vehicle_service,
        "_line_payload_from_material",
        lambda session, country, material_code, item: {**item, "materialCode": material_code},
    )
    monkeypatch.setattr(
        vehicle_service,
        "allocation_to_dict",
        lambda allocation: {"materialCode": allocation.material_code, "quantity": allocation.quantity},
    )

    with pytest.raises(HTTPException) as exc:
        generate_from_order_matrix(
            object(),
            {
                "countryCode": "RO",
                "orderYear": 2026,
                "orderMonth": 7,
                "lineItems": [{"materialCode": "A", "quantity": 2}],
            },
            "tester",
        )

    assert exc.value.status_code == 409
    assert "requested 2, remaining 1" in str(exc.value.detail)


def _seed_batch_cell(vehicle_db):
    code = "BATCH-001"
    vehicle_db.add(models.MaterialSkuMaster(baseline_version_id=vehicle_db.info["baseline"], material_code=code,
        brand="JAECOO", model_name="Example HEV", version="Trim", powertrain="HEV", bom_template="BATCH**001",
        exterior_color_code="BW", exterior_color_name="White", exterior_color_type="single", colour_tier="single",
        lifecycle_status="active", is_active=True))
    vehicle_db.add(models.CountrySkuFobResolved(baseline_version_id=vehicle_db.info["baseline"], country_code="CH",
        material_code=code, payment_term_code="TT", base_fob_eur=18000, uploaded_fob_eur=18000,
        final_fob_eur=18000, fob_source_mode="template_base"))
    vehicle_db.flush()
    saved = order_service.update_quantity_cell(vehicle_db, "CH", 2026, 10, code, 120, "tester", 0, expected_allocated_quantity=0)
    return code, saved


def _backfill_rows(count):
    return [dict(sourceRow=n, material_code="BATCH-001", vin=f"LAAAAAAAAAAAA{n:04d}") for n in range(1, count + 1)]


@pytest.mark.parametrize(("historical", "selected"), [(False, 0), (False, 1), (False, 2), (True, 0)])
def test_backfill_preview_apply_and_repeat(vehicle_db, monkeypatch, tmp_path, historical, selected):
    code, _ = _seed_batch_cell(vehicle_db)
    sku = order_repo.get_current_baseline_sku_by_code(vehicle_db, code)
    fob = order_repo.get_fob_for_country_sku(vehicle_db, "CH", code)
    if historical:
        sku.lifecycle_status = "historical"
        fob.colour_surcharge_eur = 200
    cell = order_repo.get_quantity_cell(vehicle_db, "CH", 2026, 10, code)
    if selected:
        cell.quantity = selected
    else:
        vehicle_db.delete(cell)
    vehicle_db.commit()
    vehicle_db.autoflush = False  # Match the application session during preview and apply.
    monkeypatch.setattr(vehicle_route, "IMPORT_SESSION_DIR", tmp_path)
    user = SimpleNamespace(name="tester", role="admin")

    def preview():
        book = openpyxl.Workbook()
        book.active.append(["Material Code", "VIN"])
        for row in _backfill_rows(2):
            book.active.append([code, row["vin"]])
        stream = BytesIO()
        book.save(stream)
        stream.seek(0)
        return vehicle_route.preview_import(UploadFile(stream), pi_code=None, pi_codes=None, include_hidden=False,
            allow_replacing=False, remove_vins=False, backfill_country="CH", backfill_date=date(2026, 10, 15),
            session=vehicle_db, user=user)

    result = preview()
    line = result["lines"][0]
    assert line["newUnits"] == 2 and line["addQuantity"] == 2 - selected and line["fobEur"] == 18000
    assert [row.quantity for row in vehicle_db.query(models.OrderQuantityCell)] == ([selected] if selected else [])
    assert not vehicle_db.query(models.PiOrderHeader).count()
    with pytest.raises(HTTPException) as wrong_user:
        vehicle_route.apply_import(result["importId"], vehicle_db, SimpleNamespace(name="other", role="admin"))
    assert wrong_user.value.status_code == 403
    approvals = {}
    if historical:
        checks = ["confirmHistorical", "confirmHistoricalSurcharge", "confirmUndatedDefaultFob"]
        assert result["requiredConfirmations"] == {key: [code] for key in checks}
        for key in checks:
            with pytest.raises(HTTPException, match=key):
                vehicle_route.apply_import(result["importId"], vehicle_db, user, {**approvals, key: "false"})
            assert order_repo.get_quantity_cell(vehicle_db, "CH", 2026, 10, code) is None
            assert not vehicle_db.query(models.PiOrderHeader).count()
            approvals[key] = True
        fob.colour_surcharge_eur = 0
        vehicle_db.flush()
        with pytest.raises(HTTPException, match="Preview again"):
            vehicle_route.apply_import(result["importId"], vehicle_db, user, approvals)
        fob.colour_surcharge_eur = 200
        vehicle_db.flush()
    else:
        assert result["requiredConfirmations"] == {}
    saved = vehicle_route.apply_import(result["importId"], vehicle_db, user, approvals)
    assert saved["createdUnits"] == saved["updatedUnits"] == 2
    assert order_repo.get_quantity_cell(vehicle_db, "CH", 2026, 10, code).quantity == 2
    assert vehicle_db.query(models.PiOrderHeader).one().order_date == date(2026, 10, 15)
    if historical:
        assert sku.lifecycle_status == "historical"
        assert vehicle_db.query(models.PiOrderLine).one().fob_eur == fob.final_fob_eur == 18000
    repeat = preview()
    assert repeat["requiredConfirmations"] == {}
    assert repeat["importId"] is None and repeat["lines"][0]["skipped"] == 2
    assert vehicle_db.query(models.PiVehicleUnit).count() == 2


def test_backfill_reuses_slots_and_selected_quantity_and_rolls_back(vehicle_db, monkeypatch):
    code, saved = _seed_batch_cell(vehicle_db)
    order_service.update_quantity_cell(vehicle_db, "CH", 2026, 10, code, 2, "tester", saved["row_version"])
    generate_from_order_matrix(vehicle_db, {"countryCode": "CH", "orderYear": 2026, "orderMonth": 10,
        "orderDate": "2026-10-15", "lineItems": [{"materialCode": code, "quantity": 1}]}, "tester")
    vehicle_db.commit()
    rows = _backfill_rows(3)
    vehicle_db.autoflush = False
    plan = vehicle_service.plan_order_backfill(vehicle_db, rows, "CH", date(2026, 10, 15), {"JAECOO"})
    line = plan["lines"][0]
    assert line["newUnits"] == 2 and line["reuse"] == line["addQuantity"] == 1
    with pytest.raises(HTTPException):
        vehicle_service.apply_order_backfill(vehicle_db, rows, plan, "tester", set())
    with monkeypatch.context() as patch:
        patch.setattr(vehicle_service, "apply_vehicle_import", Mock(side_effect=HTTPException(409, "stale VIN")))
        with pytest.raises(HTTPException, match="stale VIN"):
            vehicle_service.apply_order_backfill(vehicle_db, rows, plan, "tester", None)
    assert vehicle_db.query(models.PiVehicleUnit).one().vin is None
    assert order_repo.get_quantity_cell(vehicle_db, "CH", 2026, 10, code).quantity == 2
    saved = vehicle_service.apply_order_backfill(vehicle_db, rows, plan, "tester", None)
    assert len(saved["piCodes"]) == 2 and saved["updatedUnits"] == 3
    with pytest.raises(HTTPException, match="changed"):
        vehicle_service.apply_order_backfill(vehicle_db, rows, plan, "tester", None)
    assert vehicle_db.query(models.PiVehicleUnit).count() == 3


def test_backfill_one_voyage_respects_hidden_rows_and_existing_demand(vehicle_db, tmp_path, monkeypatch):
    code, _ = _seed_batch_cell(vehicle_db)
    monkeypatch.setattr(vehicle_route, "IMPORT_SESSION_DIR", tmp_path)
    user = SimpleNamespace(name="tester", role="admin")
    book = openpyxl.Workbook()
    book.active.title = "Overview"
    book.active.append(["Ship name", "ETD", "ETA", "Order Month"])
    book.active.append(["Plan only", "2026-11-03", "2026-12-02", "Nov"])
    book.active.append(["Hidden plan", "2026-11-04", "2026-12-03", "Nov"])
    book.active.row_dimensions[3].hidden = True
    for ship in ("Delta", "Wave"):
        book.active.append([ship, "2026-11-02", "2026-11-26", "Oct"])
        sheet = book.create_sheet("Nov-" + ship)
        sheet.append(["BOM", "VIN", "Logistics No", "ETD", "ETA", "Order Time"])
        for row in _backfill_rows(2):
            sheet.append([code, row["vin"], "L-" + ship, "2026-11-02", "2026-11-26" if ship == "Wave" else "2026-01-01",
                          "2026-Oct" if ship == "Wave" else "2026-Sep"])
        sheet.row_dimensions[3].hidden = True

    def preview(sheet=None, placed=None):
        stream = BytesIO()
        book.save(stream)
        stream.seek(0)
        return vehicle_route.preview_import(UploadFile(stream), pi_code=None, pi_codes=None, include_hidden=False,
            allow_replacing=False, remove_vins=False, backfill_country="CH", backfill_date=placed,
            backfill_sheet=sheet, session=vehicle_db, user=user)

    summary = preview()
    assert summary == {
        "sheets": ["Nov-Delta", "Nov-Wave"],
        "voyages": [
            {"sheet": "Nov-Delta", "rows": 1, "detailMonths": ["2026-Sep"], "overviewMonths": ["Oct"], "scheduleIssues": 1},
            {"sheet": "Nov-Wave", "rows": 1, "detailMonths": ["2026-Oct"], "overviewMonths": ["Oct"], "scheduleIssues": 0},
        ],
        "unmatchedOverview": ["Plan only"],
    }
    assert preview("Nov-Wave") == preview(placed=date(2026, 10, 15)) == summary
    assert not list(tmp_path.iterdir()) and vehicle_db.query(models.PiOrderHeader).count() == 0
    with pytest.raises(HTTPException, match="visible shipment"):
        preview("Unknown", date(2026, 10, 15))
    result = preview("Nov-Wave", date(2026, 10, 15))
    assert result["lines"][0]["addQuantity"] == 0 and result["lines"][0]["newUnits"] == 1
    vehicle_route.apply_import(result["importId"], vehicle_db, user)
    car = vehicle_db.query(models.PiVehicleUnit).one()
    assert (car.ship_name, car.logistics_no, car.eta) == ("Wave", "L-Wave", date(2026, 11, 26))
    assert order_repo.get_quantity_cell(vehicle_db, "CH", 2026, 10, code).quantity == 120
    with pytest.raises(HTTPException, match="outside this order"):
        vehicle_service.plan_order_backfill(vehicle_db, _backfill_rows(1), "CH", date(2026, 10, 14), None)
    for extra in ({"country_code": "HR"}, {"order_date": "2026-11-01"}, {"vin": 12345678901234567}):
        with pytest.raises(HTTPException, match="check unique VIN"):
            vehicle_service.plan_order_backfill(vehicle_db, [{**_backfill_rows(1)[0], **extra}], "CH", date(2026, 10, 15), None)


def test_pending_entry_adds_to_saved_pi_and_summary_excludes_unsubmitted_plan(vehicle_db, monkeypatch):
    if vehicle_db.bind.dialect.name == "sqlite":
        # This single-market fixture cannot execute PostgreSQL's JSONB @> operator.
        monkeypatch.setattr(vehicle_repo, "_header_country_filter", lambda country: models.PiOrderHeader.country_code == country)
    code, saved = _seed_batch_cell(vehicle_db)
    first = generate_from_order_matrix(vehicle_db, {"countryCode": "CH", "orderYear": 2026, "orderMonth": 10,
        "lineItems": [{"materialCode": code, "quantity": 120}]}, "tester")
    added = order_service.update_quantity_cell(vehicle_db, "CH", 2026, 10, code, 80, "tester", saved["row_version"], expected_allocated_quantity=120)
    assert added["quantity"] == 200
    user = SimpleNamespace(name="tester", role="admin")
    # Preview is read-only and ignores the 80 units not in a saved PI.
    detail, country, brands, batches = vehicle_route._monthly_invoice_source(vehicle_db, user, "CH", "2026-10", "monthly")
    assert country == "CH" and brands == {"JAECOO"} and len(batches) == 1
    assert len(detail["vehicles"]) == 120 and detail["sourcePiCodes"] == [first["piCode"]]
    with pytest.raises(HTTPException) as conflict:
        order_service.update_quantity_cell(vehicle_db, "CH", 2026, 10, code, 80, "tester", added["row_version"], expected_allocated_quantity=0)
    assert conflict.value.detail["code"] == "quantity_conflict"
    assert order_repo.get_quantity_cell(vehicle_db, "CH", 2026, 10, code).quantity == 200
    second = generate_from_order_matrix(vehicle_db, {"countryCode": "CH", "orderYear": 2026, "orderMonth": 10,
        "lineItems": [{"materialCode": code, "quantity": 80}]}, "tester")
    plan = get_order_matrix_allocation_plan(vehicle_db, "CH", 2026, 10)
    assert plan["totals"]["remainingQuantity"] == 0 and plan["totals"]["selectedQuantity"] == 200
    summary, _, _, _ = vehicle_route._monthly_invoice_source(vehicle_db, user, "CH", "2026-10", "monthly")
    assert len(summary["vehicles"]) == 200 and set(summary["sourcePiCodes"]) == {first["piCode"], second["piCode"]}
    assert summary["sourceRevision"] != detail["sourceRevision"]
    single, _, _, _ = vehicle_route._monthly_invoice_source(vehicle_db, user, "CH", "2026-10", "single", first["piCode"])
    assert len(single["vehicles"]) == 120 and {v["fobEur"] for v in single["vehicles"]} == {18000}
    # A no-PI month is not exported from its plan, and no fake batch is created.
    empty, _, _, empty_batches = vehicle_route._monthly_invoice_source(vehicle_db, user, "CH", "2026-11", "monthly")
    assert empty is None and empty_batches == []


def test_pending_save_waits_for_concurrent_pi_then_rejects_stale_allocation(vehicle_db):
    if vehicle_db.bind.dialect.name != "postgresql":
        pytest.skip("Real row-lock test requires disposable PostgreSQL")
    from concurrent.futures import ThreadPoolExecutor, TimeoutError
    from threading import Event
    code, saved = _seed_batch_cell(vehicle_db)
    vehicle_db.commit()
    order_repo.get_quantity_cell(vehicle_db, "CH", 2026, 10, code, for_update=True)
    started = Event()
    def save_stale_remainder():
        with Session(vehicle_db.bind) as other:
            started.set()
            try:
                order_service.update_quantity_cell(other, "CH", 2026, 10, code, 80, "tester", saved["row_version"], expected_allocated_quantity=0)
                other.commit()
                return None
            except HTTPException as exc:
                other.rollback()
                return exc
    with ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(save_stale_remainder)
        assert started.wait(2)
        with pytest.raises(TimeoutError):
            pending.result(timeout=0.2)
        generate_from_order_matrix(vehicle_db, {"countryCode": "CH", "orderYear": 2026, "orderMonth": 10,
            "lineItems": [{"materialCode": code, "quantity": 120}]}, "tester")
        vehicle_db.commit()
        conflict = pending.result(timeout=5)
        assert conflict.status_code == 409 and conflict.detail["code"] == "quantity_conflict"
    assert order_repo.get_quantity_cell(vehicle_db, "CH", 2026, 10, code).quantity == 120


def test_combined_pi_allocations_validate_each_market_country(monkeypatch) -> None:
    monkeypatch.setattr(order_repo, "get_quantity_cell", Mock())
    cells_by_country = {
        "SE": [SimpleNamespace(material_code="A", quantity=3, fob_eur=100)],
        "FI": [SimpleNamespace(material_code="A", quantity=1, fob_eur=100)],
    }

    monkeypatch.setattr(
        order_repo,
        "list_quantities_for_country_month",
        lambda session, country_code, order_year, order_month, positive_only: cells_by_country[country_code],
    )
    monkeypatch.setattr(
        vehicle_repo,
        "list_allocations_for_country_month",
        lambda session, country_code, order_year, order_month: [],
    )
    monkeypatch.setattr(
        vehicle_repo,
        "list_lines_without_allocations_for_country_month",
        lambda session, country_code, order_month: [],
    )
    monkeypatch.setattr(
        vehicle_service,
        "_line_payload_from_material",
        lambda session, country, material_code, item: {**item, "materialCode": material_code},
    )

    with pytest.raises(HTTPException) as exc:
        generate_from_order_matrix(
            object(),
            {
                "countryCode": "SE",
                "orderYear": 2026,
                "orderMonth": 7,
                "orderingAccountCode": "NORDIC",
                "marketCountryCodes": ["SE", "FI"],
                "lineItems": [
                    {
                        "materialCode": "A",
                        "quantity": 4,
                        "allocations": [
                            {"countryCode": "SE", "quantity": 2},
                            {"countryCode": "FI", "quantity": 2},
                        ],
                    }
                ],
            },
            "tester",
        )

    assert exc.value.status_code == 409
    assert "FI A: requested 2, remaining 1" in str(exc.value.detail)


def test_combined_pi_header_market_countries_include_all_allocations() -> None:
    market_countries = _market_country_codes_for_line_items(
        ["SE"],
        "SE",
        [
            {
                "materialCode": "A",
                "allocations": [
                    {"countryCode": "SE", "quantity": 2},
                    {"marketCountryCode": "FI", "quantity": 1},
                ],
            }
        ],
    )

    assert market_countries == ["SE", "FI"]


def test_combined_pi_vehicle_units_keep_market_country_per_allocation(monkeypatch) -> None:
    added = []
    header = SimpleNamespace(
        pi_id=uuid4(),
        pi_code="PI-NORDIC-202607-001",
        country_code="SE",
        order_month="2026-07",
        pi_sequence_no=1,
        etd=None,
        eta=None,
        ready_for_pickup_date=None,
        ship_name=None,
    )
    line = SimpleNamespace(
        pi_line_id=uuid4(),
        pi_line_code="PI-NORDIC-202607-001-L01",
        line_sequence_no=1,
        material_code="A",
        bom="BOM-A",
        brand="OMODA",
        model_name="OMODA9",
        version="Exclusive",
        powertrain="PHEV",
        exterior_color_name="Black",
        exterior_color_code="CL",
        interior_color_name="Black",
        interior_colour_code="BK",
        quantity=3,
    )

    monkeypatch.setattr(vehicle_repo, "count_vehicles_for_line", lambda session, pi_line_code: 0)
    monkeypatch.setattr(vehicle_repo, "add_vehicle", lambda session, vehicle: added.append(vehicle) or vehicle)

    _ensure_vehicle_units_for_line_allocations(
        object(),
        header,
        line,
        [
            {"countryCode": "SE", "quantity": 2},
            {"countryCode": "FI", "quantity": 1},
        ],
        "tester",
    )

    assert [vehicle.country_code for vehicle in added] == ["SE", "SE", "FI"]
    assert [vehicle.car_code for vehicle in added] == [
        "CAR-SE-2607-001-L01-0001",
        "CAR-SE-2607-001-L01-0002",
        "CAR-FI-2607-001-L01-0003",
    ]


def test_combined_pi_vehicle_generation_does_not_duplicate_existing_units(monkeypatch) -> None:
    added = []
    header = SimpleNamespace(
        pi_id=uuid4(),
        pi_code="PI-NORDIC-202607-001",
        country_code="SE",
        order_month="2026-07",
        pi_sequence_no=1,
        etd=None,
        eta=None,
        ready_for_pickup_date=None,
        ship_name=None,
    )
    line = SimpleNamespace(
        pi_line_id=uuid4(),
        pi_line_code="PI-NORDIC-202607-001-L01",
        line_sequence_no=1,
        material_code="A",
        bom="BOM-A",
        brand="OMODA",
        model_name="OMODA9",
        version="Exclusive",
        powertrain="PHEV",
        exterior_color_name="Black",
        exterior_color_code="CL",
        interior_color_name="Black",
        interior_colour_code="BK",
        quantity=3,
    )

    monkeypatch.setattr(vehicle_repo, "count_vehicles_for_line", lambda session, pi_line_code: 3)
    monkeypatch.setattr(vehicle_repo, "add_vehicle", lambda session, vehicle: added.append(vehicle) or vehicle)

    _ensure_vehicle_units_for_line_allocations(
        object(),
        header,
        line,
        [
            {"countryCode": "SE", "quantity": 2},
            {"countryCode": "FI", "quantity": 1},
        ],
        "tester",
    )

    assert added == []


def test_combined_pi_vehicle_generation_rejects_quantity_below_existing_units(monkeypatch) -> None:
    header = SimpleNamespace(
        pi_id=uuid4(),
        pi_code="PI-NORDIC-202607-001",
        country_code="SE",
        order_month="2026-07",
        pi_sequence_no=1,
        etd=None,
        eta=None,
        ready_for_pickup_date=None,
        ship_name=None,
    )
    line = SimpleNamespace(
        pi_line_id=uuid4(),
        pi_line_code="PI-NORDIC-202607-001-L01",
        line_sequence_no=1,
        material_code="A",
        quantity=2,
    )

    monkeypatch.setattr(vehicle_repo, "count_vehicles_for_line", lambda session, pi_line_code: 3)

    with pytest.raises(HTTPException) as exc:
        _ensure_vehicle_units_for_line_allocations(
            object(),
            header,
            line,
            [{"countryCode": "SE", "quantity": 2}],
            "tester",
        )

    assert exc.value.status_code == 409
    assert "quantity cannot be lower" in str(exc.value.detail)


def test_bulk_vehicle_update_assigns_vins_to_empty_units_in_car_code_order(monkeypatch) -> None:
    vehicles = [
        _fake_vehicle("CAR-RO-2607-001-L01-0001"),
        _fake_vehicle("CAR-RO-2607-001-L01-0002"),
        _fake_vehicle("CAR-RO-2607-001-L01-0003", vin="EXISTINGVIN"),
    ]
    monkeypatch.setattr(vehicle_repo, "get_header_by_code", lambda session, pi_code: SimpleNamespace(pi_code=pi_code))
    monkeypatch.setattr(vehicle_repo, "get_line_by_code", lambda session, pi_line_code: SimpleNamespace(pi_code="PI-RO-202607-001"))
    monkeypatch.setattr(vehicle_repo, "list_vehicles_for_bulk_update", lambda session, pi_code, pi_line_code, **kwargs: vehicles)
    monkeypatch.setattr(vehicle_repo, "get_vehicle_by_vin", lambda session, vin: None)

    session = SimpleNamespace(flush=lambda: None)

    result = bulk_update_vehicle_units(
        session,
        {
            "piCode": "PI-RO-202607-001",
            "piLineCode": "PI-RO-202607-001-L01",
            "carCodes": [vehicle.car_code for vehicle in vehicles],
            "rowVersions": {vehicle.car_code: vehicle.row_version for vehicle in vehicles},
            "vinList": ["vin-a", "vin-b"],
            "fields": {"eta": "2026-08-02", "shipName": "Baltic Star"},
        },
        "tester",
    )

    assert result == {
        "piCode": "PI-RO-202607-001",
        "piLineCode": "PI-RO-202607-001-L01",
        "matchedUnits": 3,
        "updatedUnits": 3,
        "vinAssigned": 2,
        "fieldsUpdated": ["eta", "shipName"],
    }
    assert [vehicle.vin for vehicle in vehicles] == ["VIN-A", "VIN-B", "EXISTINGVIN"]
    assert [vehicle.ship_name for vehicle in vehicles] == ["Baltic Star", "Baltic Star", "Baltic Star"]
    assert [str(vehicle.eta) for vehicle in vehicles] == ["2026-08-02", "2026-08-02", "2026-08-02"]


def test_bulk_vehicle_update_rejects_duplicate_pasted_vins(monkeypatch) -> None:
    monkeypatch.setattr(vehicle_repo, "get_header_by_code", lambda session, pi_code: SimpleNamespace(pi_code=pi_code))
    monkeypatch.setattr(
        vehicle_repo,
        "list_vehicles_for_bulk_update",
        lambda session, pi_code, pi_line_code, **kwargs: [_fake_vehicle("CAR-RO-2607-001-L01-0001")],
    )

    with pytest.raises(HTTPException) as exc:
        bulk_update_vehicle_units(
            SimpleNamespace(flush=lambda: None),
            {
                "piCode": "PI-RO-202607-001",
                "carCodes": ["CAR-RO-2607-001-L01-0001"],
                "rowVersions": {"CAR-RO-2607-001-L01-0001": 1},
                "vinList": ["VIN-A", "VIN-A"],
            },
            "tester",
        )

    assert exc.value.status_code == 400
    assert "Duplicate VINs" in str(exc.value.detail)


def _fake_vehicle(car_code: str, vin: str | None = None) -> SimpleNamespace:
    return SimpleNamespace(
        vehicle_unit_id=uuid4(),
        car_code=car_code,
        pi_code="PI-RO-202607-001",
        pi_line_code="PI-RO-202607-001-L01",
        vin=vin,
        dealer_code=None,
        dealer_name=None,
        customer_ref=None,
        ship_name=None,
        remark=None,
        production_date=None,
        etd=None,
        eta=None,
        actual_departure_date=None,
        actual_arrival_date=None,
        ready_for_pickup_date=None,
        allocation_status="unallocated",
        logistics_status="pending",
        row_version=1,
        updated_by=None,
    )


def _vin_fill_pi(session, materials=("BOM-A",), quantity=3, *, country="CH", month=9):
    header = vehicle_service.create_pi_header(session, {"countryCode": country, "orderYear": 2026, "orderMonth": month}, "tester")
    model = vehicle_repo.get_header_by_code(session, header["piCode"])
    for number, material in enumerate(materials, start=1):
        line = vehicle_service._build_line(session, model, number, {
            "materialCode": material, "quantity": quantity, "fobEur": 12345, "powertrain": "HEV", "brand": "OMODA",
        }, "tester")
        vehicle_repo.add_line(session, line)
        vehicle_service._ensure_vehicle_units_for_line(session, model, line, "tester")
    session.commit()
    return header["piCode"], vehicle_repo.list_vehicles_for_bulk_update(session, pi_code=header["piCode"])


@pytest.fixture
def mixed_market_pi(vehicle_db, monkeypatch):
    pi, cars = _vin_fill_pi(vehicle_db, quantity=4)
    header = vehicle_repo.get_header_by_code(vehicle_db, pi)
    header.market_country_codes = ["CH", "SE"]
    for car in cars[2:]:
        car.country_code = "SE"
    for car in cars:
        car.brand = "OMODA"
    for line in vehicle_repo.list_lines_by_pi(vehicle_db, header.pi_id):
        line.brand = "OMODA"
    for name, role, countries in [("ch-filler", "order_filler", []),
                                   ("multi-filler", "order_filler", ["SE"]),
                                   ("editor", "editor", ["SE"]),
                                   ("admin-with-ch-primary", "admin", [])]:
        vehicle_db.add(models.User(username=name, password_hash="test", role=role,
                                   is_active=True, primary_country_code="CH",
                                   secondary_country_codes=countries, brands=["OMODA", "JAECOO"]))
    vehicle_db.commit()
    return pi, cars


def _colour_sku(session, material_code, **overrides):
    sku = models.MaterialSkuMaster(
        baseline_version_id=session.info["baseline"], material_code=material_code,
        brand="OMODA", model_name="Test model", version="Premium", powertrain="BEV",
        bom_template="TEST**001", exterior_color_code="BX", exterior_color_name="Saved white",
        exterior_color_type="single", colour_tier="single", colour_hex=None,
        is_active=True, lifecycle_status="active", colour_code_confirmed=False,
    )
    for field, value in overrides.items():
        setattr(sku, field, value)
    session.add(sku)
    session.flush()
    return sku


@pytest.mark.parametrize("historical", ["archived", "expired", "label"])
def test_latest_library_hex_changes_historical_pi_display_only(vehicle_db, historical):
    old = _colour_sku(vehicle_db, "TESTBX001")
    current = _colour_sku(vehicle_db, "NEWBX002")
    pi, cars = _vin_fill_pi(vehicle_db, materials=(old.material_code,), quantity=2)
    for order in [*cars, *vehicle_repo.list_lines_by_pi(vehicle_db, vehicle_repo.get_header_by_code(vehicle_db, pi).pi_id)]:
        order.brand, order.exterior_color_code, order.exterior_color_name, order.bom = "OMODA", "BX", "Saved white", "TEST**001"
    if historical == "archived":
        old.is_active = False
    elif historical == "expired":
        old.effective_to_date = date.today() - timedelta(days=1)
    else:
        old.lifecycle_status = "historical"
    for car in cars:
        car.freight_eur, car.insurance_eur = 100, 20
    vehicle_db.commit()
    before = vehicle_service.get_pi_detail(vehicle_db, pi)
    colour_route.set_colour_hex_rule_standard({"brand": "OMODA", "colourCode": "BX", "colourName": "Reviewed white", "colourHex": "#112233"}, vehicle_db, UserContext(role="admin", name="tester"))
    after = vehicle_service.get_pi_detail(vehicle_db, pi)
    assert current.colour_hex == "#112233"
    assert old.colour_hex is None and old.exterior_color_name == "Saved white"
    assert order_repo.resolve_colour_display_values(old, order_repo.list_persistent_colour_standard_map(vehicle_db)) == ("Saved white", None)
    assert all(row["colourHex"] == "#112233" for row in after["vehicles"] + after["lines"])
    for section in ("vehicles", "lines"):
        assert [{k: v for k, v in row.items() if k != "colourHex"} for row in after[section]] == [{k: v for k, v in row.items() if k != "colourHex"} for row in before[section]]
    assert all(car.material_code == "TESTBX001" for car in cars)
    colour_route.set_colour_hex_rule_standard({"brand": "OMODA", "colourCode": "BX", "colourName": "Reviewed white", "colourHex": "#445566"}, vehicle_db, UserContext(role="admin", name="tester"))
    assert vehicle_service.get_pi_detail(vehicle_db, pi)["vehicles"][0]["colourHex"] == "#445566"


def test_shared_save_confirms_only_requested_material_and_rolls_back_together(vehicle_db, monkeypatch):
    first, second = _colour_sku(vehicle_db, "TESTBX001"), _colour_sku(vehicle_db, "TESTBX002")
    vehicle_db.commit()
    save = order_repo.set_standard_colour_hex_for_rule
    def failing_save(*args, **kwargs):
        save(*args, **kwargs)
        raise ValueError("test save failure")
    monkeypatch.setattr(order_repo, "set_standard_colour_hex_for_rule", failing_save)
    payload = {"brand": "OMODA", "colourCode": "BX", "colourName": "Reviewed white", "colourHex": "#112233", "confirmMaterialCode": first.material_code}
    with pytest.raises(HTTPException):
        colour_route.set_colour_hex_rule_standard(payload, vehicle_db, UserContext(role="admin", name="tester"))
    assert first.colour_hex is None and not first.colour_code_confirmed
    assert second.colour_hex is None and not second.colour_code_confirmed
    assert order_repo.list_persistent_colour_standard_map(vehicle_db) == {}
    monkeypatch.setattr(order_repo, "set_standard_colour_hex_for_rule", save)
    colour_route.set_colour_hex_rule_standard(payload, vehicle_db, UserContext(role="admin", name="tester"))
    assert first.colour_code_confirmed and not second.colour_code_confirmed
    assert first.colour_hex == second.colour_hex == "#112233"


@pytest.mark.parametrize("operation", ["colour", "clear", "material", "template"])
def test_referenced_material_identity_cannot_move_or_change_bom(vehicle_db, operation):
    sku = _colour_sku(vehicle_db, "TESTBX001")
    pi, cars = _vin_fill_pi(vehicle_db, materials=(sku.material_code,), quantity=2)
    before = vehicle_service.get_pi_detail(vehicle_db, pi)
    with pytest.raises((HTTPException, ValueError), match="Referenced by a PI"):
        if operation in {"colour", "clear"}:
            colour_route.patch_colour_code(sku.material_code, {"colourCode": "ZZ" if operation == "colour" else "", "colourName": "Other white"}, vehicle_db, UserContext(role="admin", name="tester"))
        elif operation == "material":
            order_repo.update_sku_material_code(vehicle_db, sku.material_code, "NEWZZ001")
        else:
            order_repo.update_bom_template_material_codes(vehicle_db, [sku.material_code], "NEW**001")
    assert sku.material_code == "TESTBX001" and sku.exterior_color_code == "BX"
    assert vehicle_service.get_pi_detail(vehicle_db, pi) == before


@pytest.mark.parametrize("referenced", [False, True])
def test_correct_one_colour_keeps_prices_and_quantity_address(vehicle_db, referenced):
    db = vehicle_db
    code, target = "T6481QNKYLX0004", "T6481QNKVLX0004"
    template = "T6481QN**LX0004"
    user = UserContext(role="admin", name="tester")
    sku = _colour_sku(db, code, bom_template=template, exterior_color_code="KY", is_active=referenced,
                      effective_from_date=None if referenced else date(2099, 1, 1))
    original_id = sku.material_sku_id
    other = _colour_sku(db, "OTHERKY001", bom_template="OTHER**001", exterior_color_code="KY")
    release = models.CountryTemplateFobPeriod(country_code="CH", bom_template=template,
        status="default", allowed_colour_codes=["KY"], row_version=1)
    quantity = models.OrderQuantityCell(country_code="CH", order_year=2026, order_month=9,
        material_code=code, quantity=5, fob_eur=12345)
    db.add_all([quantity, release, models.CountrySkuFobResolved(
        baseline_version_id=db.info["baseline"], material_code=code, country_code="CH",
        payment_term_code="TT", base_fob_eur=12000, final_fob_eur=12345, remark="Keep me")])
    db.commit()
    if referenced:
        pi, cars = _vin_fill_pi(db, materials=(code,), quantity=2)
        header = vehicle_repo.get_header_by_code(db, pi)
        line = vehicle_repo.list_lines_by_pi(db, header.pi_id)[0]
        line.bom, line.exterior_color_code = template, "KY"
        vehicle_service._add_line_allocations(db, header, line, [{"countryCode": "CH", "quantity": 2}], "tester")
        cars[0].vin = "TESTVIN0000000001"
        db.commit()
        before = vehicle_service.get_pi_detail(db, pi)
    db.autoflush = False
    result = colour_route.patch_colour_code(code, {
        "colourCode": "KV", "colourName": "White", "copyIfReferenced": referenced,
    }, db, user)
    db.expire_all()
    assert result["materialCode"] == target and other.exterior_color_code == "KY"
    corrected = order_repo.get_sku_by_material_code_any_status(db, target)
    assert corrected.exterior_color_code == "KV" and corrected.bom_template == template
    assert corrected.colour_tier == "single" and corrected.powertrain == "BEV"
    assert release.allowed_colour_codes == ["KV"] and release.row_version == 2
    price = order_repo.get_fob_for_country_sku(db, "CH", target)
    assert price.base_fob_eur == 12000 and price.final_fob_eur == 12345 and price.remark == "Keep me"
    assert quantity.quantity == 5 and quantity.fob_eur == 12345
    if referenced:
        assert corrected.material_sku_id != original_id and corrected.is_active
        assert sku.material_code == quantity.material_code == code and sku.exterior_color_code == "KY"
        assert not sku.is_active and sku.lifecycle_status == "historical"
        assert order_repo.get_fob_for_country_sku(db, "CH", code).final_fob_eur == 12345
        assert vehicle_service.get_pi_detail(db, pi) == before
        plan = vehicle_service.get_order_matrix_allocation_plan(db, "CH", 2026, 9)
        assert [(item["materialCode"], item["selectedQuantity"], item["generatedQuantity"], item["remainingQuantity"])
                for item in plan["lineItems"]] == [(code, 5, 2, 3)]
    else:
        assert corrected.material_sku_id == original_id and quantity.material_code == target
        assert corrected.effective_from_date == date(2099, 1, 1) and not corrected.is_active
        assert order_repo.get_active_sku_by_code(db, target) is None


def test_copy_referenced_colour_requires_admin_and_preserves_expiry(vehicle_db):
    db = vehicle_db
    expired = date.today() - timedelta(days=1)
    sku = _colour_sku(db, "TESTBX001", effective_to_date=expired)
    pi, _ = _vin_fill_pi(db, materials=(sku.material_code,), quantity=2)
    db.add(models.User(username="editor", password_hash="test", role="editor", brands=["OMODA"]))
    release = models.CountryTemplateFobPeriod(country_code="CH", bom_template=sku.bom_template,
        status="default", allowed_colour_codes=["ZZ"], row_version=1)
    db.add(release)
    db.commit()
    before = vehicle_service.get_pi_detail(db, pi)
    body = {"colourCode": "ZZ", "colourName": "White", "copyIfReferenced": True}
    with pytest.raises(HTTPException) as forbidden:
        colour_route.patch_colour_code("TESTBX001", body, db, UserContext(role="editor", name="editor"))
    assert forbidden.value.status_code == 403
    user = UserContext(role="admin", name="tester")
    with pytest.raises(HTTPException) as conflict:
        colour_route.patch_colour_code("TESTBX001", body, db, user)
    assert conflict.value.status_code == 409
    assert sku.bom_template == "TEST**001" and release.allowed_colour_codes == ["ZZ"]
    assert order_repo.get_sku_by_material_code_any_status(db, "TESTZZ001") is None
    release.allowed_colour_codes = []
    db.commit()
    colour_route.patch_colour_code("TESTBX001", body, db, user)
    corrected = order_repo.get_sku_by_material_code_any_status(db, "TESTZZ001")
    assert corrected.effective_to_date == expired and release.allowed_colour_codes == []
    assert order_repo.get_active_sku_by_code(db, "TESTZZ001") is None
    assert vehicle_service.get_pi_detail(db, pi) == before


def test_pi_colour_lookup_never_matches_names_materials_or_other_brands(vehicle_db):
    pi, cars = _vin_fill_pi(vehicle_db, quantity=2)
    for car in cars:
        car.brand, car.exterior_color_code, car.exterior_color_name = "OMODA", "BX", "Khaki white"
    vehicle_db.add(models.BrandColourSwatchRule(brand="JAECOO", colour_code="BX", colour_name="Khaki white", colour_hex="#112233", is_active=True))
    vehicle_db.add(models.BrandColourSwatchRule(brand="OMODA", colour_code="BW", colour_name="Khaki white", colour_hex="#445566", is_active=True))
    vehicle_db.flush()
    assert all(row["colourHex"] is None for row in vehicle_service.vehicles_to_dict(vehicle_db, cars))


def test_pi_read_and_search_hide_other_market_vehicles(vehicle_db, mixed_market_pi, monkeypatch):
    pi, cars = mixed_market_pi
    user = UserContext(role="order_filler", name="ch-filler")
    detail = vehicle_route.get_pi_order(pi, vehicle_db, user)
    assert {car["carCode"] for car in detail["vehicles"]} == {car.car_code for car in cars[:2]}
    assert detail["summary"]["totalUnits"] == detail["vehicleTotal"] == 2
    assert detail["lines"][0]["quantity"] == 2
    assert detail["header"]["marketCountryCodes"] == ["CH"]
    preview = vehicle_route.search_allocation({"keyword": pi}, vehicle_db, user)
    assert preview["total"] == 1 and preview["matched"] == 2
    assert preview["items"][0]["carCodes"] == [car.car_code for car in cars[:2]]
    assert preview["items"][0]["countries"] == ["CH"]
    assert vehicle_route.get_pi_order(pi, vehicle_db, UserContext(role="editor", name="editor"))["vehicleTotal"] == 4


def test_search_multiple_shipment_batches_and_ship_names_obeys_country_access(vehicle_db):
    for batch, country in (("LG-001", "CH"), ("LG-002", "CH"), ("LG-003", "CH"), ("LG-002", "HR")):
        pi, cars = _vin_fill_pi(vehicle_db, country=country, quantity=1)
        header = vehicle_repo.get_header_by_code(vehicle_db, pi)
        header.shipment_batch_code = batch
        header.ship_name = cars[0].ship_name = "Ocean Blue" if batch == "LG-001" else "Sea Wind"
    vehicle_db.flush()
    result = vehicle_service.search_vehicle_allocation(vehicle_db, "LG-001, LG-002", allowed_countries={"CH"})
    assert result["matched"] == 2
    assert {(v["shipmentBatchCode"], v["shipName"]) for v in result["vehicles"]} == {
        ("LG-001", "Ocean Blue"), ("LG-002", "Sea Wind")}
    assert vehicle_service.search_vehicle_allocation(vehicle_db, "Ocean Blue")["matched"] == 1


def test_logistics_numbers_search_across_vins_but_not_markets_or_brands(vehicle_db):
    pi, cars = _vin_fill_pi(vehicle_db, quantity=5, country="HR")
    _, (foreign,) = _vin_fill_pi(vehicle_db, quantity=1, country="CH")
    vehicle_repo.get_header_by_code(vehicle_db, pi).shipment_batch_code = "BATCH-1"
    for car, number in zip(cars, ["LG-12", "LG-123", "LG-12", "00123", "LVTDB21B9RD123456"]):
        car.logistics_no = number
    foreign.logistics_no = "LG-12"
    cars[1].vin = "LVTDB21B9RD123457"
    vehicle_db.flush()
    result = vehicle_service.search_vehicle_allocation(vehicle_db, "lg-12,00123", allowed_countries={"HR"})
    assert result["matched"] == 3
    assert {v["logisticsNo"] for v in result["vehicles"]} == {"LG-12", "00123"}
    assert all(v["shipmentBatchCode"] == "BATCH-1" and v["shipName"] is None for v in result["vehicles"])
    mixed = vehicle_service.search_vehicle_allocation(vehicle_db, "LG-12", vins=[cars[1].vin, cars[4].logistics_no],
                                                       allowed_countries={"HR"})
    assert mixed["matched"] == 4 and not mixed["missingVins"]
    assert vehicle_service.search_vehicle_allocation(vehicle_db, "LG-12", allowed_brands={"JAECOO"})["matched"] == 0


def test_pasted_logistics_numbers_keep_every_matching_pi_and_ignore_unknowns(vehicle_db):
    for i in range(10):
        _, (car,) = _vin_fill_pi(vehicle_db, quantity=1)
        car.logistics_no = "LG-1" if i < 9 else "LG-2"
    vehicle_db.flush()
    result = vehicle_service.search_vehicle_allocation(vehicle_db, "LG-1，NOT-FOUND\nLG-2，LG-1")
    assert result["matched"] == len(result["vehicles"]) == result["total"] == len(result["items"]) == 10
    assert result["missingLogisticsNos"] == ["NOT-FOUND"]
    assert {v["carCode"] for v in result["vehicles"]} == {code for pi in result["items"] for code in pi["carCodes"]}
    batch = "\n".join(f"LG-{i}" for i in range(65))
    assert vehicle_service.search_vehicle_allocation(vehicle_db, batch)["matched"] == 10
    with pytest.raises(HTTPException, match="64"):
        vehicle_service.search_vehicle_allocation(vehicle_db, "search " * 65)


def test_customs_and_physical_country_never_change_ownership_or_follow_eta(vehicle_db):
    pi, cars = _vin_fill_pi(vehicle_db, quantity=2, country="HR")
    first, second = cars
    updated = vehicle_service.update_vehicle_unit(vehicle_db, first.car_code, {
        "rowVersion": first.row_version, "logisticsNo": "LG-5", "logisticsStatus": "arrived_at_port",
        "eta": "2020-01-01", "physicalCountryCode": "ch", "countryCode": "CH",
    }, "tester")
    assert updated["customsStatus"] is None and updated["physicalCountryCode"] == "CH"
    assert updated["countryCode"] == "HR" and updated["piCode"] == pi
    assert vehicle_service.search_vehicle_allocation(vehicle_db, "CH")["matched"] == 0
    assert vehicle_service.search_vehicle_allocation(vehicle_db, "location:CH", allowed_countries={"HR"})["matched"] == 1
    assert vehicle_service.search_vehicle_allocation(vehicle_db, "location:ch", allowed_countries={"CH"})["matched"] == 0
    assert vehicle_service.search_vehicle_allocation(vehicle_db, "LG-5", allowed_countries={"CH"})["matched"] == 0
    payload = {"carCodes": [v.car_code for v in cars], "rowVersions": {v.car_code: v.row_version for v in cars},
               "fields": {"physicalCountryCode": "CH", "customsStatus": "ready", "logisticsNo": "LG-5"}}
    with pytest.raises(HTTPException) as denied:
        bulk_update_vehicle_units(vehicle_db, payload, "other", allowed_countries={"CH"})
    assert denied.value.status_code == 403 and second.logistics_no is None
    bulk_update_vehicle_units(vehicle_db, payload, "tester", allowed_countries={"HR"})
    assert all((v.country_code, v.physical_country_code, v.customs_status, v.logistics_no) == ("HR", "CH", "ready", "LG-5") for v in cars)
    for changes in ({"customsStatus": "arrived_at_port"}, {"physicalCountryCode": "CHE"}):
        with pytest.raises(HTTPException):
            vehicle_service.update_vehicle_unit(vehicle_db, first.car_code, {"rowVersion": first.row_version, **changes}, "tester")
    vehicle_service.update_vehicle_unit(vehicle_db, first.car_code, {"rowVersion": first.row_version, "customsStatus": "cleared"}, "tester")
    assert first.customs_status == "cleared" and first.logistics_status == "arrived_at_port"


def test_search_combines_terms_on_one_vehicle_and_normalizes_months(vehicle_db):
    pi, cars = _vin_fill_pi(vehicle_db, quantity=2)
    cars[0].model_name, cars[0].powertrain, cars[0].exterior_color_code = "JAECOO5", "BEV", "BW"
    cars[1].model_name, cars[1].powertrain, cars[1].exterior_color_code = "JAECOO7", "HEV", "CL"
    vehicle_db.flush()
    for month in ("2026-09", "202609", "2026/09"):
        result = vehicle_service.search_vehicle_allocation(vehicle_db, f"ch {month} jaecoo5 bev")
        assert result["matched"] == 1 and result["items"][0]["carCodes"] == [cars[0].car_code]
    assert vehicle_service.search_vehicle_allocation(vehicle_db, "JAECOO5 CL")["total"] == 0
    assert vehicle_service.search_vehicle_allocation(vehicle_db, "JAECOO5 BW； JAECOO7 CL")["matched"] == 2
    assert vehicle_service.search_vehicle_allocation(vehicle_db, "%")["total"] == 0
    assert vehicle_service.search_vehicle_allocation(vehicle_db, "CH 已下单")["matched"] == 2
    assert vehicle_service.search_vehicle_allocation(vehicle_db, pi, allowed_brands=set())["total"] == 0


def test_search_bulk_vins_deduplicates_and_hides_unauthorized(vehicle_db, mixed_market_pi):
    pi, cars = mixed_market_pi
    for index, car in enumerate(cars):
        car.vin = f"LVTDB21B9RD{index:06d}"
    vehicle_db.flush()
    result = vehicle_service.search_vehicle_allocation(vehicle_db, "", vins=[cars[0].vin, cars[0].vin, cars[2].vin],
        allowed_countries={"CH"}, allowed_brands={"OMODA"})
    assert result["matched"] == 1 and result["items"][0]["carCodes"] == [cars[0].car_code]
    assert result["missingVins"] == [cars[2].vin]
    assert result["items"][0]["vehicleTotal"] == 2 and result["items"][0]["countries"] == ["CH"]
    with pytest.raises(HTTPException):
        vehicle_service.search_vehicle_allocation(vehicle_db, "", vins=["INVALID"])


def test_search_paginates_after_matching_and_returns_complete_pi_counts(vehicle_db):
    for _ in range(10):
        _vin_fill_pi(vehicle_db, quantity=2)
    first = vehicle_service.search_vehicle_allocation(vehicle_db, "CH")
    second = vehicle_service.search_vehicle_allocation(vehicle_db, "CH", page=2)
    assert first["total"] == second["total"] == 10
    assert first["matched"] == second["matched"] == 20
    assert len(first["items"]) == 8 and len(second["items"]) == 2
    assert not {item["piCode"] for item in first["items"]} & {item["piCode"] for item in second["items"]}


def test_vin_batch_returns_all_pi_matches_in_one_query_response(vehicle_db):
    vins, codes = [], set()
    for index in range(10):
        _, cars = _vin_fill_pi(vehicle_db, quantity=2)
        cars[0].vin = f"LVTDB21B9RD{index:06d}"
        vins.append(cars[0].vin); codes.add(cars[0].car_code)
    vehicle_db.flush()
    result = vehicle_service.search_vehicle_allocation(vehicle_db, "", vins=vins)
    assert result["total"] == len(result["items"]) == 10
    assert {code for item in result["items"] for code in item["carCodes"]} == codes


def test_cross_pi_logistics_updates_only_selected_four_country_two_month_vehicles(vehicle_db):
    targets, untouched, original = [], [], []
    for index, country in enumerate(["CH", "SE", "BG", "CZ"]):
        pi, cars = _vin_fill_pi(vehicle_db, quantity=2, country=country, month=8 if index % 2 else 9)
        targets.append(cars[0]); untouched.append(cars[1])
        original.extend((car.car_code, car.pi_code, vehicle_repo.get_line_by_code(vehicle_db, car.pi_line_code).fob_eur) for car in cars)
    vehicle_db.flush()
    result = vehicle_route.bulk_update_vehicles({"carCodes": [car.car_code for car in targets],
        "rowVersions": {car.car_code: car.row_version for car in targets},
        "fields": {"shipName": "SHIP ALPHA", "logisticsStatus": "on_vessel", "eta": "2026-11-01", "freightEur": 1700, "insuranceEur": 20}},
        vehicle_db, UserContext(role="admin", name="admin"))
    assert result["updatedUnits"] == 4 and result["piCode"] is None
    assert all(car.ship_name == "SHIP ALPHA" and car.logistics_status == "on_vessel" for car in targets)
    assert all(car.freight_eur == 1700 and car.insurance_eur == 20 for car in targets)
    assert all(car.freight_eur is None and car.insurance_eur is None for car in untouched)
    assert all(car.ship_name is None and car.row_version == 1 for car in untouched)
    assert [(car.car_code, car.pi_code, vehicle_repo.get_line_by_code(vehicle_db, car.pi_line_code).fob_eur) for pair in zip(targets, untouched) for car in pair] == original


@pytest.mark.parametrize("problem", ["version", "missing", "duplicate", "brand", "country", "fob", "vin"])
def test_cross_pi_failure_saves_nothing(vehicle_db, problem):
    _, first = _vin_fill_pi(vehicle_db, quantity=2)
    _, second = _vin_fill_pi(vehicle_db, quantity=2)
    targets = [first[0], second[0]]
    payload = {"carCodes": [car.car_code for car in targets], "rowVersions": {car.car_code: car.row_version for car in targets}, "fields": {"shipName": "MUST NOT SAVE"}}
    if problem == "version": payload["rowVersions"][second[0].car_code] += 1
    if problem == "missing": payload["carCodes"].append("MISSING"); payload["rowVersions"]["MISSING"] = 1
    if problem == "duplicate": payload["carCodes"].append(first[0].car_code)
    if problem == "fob": payload["fields"]["fobEur"] = 1
    if problem == "vin": payload["vinList"] = ["LVTDB21B9RD123456"]
    with pytest.raises(HTTPException):
        vehicle_service.bulk_update_vehicle_units(vehicle_db, payload, "tester",
            allowed_countries=set() if problem == "country" else {"CH"},
            allowed_brands=set() if problem == "brand" else None)
    assert all(car.ship_name is None and car.row_version == 1 for car in first + second)


def test_cross_pi_route_rechecks_complete_country_and_brand_scope(vehicle_db, mixed_market_pi):
    _, cars = mixed_market_pi
    _, other = _vin_fill_pi(vehicle_db, quantity=1)
    other[0].brand = "OMODA"; vehicle_db.flush()
    targets = [cars[0], other[0]]
    body = {"carCodes": [car.car_code for car in targets], "rowVersions": {car.car_code: car.row_version for car in targets}, "fields": {"shipName": "SHIP"}}
    denied = {**body, "carCodes": body["carCodes"] + [cars[-1].car_code], "rowVersions": {**body["rowVersions"], cars[-1].car_code: cars[-1].row_version}}
    with pytest.raises(HTTPException) as error:
        vehicle_route.bulk_update_vehicles(denied, vehicle_db, UserContext(role="order_filler", name="ch-filler"))
    assert error.value.status_code == 403 and all(car.ship_name is None for car in targets)
    assert vehicle_route.bulk_update_vehicles(body, vehicle_db, UserContext(role="order_filler", name="ch-filler"))["updatedUnits"] == 2


def test_multi_axis_multi_measure_pivot_subtotals_never_double_count():
    vehicles = [{"carCode": str(i), "countryCode": "CH" if i < 2 else "SE", "modelName": "J5" if i % 2 else "J7",
                 "shipName": "SHIP" if i < 3 else None, "logisticsStatus": "on_vessel", "brand": "JAECOO",
                 "vin": f"VIN-{i}", "fobEur": (i + 1) * 100} for i in range(4)]
    config = {"rows": ["countryCode", "modelName"], "columns": ["shipName", "logisticsStatus"], "measures": ["units", "fob"], "filters": {"brand": ["JAECOO"]}}
    data = generate_vehicle_pivot_excel(vehicles + vehicles[:1], config).getvalue()
    wb = openpyxl.load_workbook(BytesIO(data), data_only=True)
    sheet = wb["Pivot"]; total_row = sheet.max_row - 2
    assert sheet.cell(total_row, sheet.max_column - 1).value == 4
    assert sheet.cell(total_row, sheet.max_column).value == 1000
    assert wb["Source vehicles"].max_row == 5
    assert [sheet.cell(2, c).value for c in (1, 2)] == ["CH", None]
    assert sheet.cell(2, sheet.max_column - 1).value == 2
    config["filters"] = {"brand": ["OTHER"]}
    with pytest.raises(ValueError, match="No vehicles"):
        generate_vehicle_pivot_excel(vehicles, config)


@pytest.mark.parametrize("role,username,expected", [
    ("order_filler", "ch-filler", ["CH"]),
    ("order_filler", "multi-filler", ["CH", "SE"]),
    ("admin", "admin-with-ch-primary", ["CH", "SE"]),
])
def test_pi_list_projects_role_country_units(vehicle_db, mixed_market_pi, monkeypatch, role, username, expected):
    pi, _ = mixed_market_pi
    if vehicle_db.bind.dialect.name == "sqlite":
        # JSONB membership is tested with a real PostgreSQL database when configured.
        header = vehicle_repo.get_header_by_code(vehicle_db, pi)
        monkeypatch.setattr(vehicle_repo, "list_headers", lambda *_args, **_kwargs: ([header], 1))
    result = vehicle_route.list_pi_orders(country="CH" if role == "order_filler" else None,
        month=None, status=None, keyword=None, page=1, page_size=50, session=vehicle_db,
        user=UserContext(role=role, name=username))
    assert result["total"] == 1
    assert result["items"][0]["marketCountryCodes"] == expected
    assert vehicle_repo.get_header_by_code(vehicle_db, pi).market_country_codes == ["CH", "SE"]


def test_admin_reads_all_country_units_without_assignment_clipping(vehicle_db, mixed_market_pi):
    pi, _ = mixed_market_pi
    detail = vehicle_route.get_pi_order(pi, vehicle_db, UserContext(role="admin", name="admin-with-ch-primary"))
    assert detail["header"]["marketCountryCodes"] == ["CH", "SE"]
    assert {car["countryCode"] for car in detail["vehicles"]} == {"CH", "SE"}
    assert detail["vehicleTotal"] == detail["summary"]["totalUnits"] == 4


def test_month_counts_use_role_country_scope(vehicle_db, mixed_market_pi, monkeypatch):
    if vehicle_db.bind.dialect.name == "sqlite":
        monkeypatch.setattr(vehicle_repo, "_header_country_filter", lambda country: models.PiOrderHeader.country_code == country)
    filler = vehicle_route.list_pi_months(year=2026, country="CH", session=vehicle_db,
        user=UserContext(role="order_filler", name="ch-filler"))
    admin = vehicle_route.list_pi_months(year=2026, country=None, session=vehicle_db,
        user=UserContext(role="admin", name="admin-with-ch-primary"))
    assert filler["items"] == [{"month": "2026-09", "piCount": 1, "vehicleCount": 2}]
    assert admin["items"] == [{"month": "2026-09", "piCount": 1, "vehicleCount": 4}]


def test_filler_line_price_uses_visible_market_snapshot(vehicle_db, mixed_market_pi):
    pi, cars = mixed_market_pi
    header = vehicle_repo.get_header_by_code(vehicle_db, pi)
    line = vehicle_repo.list_lines_by_pi(vehicle_db, header.pi_id)[0]
    line.fob_eur = 99999
    allocation = models.PiOrderLineAllocation(pi_id=header.pi_id, pi_line_id=line.pi_line_id,
        pi_code=pi, pi_line_code=line.pi_line_code,
        market_country_code="CH", material_code=line.material_code, order_year=2026, order_month=9,
        quantity=2, fob_eur=12345)
    vehicle_db.add(allocation)
    vehicle_db.commit()
    detail = vehicle_route.get_pi_order(pi, vehicle_db, UserContext(role="order_filler", name="ch-filler"))
    assert detail["lines"][0]["fobEur"] == 12345
    assert detail["lines"][0]["amountEur"] == 24690
    assert detail["lines"][0]["quantity"] == 2
    assert line.fob_eur == 99999  # Projection only, no snapshot rewrite.


@pytest.mark.parametrize("scope", ["foreign", "mixed", "implicit"])
def test_bulk_country_denial_is_atomic(vehicle_db, mixed_market_pi, scope):
    pi, cars = mixed_market_pi
    selected = cars[2:] if scope == "foreign" else cars
    body = {"piCode": pi, "fields": {"remark": "must not save"}}
    if scope != "implicit":
        body.update(carCodes=[car.car_code for car in selected], rowVersions={car.car_code: car.row_version for car in selected})
    with pytest.raises(HTTPException) as error:
        vehicle_route.bulk_update_vehicles(body, vehicle_db, UserContext(role="order_filler", name="ch-filler"))
    assert error.value.status_code == (400 if scope == "implicit" else 403)
    assert all(car.remark is None for car in cars)


def test_bulk_own_country_succeeds_in_mixed_pi(vehicle_db, mixed_market_pi):
    pi, cars = mixed_market_pi
    body = {"piCode": pi, "carCodes": [car.car_code for car in cars[:2]],
            "rowVersions": {car.car_code: car.row_version for car in cars[:2]}, "fields": {"freightEur": 0, "remark": "CH only"}}
    result = vehicle_route.bulk_update_vehicles(body, vehicle_db, UserContext(role="order_filler", name="ch-filler"))
    assert result["updatedUnits"] == 2
    assert all(car.remark == "CH only" for car in cars[:2])
    assert all(car.remark is None for car in cars[2:])


def test_existing_secondary_country_grant_remains_valid(vehicle_db, mixed_market_pi):
    pi, cars = mixed_market_pi
    user = UserContext(role="order_filler", name="multi-filler")
    assert vehicle_route.get_pi_order(pi, vehicle_db, user)["vehicleTotal"] == 4
    body = {"piCode": pi, "carCodes": [car.car_code for car in cars],
            "rowVersions": {car.car_code: car.row_version for car in cars}, "fields": {"remark": "authorized"}}
    assert vehicle_route.bulk_update_vehicles(body, vehicle_db, user)["updatedUnits"] == 4


def test_single_foreign_country_write_is_rejected(vehicle_db, mixed_market_pi):
    _, cars = mixed_market_pi
    with pytest.raises(HTTPException) as error:
        vehicle_route.patch_vehicle(cars[-1].car_code, {"remark": "denied"}, vehicle_db, UserContext(role="order_filler", name="ch-filler"))
    assert error.value.status_code == 403
    assert cars[-1].remark is None


def test_empty_pi_has_no_brand_identity_and_is_admin_only(vehicle_db, mixed_market_pi):
    header = vehicle_service.create_pi_header(vehicle_db, {"countryCode": "CH", "orderYear": 2026, "orderMonth": 10}, "tester")
    with pytest.raises(HTTPException) as denied:
        vehicle_route.get_pi_order(header["piCode"], vehicle_db, UserContext(role="order_filler", name="ch-filler"))
    assert denied.value.status_code == 403
    detail = vehicle_route.get_pi_order(header["piCode"], vehicle_db, UserContext(role="admin", name="admin"))
    assert detail["vehicles"] == []
    assert detail["summary"]["totalUnits"] == 0


def test_export_checks_selected_countries_without_header_country_filter(vehicle_db, mixed_market_pi, monkeypatch):
    pi, cars = mixed_market_pi
    captured = {}
    def export(_session, **kwargs):
        captured.update(kwargs)
        return BytesIO(b"test")
    monkeypatch.setattr(vehicle_route, "export_vehicle_units", export)
    user = UserContext(role="order_filler", name="ch-filler")
    vehicle_route.export_vehicle_allocation({"piCode": pi}, vehicle_db, user)
    assert set(captured["car_codes"]) == {car.car_code for car in cars[:2]}
    with pytest.raises(HTTPException) as error:
        vehicle_route.export_vehicle_allocation({"piCode": pi, "carCodes": [cars[-1].car_code]}, vehicle_db, user)
    assert error.value.status_code == 403


def test_filler_export_without_codes_preserves_line_filter(vehicle_db, mixed_market_pi, monkeypatch):
    pi, cars = _vin_fill_pi(vehicle_db, materials=("BOM-A", "BOM-B"), quantity=2)
    captured = {}
    def export(_session, **kwargs):
        captured.update(kwargs)
        return BytesIO(b"test")
    monkeypatch.setattr(vehicle_route, "export_vehicle_units", export)
    vehicle_route.export_vehicle_allocation({"piCode": pi, "piLineCode": cars[-1].pi_line_code}, vehicle_db, UserContext(role="order_filler", name="ch-filler"))
    assert set(captured["car_codes"]) == {car.car_code for car in cars[2:]}


def test_status_update_rejects_stale_single_version(vehicle_db):
    pi, cars = _vin_fill_pi(vehicle_db)
    car = cars[0]
    version = car.row_version
    vehicle_service.update_vehicle_unit(vehicle_db, car.car_code, {"remark": "new", "rowVersion": version}, "tester")
    vehicle_db.commit()
    with pytest.raises(HTTPException) as error:
        vehicle_service.update_vehicle_unit(vehicle_db, car.car_code, {"remark": "old", "rowVersion": version}, "tester")
    assert error.value.status_code == 409
    assert car.remark == "new"


@pytest.mark.parametrize("conflict", ["stale", "missing", "out_of_scope", "empty"])
def test_checked_update_validates_all_targets_before_writing(vehicle_db, conflict):
    pi, cars = _vin_fill_pi(vehicle_db)
    codes = [car.car_code for car in cars]
    versions = {car.car_code: car.row_version for car in cars}
    if conflict == "stale":
        cars[-1].row_version += 1
        vehicle_db.flush()
    elif conflict == "missing":
        del versions[codes[-1]]
    elif conflict == "out_of_scope":
        codes.append("OTHER-CAR")
        versions["OTHER-CAR"] = 1
    else:
        codes, versions = [], {}
    with pytest.raises(HTTPException) as error:
        bulk_update_vehicle_units(vehicle_db, {"piCode": pi, "carCodes": codes, "rowVersions": versions,
                                               "fields": {"freightEur": 0, "remark": "must not write"}}, "tester")
    assert error.value.status_code == (400 if conflict == "empty" else 409)
    assert all(car.remark is None and car.freight_eur is None for car in cars)


def test_checked_update_uses_versions_and_only_changed_fields(vehicle_db):
    pi, cars = _vin_fill_pi(vehicle_db)
    result = bulk_update_vehicle_units(vehicle_db, {"piCode": pi,
        "carCodes": [car.car_code for car in cars],
        "rowVersions": {car.car_code: car.row_version for car in cars},
        "fields": {"freightEur": 0, "dealerName": "Dealer", "customerRef": "Ref",
                   "actualDepartureDate": "2026-10-01", "remark": "Batch"}}, "tester")
    assert result["updatedUnits"] == 3
    assert all(vehicle_service.vehicle_to_dict(vehicle_db, car)["fobEur"] == 12345
               and car.vin is None and car.freight_eur == 0 for car in cars)


def test_export_uses_complete_ordered_view_not_first_page(vehicle_db):
    pi, cars = _vin_fill_pi(vehicle_db, quantity=150)
    codes = [car.car_code for car in reversed(cars)]
    output = vehicle_service.export_vehicle_units(vehicle_db, pi_code=pi, page=1, page_size=50000,
                                                   car_codes=codes, columns=["carCode", "fobEur"])
    sheet = openpyxl.load_workbook(output).active
    assert sheet.max_row == 151
    assert [sheet.cell(row, 1).value for row in range(2, 152)] == codes
    with pytest.raises(HTTPException) as error:
        vehicle_service.export_vehicle_units(vehicle_db, pi_code=pi, page=1, page_size=50000,
                                               car_codes=[codes[0], "OTHER"], columns=["carCode"])
    assert error.value.status_code == 409


def test_vehicle_costs_single_and_checked_batch_keep_fob_vin_and_quantities(vehicle_db):
    pi, cars = _vin_fill_pi(vehicle_db, quantity=2)
    first, second = cars
    result = vehicle_service.update_vehicle_unit(vehicle_db, first.car_code, {"rowVersion": first.row_version, "freightEur": 123.45, "insuranceEur": 10}, "tester")
    assert (result["freightEur"], result["insuranceEur"], result["fobEur"]) == (123.45, 10, 12345)
    bulk_update_vehicle_units(vehicle_db, {"piCode": pi, "carCodes": [first.car_code], "rowVersions": {first.car_code: first.row_version}, "fields": {"freightEur": 0}}, "tester")
    assert first.freight_eur == 0 and first.insurance_eur == 10
    assert second.freight_eur is None and second.insurance_eur is None
    assert first.vin is None and second.vin is None
    vehicle_service.update_vehicle_unit(vehicle_db, first.car_code, {"rowVersion": first.row_version, "insuranceEur": None}, "tester")
    assert first.insurance_eur is None
    line = vehicle_repo.get_line_by_code(vehicle_db, first.pi_line_code)
    assert line.quantity == 2 and line.fob_eur == 12345
    with pytest.raises(HTTPException, match="Select vehicle rows"):
        bulk_update_vehicle_units(vehicle_db, {"piCode": pi, "fields": {"freightEur": 99}}, "tester")


@pytest.mark.parametrize("value", [-1, "NaN", "Infinity", "1.234", 10**12, True])
def test_invalid_vehicle_cost_is_rejected_before_any_row_change(vehicle_db, value):
    pi, cars = _vin_fill_pi(vehicle_db, quantity=1)
    with pytest.raises(HTTPException, match="non-negative EUR"):
        vehicle_service.update_vehicle_unit(vehicle_db, cars[0].car_code, {"rowVersion": cars[0].row_version, "freightEur": value, "remark": "must not persist"}, "tester")


@pytest.mark.parametrize("version", [None, 0, -1, True, "1", 1.5])
def test_single_update_requires_valid_version_before_any_write(vehicle_db, version):
    _, cars = _vin_fill_pi(vehicle_db, quantity=1)
    previous = cars[0].row_version
    with pytest.raises(HTTPException) as error:
        vehicle_service.update_vehicle_unit(vehicle_db, cars[0].car_code,
            {"rowVersion": version, "remark": "must not save"}, "tester")
    assert error.value.status_code == 400
    assert cars[0].remark is None and cars[0].row_version == previous


@pytest.mark.parametrize("payload", [
    {}, {"carCodes": []}, {"carCodes": "CAR"}, {"carCodes": [""]},
    {"carCodes": ["CAR"], "rowVersions": {}},
    {"carCodes": ["CAR"], "rowVersions": {"CAR": True}},
])
def test_bulk_update_requires_targets_and_versions(vehicle_db, payload):
    pi, cars = _vin_fill_pi(vehicle_db)
    with pytest.raises(HTTPException) as error:
        vehicle_route.bulk_update_vehicles({"piCode": pi, "fields": {"remark": "must not save"}, **payload},
            vehicle_db, UserContext(role="admin", name="admin"))
    assert error.value.status_code == 400
    assert all(car.remark is None for car in cars)


@pytest.mark.parametrize("operation", ["update", "delete"])
@pytest.mark.parametrize("allocation_only", [False, True])
def test_shared_line_write_requires_every_target_country(vehicle_db, mixed_market_pi, operation, allocation_only):
    pi, cars = mixed_market_pi
    line = vehicle_repo.get_line_by_code(vehicle_db, cars[0].pi_line_code)
    if allocation_only:
        vehicle_db.add(models.PiOrderLineAllocation(pi_id=line.pi_id, pi_line_id=line.pi_line_id,
            pi_code=pi, pi_line_code=line.pi_line_code, market_country_code="SE",
            material_code=line.material_code, order_year=2026, order_month=9, quantity=2, fob_eur=12345))
        for car in cars:
            vehicle_db.delete(car)
        vehicle_db.flush()
    previous = line.row_version
    with pytest.raises(HTTPException) as error:
        user = UserContext(role="order_filler", name="ch-filler")
        if operation == "update":
            vehicle_route.patch_pi_order_line(line.pi_line_code, {"powertrain": "BEV"}, vehicle_db, user)
        else:
            vehicle_route.delete_pi_order_line(line.pi_line_code, vehicle_db, user)
    assert error.value.status_code == 403
    assert line.powertrain == "HEV" and line.row_version == previous
    assert vehicle_repo.get_line_by_code(vehicle_db, line.pi_line_code) is line
    if not allocation_only:
        assert all(car.powertrain == "HEV" for car in cars)


@pytest.mark.parametrize("role,username", [("admin", "admin"), ("order_filler", "multi-filler")])
def test_shared_line_write_succeeds_for_all_country_grants(vehicle_db, mixed_market_pi, role, username):
    _, cars = mixed_market_pi
    result = vehicle_route.patch_pi_order_line(cars[0].pi_line_code, {"remark": "authorized"}, vehicle_db,
        UserContext(role=role, name=username))
    assert result["remark"] == "authorized"
    assert cars[0].freight_eur is None and cars[0].remark is None


def test_vehicle_cost_export_uses_visible_order_and_keeps_fob_separate():
    workbook = openpyxl.load_workbook(generate_vehicle_allocation_excel([
        {"carCode": "CAR-1", "fobEur": 12345, "freightEur": 123.45, "insuranceEur": 0},
    ], ["insuranceEur", "carCode", "freightEur", "fobEur"]))
    try:
        assert list(workbook.active.values) == [
            ("Insurance / 保费 (EUR)", "Car Code", "Freight / 运费 (EUR)", "FOB (EUR)"),
            (0, "CAR-1", 123.45, 12345),
        ]
    finally:
        workbook.close()


def test_vehicle_keyword_matches_suffix_and_existing_detail_fields(vehicle_db):
    pi_code, cars = _vin_fill_pi(vehicle_db, materials=("T71607VBWMM0007",), quantity=1)
    cars[0].remark = "Priority customer"
    cars[0].ship_name = "Atlantic vessel"
    cars[0].dealer_code = "D-123"
    vehicle_db.flush()
    for keyword in ("0007", "priority", "atlantic", "D-123", "HEV"):
        assert vehicle_service.list_vehicle_units(vehicle_db, keyword=keyword, pi_code=pi_code)["total"] == 1
    assert vehicle_service.list_vehicle_units(vehicle_db, keyword="0007", country="SE")["total"] == 0


def _vin_rows(material, count, offset=0):
    return [{"sourceRow": index + 2, "bom": material, "vin": f"LVTDB21B9RD{index + offset:06d}"} for index in range(count)]


def test_pi_month_summary_counts_before_pagination_and_keeps_empty_pis(vehicle_db, monkeypatch):
    # This fixture is SQLite. Verify the shared production JSONB predicate separately;
    # the test below exercises aggregation with direct-country headers, not JSONB emulation.
    from sqlalchemy.dialects.postgresql import dialect
    predicate = vehicle_repo._header_country_filter("CH")
    compiled = predicate.compile(dialect=dialect())
    assert "market_country_codes @>" in str(compiled)
    assert ["CH"] in compiled.params.values()
    monkeypatch.setattr(vehicle_repo, "_header_country_filter", lambda country: models.PiOrderHeader.country_code == country)
    pi, cars = _vin_fill_pi(vehicle_db, materials=("BOM-A", "BOM-B"), quantity=3)
    for car in cars[:2]:
        car.country_code = "SE"
    for _ in range(51):
        vehicle_service.create_pi_header(vehicle_db, {"countryCode": "CH", "orderYear": 2026, "orderMonth": 9}, "tester")
    vehicle_service.create_pi_header(vehicle_db, {"countryCode": "CH", "orderYear": 2026, "orderMonth": 10}, "tester")
    vehicle_service.create_pi_header(vehicle_db, {"countryCode": "SE", "orderYear": 2026, "orderMonth": 9}, "tester")
    vehicle_service.create_pi_header(vehicle_db, {"countryCode": "CH", "orderYear": 2025, "orderMonth": 9}, "tester")
    vehicle_db.flush()
    assert vehicle_repo.pi_month_summary(vehicle_db, 2026, "CH") == {"year": 2026, "items": [
        {"month": "2026-09", "piCount": 52, "vehicleCount": 4},
        {"month": "2026-10", "piCount": 1, "vehicleCount": 0},
    ]}
    assert vehicle_repo.pi_month_summary(vehicle_db, 2026)["items"][0] == {
        "month": "2026-09", "piCount": 53, "vehicleCount": 6,
    }
    assert vehicle_repo.pi_month_summary(vehicle_db, 2024, "CH")["items"] == []
    assert vehicle_repo.list_headers(vehicle_db, country="CH", month="2026-09", page_size=50)[1] == 52
    assert vehicle_repo.get_header_by_code(vehicle_db, pi).order_month == "2026-09"


def test_pi_month_route_validates_country_before_query(monkeypatch):
    calls = []
    def validate(session, name, role, country):
        calls.append(country)
        if country != "CH":
            raise HTTPException(403, "Country access denied")
    monkeypatch.setattr(vehicle_route, "validate_country_access", validate)
    monkeypatch.setattr(vehicle_repo, "pi_month_summary", lambda session, **kw: kw)
    monkeypatch.setattr(vehicle_route, "ordering_countries", lambda session, user: {"CH"})
    monkeypatch.setattr(vehicle_route, "ordering_brands", lambda session, user: {"OMODA"})
    user = SimpleNamespace(name="filler", role="order_filler")
    assert vehicle_route.list_pi_months(year=2026, country="ch", session=object(), user=user) == {"year": 2026, "country": "CH", "allowed_countries": {"CH"}, "allowed_brands": {"OMODA"}}
    for country in ("SE",):
        with pytest.raises(HTTPException) as exc:
            vehicle_route.list_pi_months(year=2026, country=country, session=object(), user=user)
        assert exc.value.status_code == 403
    assert vehicle_route.list_pi_months(year=2026, country=None, session=object(), user=user)["allowed_countries"] == {"CH"}
    assert calls == ["CH", "SE"]


def test_clear_vins_preserves_slots_and_skips_already_cleared(vehicle_db):
    pi, cars = _vin_fill_pi(vehicle_db)
    rows = _vin_rows("BOM-A", 2)
    preview = vehicle_service.preview_vehicle_import(vehicle_db, rows, pi_code=pi)
    vehicle_service.apply_vehicle_import(vehicle_db, rows, "tester", vin_preview=preview)
    vehicle_db.commit()
    codes = [v.car_code for v in cars]
    cars[0].ship_name = "Unchanged ship"
    before = [(v.car_code, v.material_code, v.country_code, v.logistics_status) for v in cars]
    removal = vehicle_service.preview_vehicle_import(vehicle_db, rows, pi_code=pi, remove_vins=True)
    assert removal["removedUnits"] == 2
    assert removal["remainingUnits"] == 3
    result = vehicle_service.apply_vehicle_import(vehicle_db, rows, "tester", vin_preview=removal)
    vehicle_db.commit()
    assert result["removedUnits"] == 2
    assert [v.car_code for v in cars] == codes
    assert [(v.car_code, v.material_code, v.country_code, v.logistics_status) for v in cars] == before
    assert cars[0].ship_name == "Unchanged ship"
    again = vehicle_service.preview_vehicle_import(vehicle_db, rows, pi_code=pi, remove_vins=True)
    assert again["removedUnits"] == 0 and again["skippedUnits"] == 2


def test_clear_vin_rejects_other_pi_and_stale_targets(vehicle_db):
    pi, cars = _vin_fill_pi(vehicle_db)
    other_pi, other_cars = _vin_fill_pi(vehicle_db)
    cars[0].vin, other_cars[0].vin = _vin_rows("BOM-A", 2)[0]["vin"], _vin_rows("BOM-A", 2)[1]["vin"]
    vehicle_db.commit()
    other = vehicle_service.preview_vehicle_import(vehicle_db, [{"bom": "BOM-A", "vin": other_cars[0].vin}], pi_code=pi, remove_vins=True)
    assert other["status"] == "error"
    row = {"bom": "BOM-A", "vin": cars[0].vin, "car_code": cars[0].car_code}
    preview = vehicle_service.preview_vehicle_import(vehicle_db, [row], pi_code=pi, remove_vins=True)
    cars[0].row_version += 1
    vehicle_db.commit()
    with pytest.raises(HTTPException, match="Target changed"):
        vehicle_service.apply_vehicle_import(vehicle_db, [row], "tester", vin_preview=preview)
    assert cars[0].vin and other_cars[0].vin


def test_vehicle_sort_is_before_pagination_and_does_not_change_powertrain(vehicle_db):
    pi, cars = _vin_fill_pi(vehicle_db, quantity=6)
    for car, model, powertrain in zip(cars, ["JAECOO10", "JAECOO5", "JAECOO5", "JAECOO5", "JAECOO5", "JAECOO7"], ["ICE", "BEV", "HEV", "ICE", "PHEV", "HEV"], strict=True):
        car.brand, car.model_name, car.powertrain, car.version, car.bom = "JAECOO", model, powertrain, "Select", "BASE"
    vehicle_db.commit()
    first, total = vehicle_repo.list_vehicles(vehicle_db, pi_code=pi, page=1, page_size=3)
    second, _ = vehicle_repo.list_vehicles(vehicle_db, pi_code=pi, page=2, page_size=3)
    assert total == 6
    assert [c.powertrain for c in first] == ["ICE", "HEV", "BEV"]
    assert [c.model_name for c in second] == ["JAECOO5", "JAECOO7", "JAECOO10"]
    assert cars[0].powertrain == "ICE"


def test_pi_detail_does_not_truncate_the_clear_selection_scope(vehicle_db):
    pi, _ = _vin_fill_pi(vehicle_db, quantity=5001)
    detail = vehicle_service.get_pi_detail(vehicle_db, pi)
    assert detail["vehicleTotal"] == len(detail["vehicles"]) == 5001


def test_vehicle_fob_uses_market_snapshot_and_not_current_bom(vehicle_db):
    pi, cars = _vin_fill_pi(vehicle_db)
    line = vehicle_repo.get_line_by_code(vehicle_db, cars[0].pi_line_code)
    vehicle_db.add(models.PiOrderLineAllocation(pi_id=line.pi_id, pi_code=pi, pi_line_id=line.pi_line_id,
        pi_line_code=line.pi_line_code, market_country_code="CH", material_code="BOM-A", order_year=2026,
        order_month=9, quantity=3, fob_eur=23456))
    vehicle_db.flush()
    assert vehicle_service.vehicle_to_dict(vehicle_db, cars[0])["fobEur"] == 23456
    cars[1].country_code = "SE"
    assert vehicle_service.vehicle_to_dict(vehicle_db, cars[1])["fobEur"] is None
    assert line.fob_eur == 12345


@pytest.mark.parametrize("names,expected", [(["Black-Black"], "Black-Black"), (["Black-Black", "White"], None)])
def test_new_pi_interior_uses_only_unambiguous_template_value(monkeypatch, names, expected):
    sku = SimpleNamespace(material_code="A", bom_template="BASE", baseline_version_id="v1", brand="JAECOO",
        model_name="JAECOO5", version="Select", powertrain="HEV", exterior_color_name="Black", exterior_color_code="BW",
        interior_color_name=None, interior_colour_code=None)
    monkeypatch.setattr(order_repo, "get_sku_by_material_code_any_status", lambda *_: sku)
    monkeypatch.setattr(order_repo, "get_fob_for_country_sku", lambda *_: None)
    monkeypatch.setattr(order_repo, "list_bom_template_skus", lambda *_: [SimpleNamespace(interior_color_name=n, interior_colour_code=None) for n in names])
    assert _line_payload_from_material(object(), "CH", "A", {})["interiorColorName"] == expected


def test_ship_file_visible_scope_and_engine_aliases(vehicle_db, tmp_path, monkeypatch):
    pi, cars = _vin_fill_pi(vehicle_db, quantity=2)
    cars[0].vin = "LVTDB21B9RD123456"
    vehicle_db.flush()
    monkeypatch.setattr(vehicle_route, "IMPORT_SESSION_DIR", tmp_path / "sessions")
    book = openpyxl.Workbook()
    book.active.append(["VIN", "物料号", "发动机序列号", "物料组号", "出口国家"])
    book.active.append([cars[0].vin, "BOM-A", "ENGINE-A", "GROUP-ONLY", "WRONG COUNTRY"])
    book.active.append(["LVTDB21B9RD123457", "BOM-A", "ENGINE-HIDDEN"])
    book.active.row_dimensions[3].hidden = True
    def upload(include_hidden):
        file = BytesIO(); book.save(file); file.seek(0)
        return vehicle_route.preview_import(file=UploadFile(file=file, filename="ship.xlsx"),
            pi_code=pi, pi_codes=None, include_hidden=include_hidden, allow_replacing=False,
            remove_vins=False, session=vehicle_db, user=UserContext(role="admin", name="tester"))
    preview = upload(False)
    assert (preview["fileRows"], preview["visibleRows"], preview["totalRows"]) == (2, 1, 1)
    assert preview["previewRows"][0]["action"] == "update"
    assert preview["previewRows"][0]["engineId"] == "ENGINE-A"
    assert preview["engineUpdatedUnits"] == 1 and preview["filledUnits"] == 0
    vehicle_route.apply_import(preview["importId"], session=vehicle_db, user=UserContext(role="admin", name="tester"))
    assert cars[0].engine_id == "ENGINE-A" and cars[0].country_code == "CH"
    assert cars[1].vin is None and cars[1].engine_id is None
    assert upload(False)["updatedUnits"] == 0
    assert upload(True)["totalRows"] == 2
    exported = openpyxl.load_workbook(vehicle_service.export_vehicle_units(vehicle_db, pi_code=pi,
        columns=["carCode", "vin", "engineId"]), data_only=True)
    assert exported.active.cell(2, 3).value == "ENGINE-A"


def test_cross_pi_vin_engine_fill_requires_unambiguous_targets_and_is_atomic(vehicle_db):
    pi1, first = _vin_fill_pi(vehicle_db, quantity=2, country="CH", month=8)
    pi2, second = _vin_fill_pi(vehicle_db, quantity=2, country="SE", month=9)
    first[0].vin = "LVTDB21B9RD123456"; vehicle_db.flush()
    rows = [{"sourceRow": 2, "material_code": "BOM-A", "vin": first[0].vin, "engine_id": "ENGINE-A"},
            {"sourceRow": 3, "material_code": "BOM-A", "vin": "LVTDB21B9RD123457", "engine_id": "ENGINE-B"}]
    preview = vehicle_service.preview_vehicle_import(vehicle_db, rows, pi_codes=[pi1, pi2])
    assert preview["status"] == "error" and preview["previewRows"][1]["carCode"] is None
    assert "select target CarCode" in " ".join(preview["errors"])
    rows[1]["car_code"] = second[0].car_code
    preview = vehicle_service.preview_vehicle_import(vehicle_db, rows, pi_codes=[pi1, pi2])
    assert preview["updatedUnits"] == 2 and preview["engineUpdatedUnits"] == 2
    second[0].row_version += 1; vehicle_db.flush()
    with pytest.raises(HTTPException) as error:
        vehicle_service.apply_vehicle_import(vehicle_db, rows, "tester", vin_preview=preview)
    assert error.value.status_code == 409
    assert first[0].engine_id is None and second[0].vin is None
    preview = vehicle_service.preview_vehicle_import(vehicle_db, rows, pi_codes=[pi1, pi2])
    with pytest.raises(HTTPException):
        vehicle_service.apply_vehicle_import(vehicle_db, rows, "tester", vin_preview=preview, allowed_countries={"CH"})
    assert first[0].engine_id is None and second[0].vin is None
    result = vehicle_service.apply_vehicle_import(vehicle_db, rows, "tester", vin_preview=preview)
    assert result["updatedUnits"] == 2 and result["createdUnits"] == 0
    assert first[0].engine_id == "ENGINE-A" and second[0].engine_id == "ENGINE-B"
    assert second[0].vin == rows[1]["vin"] and second[1].vin is None
    repeat = vehicle_service.preview_vehicle_import(vehicle_db, rows, pi_codes=[pi1, pi2])
    assert repeat["updatedUnits"] == 0 and repeat["skippedUnits"] == 2


def test_vin_fill_parser_accepts_bom_vin_below_title(tmp_path):
    workbook = openpyxl.Workbook()
    sheet = workbook.active
    sheet.cell(1, 1, "Production list")
    sheet.cell(8, 2, "BOM")
    sheet.cell(8, 7, "VIN")
    sheet.cell(9, 2, "BOM-A")
    sheet.cell(9, 7, "LVTDB21B9RD123456")
    path = tmp_path / "sample.xlsx"
    workbook.save(path)
    assert parse_vehicle_allocation_xlsx(path, vin_fill=True) == [{"sourceRow": 9, "bom": "BOM-A", "vin": "LVTDB21B9RD123456"}]
    with pytest.raises(ValueError):
        parse_vehicle_allocation_xlsx(path)


@pytest.mark.parametrize("header,key", [("BOM", "bom"), ("Material Code", "material_code"), ("物料号", "material_code")])
def test_vin_fill_parser_material_header_aliases(tmp_path, header, key):
    workbook = openpyxl.Workbook()
    workbook.active.append([header, "VIN"])
    workbook.active.append(["T71604NCLMH0035", "LVTDB21B9RD123456"])
    path = tmp_path / "material-vin.xlsx"
    workbook.save(path)
    assert parse_vehicle_allocation_xlsx(path, vin_fill=True) == [
        {"sourceRow": 2, key: "T71604NCLMH0035", "vin": "LVTDB21B9RD123456"},
    ]


def test_vin_fill_parser_rejects_material_group_header(tmp_path):
    workbook = openpyxl.Workbook()
    workbook.active.append(["物料号组", "VIN"])
    workbook.active.append(["T71604N**MH0035", "LVTDB21B9RD123456"])
    path = tmp_path / "material-group.xlsx"
    workbook.save(path)
    with pytest.raises(ValueError, match="完整物料号"):
        parse_vehicle_allocation_xlsx(path, vin_fill=True)


def _shipping_row(**overrides):
    return {**_vin_rows("BOM-A", 1)[0], "sourceSheet": "Vessels", "sheetRow": 7, "ship_name": "Wave",
            "etd": "2026-10-02", "eta": "2026-11-05", **overrides}


def test_plain_vin_import_can_fill_but_not_replace_a_logistics_number(vehicle_db):
    pi, (car,) = _vin_fill_pi(vehicle_db, quantity=1)
    row = _shipping_row(sourceSheet=None, logistics_no="000123", customs_status="cleared", physical_country_code="HR")
    car.vin = row["vin"]
    vehicle_db.commit()
    preview = vehicle_service.preview_vehicle_import(vehicle_db, [row], pi_code=pi)
    item, = preview["previewRows"]
    assert item["action"] == "update" and item["logisticsNo"] == "000123" and car.logistics_no is None
    vehicle_service.apply_vehicle_import(vehicle_db, [row], "tester", vin_preview=preview)
    assert car.logistics_no == "000123" and car.ship_name is car.customs_status is car.physical_country_code is None
    for number in ("000123", None, "other"):
        row["logistics_no"] = number
        preview = vehicle_service.preview_vehicle_import(vehicle_db, [row], pi_code=pi)
        item, = preview["previewRows"]
        assert item["action"] == "skip" and bool(item["warnings"]) == (number == "other")
        vehicle_service.apply_vehicle_import(vehicle_db, [row], "tester", vin_preview=preview)
    assert car.logistics_no == "000123"


def test_shipping_fills_only_blanks_and_repeat_is_noop(vehicle_db):
    pi, (car,) = _vin_fill_pi(vehicle_db, quantity=1)
    row = _shipping_row(country_code="HR")
    car.vin, car.etd = row["vin"], date(2026, 10, 2)
    vehicle_db.commit()
    before = (car.allocation_status, car.logistics_status, car.row_version)
    preview = vehicle_service.preview_vehicle_import(vehicle_db, [row], pi_code=pi)
    item = preview["previewRows"][0]
    assert (item["sourceSheet"], item["sheetRow"], item["countryCode"]) == ("Vessels", 7, "CH")
    assert item["action"] == "update" and preview["updatedUnits"] == 1 and not item["warnings"]
    assert (item["shipName"], item["etd"], item["eta"]) == ("Wave", None, "2026-11-05")
    assert item["logisticsInput"]["etd"] == "2026-10-02" and car.ship_name is None and car.eta is None
    result = vehicle_service.apply_vehicle_import(vehicle_db, [row], "tester", vin_preview=preview)
    assert result["createdUnits"] == 0 and result["updatedUnits"] == 1
    assert (car.ship_name, car.etd, car.eta) == ("Wave", date(2026, 10, 2), date(2026, 11, 5))
    assert (car.allocation_status, car.logistics_status, car.country_code) == (*before[:2], "CH")
    for repeat in (row, _shipping_row(ship_name="", etd=None, eta=None)):
        preview = vehicle_service.preview_vehicle_import(vehicle_db, [repeat], pi_code=pi)
        assert preview["skippedUnits"] == 1 and preview["updatedUnits"] == 0
        vehicle_service.apply_vehicle_import(vehicle_db, [repeat], "tester", vin_preview=preview)
    assert car.row_version == before[2] + 1


@pytest.mark.parametrize("conflict", ["ship", "etd", "eta", "pickup", "invalid", "parser"])
def test_shipping_conflicts_allow_vin_without_mixing_dates(vehicle_db, conflict):
    pi, (car,) = _vin_fill_pi(vehicle_db, quantity=1)
    row = _shipping_row()
    if conflict == "ship":
        car.ship_name = "Other vessel"
    elif conflict == "etd":
        car.etd = date(2026, 10, 1)
    elif conflict == "eta":
        car.eta = date(2026, 11, 6)
    elif conflict == "pickup":
        car.ready_for_pickup_date = date(2026, 11, 1)
    elif conflict == "invalid":
        row["eta"] = "2026-09-01"
    else:
        row.update(etd=None, eta=None, logisticsWarning="Could not resolve the schedule")
    vehicle_db.commit()
    dates = car.etd, car.eta
    preview = vehicle_service.preview_vehicle_import(vehicle_db, [row], pi_code=pi)
    item = preview["previewRows"][0]
    assert preview["status"] == "ok" and item["warnings"] and item["action"] == "fill"
    assert item["etd"] is None and item["eta"] is None
    assert item["logisticsInput"]["ship_name"] == "Wave"
    vehicle_service.apply_vehicle_import(vehicle_db, [row], "tester", vin_preview=preview)
    assert car.vin == row["vin"] and (car.etd, car.eta) == dates
    assert car.ship_name == ("Other vessel" if conflict == "ship" else "Wave")


def test_shipping_needs_source_and_never_changes_logistics_on_removal(vehicle_db):
    pi, (car,) = _vin_fill_pi(vehicle_db, quantity=1)
    for row, remove in [(_shipping_row(sourceSheet=None), False), (_shipping_row(), True)]:
        preview = vehicle_service.preview_vehicle_import(vehicle_db, [row], pi_code=pi, remove_vins=remove)
        assert preview["previewRows"][0]["action"] == ("remove" if remove else "fill")
        vehicle_service.apply_vehicle_import(vehicle_db, [row], "tester", vin_preview=preview)
        assert not any([car.ship_name, car.etd, car.eta])
    assert car.vin is None


def test_shipping_rechecks_country_brand_and_row_version(vehicle_db):
    pi, (car,) = _vin_fill_pi(vehicle_db, quantity=1)
    row = _shipping_row()
    preview = vehicle_service.preview_vehicle_import(vehicle_db, [row], pi_code=pi)
    for restriction in ({"allowed_countries": {"SE"}}, {"allowed_brands": {"JAECOO"}}):
        denied = vehicle_service.preview_vehicle_import(vehicle_db, [row], pi_code=pi, **restriction)
        assert denied["status"] == "error" and denied["previewRows"][0]["countryCode"] is None
        with pytest.raises(HTTPException, match="Target changed"):
            vehicle_service.apply_vehicle_import(vehicle_db, [row], "tester", vin_preview=preview, **restriction)
    car.row_version += 1
    vehicle_db.flush()
    with pytest.raises(HTTPException, match="Target changed"):
        vehicle_service.apply_vehicle_import(vehicle_db, [row], "tester", vin_preview=preview)
    assert not any([car.vin, car.ship_name, car.etd, car.eta])


def test_vin_fill_incremental_full_file_and_duplicate_reupload(vehicle_db):
    pi, vehicles = _vin_fill_pi(vehicle_db, ("BOM-A", "BOM-B"), quantity=225)
    rows = _vin_rows("BOM-A", 225) + _vin_rows("BOM-B", 225, offset=225)
    for index, row in enumerate(rows):
        row["sourceRow"] = index + 2
    first = vehicle_service.preview_vehicle_import(vehicle_db, rows[:80], pi_code=pi)
    assert first["filledUnits"] == 80
    vehicle_service.apply_vehicle_import(vehicle_db, rows[:80], "tester", vin_preview=first)
    vehicle_db.commit()
    full = vehicle_service.preview_vehicle_import(vehicle_db, rows, pi_code=pi)
    assert len(full["previewRows"]) == 450  # No 200-row truncation.
    assert (full["filledUnits"], full["skippedUnits"], full["remainingUnits"]) == (370, 80, 0)
    result = vehicle_service.apply_vehicle_import(vehicle_db, rows, "tester", vin_preview=full)
    vehicle_db.commit()
    assert result["createdUnits"] == 0 and result["updatedUnits"] == 370
    repeat = vehicle_service.preview_vehicle_import(vehicle_db, rows, pi_code=pi)
    assert repeat["skippedUnits"] == 450 and repeat["updatedUnits"] == 0
    codes = [v.car_code for v in vehicles]
    assert [v.car_code for v in vehicle_repo.list_vehicles_for_bulk_update(vehicle_db, pi_code=pi)] == codes
    assert all(v.powertrain == "HEV" and v.logistics_status == "pending" for v in vehicles)


def test_vin_fill_reserves_explicit_target_and_replacement_is_opt_in(vehicle_db):
    pi, vehicles = _vin_fill_pi(vehicle_db)
    rows = _vin_rows("BOM-A", 2)
    rows[1]["car_code"] = vehicles[0].car_code
    preview = vehicle_service.preview_vehicle_import(vehicle_db, rows, pi_code=pi)
    assert preview["previewRows"][0]["carCode"] == vehicles[1].car_code
    vehicle_service.apply_vehicle_import(vehicle_db, rows, "tester", vin_preview=preview)
    vehicle_db.commit()
    correction = _vin_rows("BOM-A", 1, offset=999)
    correction[0]["old_vin"] = vehicles[0].vin
    denied = vehicle_service.preview_vehicle_import(vehicle_db, correction, pi_code=pi)
    assert denied["status"] == "error" and denied["conflictUnits"] == 1
    allowed = vehicle_service.preview_vehicle_import(vehicle_db, correction, pi_code=pi, allow_replacing=True)
    assert allowed["replacedUnits"] == 1
    assert allowed["previewRows"][0]["oldVin"] == vehicles[0].vin
    vehicle_service.apply_vehicle_import(vehicle_db, correction, "tester", vin_preview=allowed)
    assert vehicles[0].vin.endswith("000999")


@pytest.mark.parametrize("issue", ["duplicate", "unknown", "overflow", "wrong-target", "occupied", "ambiguous", "country"])
def test_vin_fill_conflicts_do_not_create_or_write(vehicle_db, issue):
    pi, vehicles = _vin_fill_pi(vehicle_db, ("BOM-A", "BOM-B"), quantity=1)
    rows = _vin_rows("BOM-A", 1)
    countries = None
    if issue == "duplicate":
        rows *= 2
    elif issue == "unknown":
        rows[0]["bom"] = "OTHER"
    elif issue == "overflow":
        rows += _vin_rows("BOM-A", 1, offset=22)
    elif issue == "wrong-target":
        rows[0]["car_code"] = vehicles[1].car_code
    elif issue == "occupied":
        vehicles[1].vin = rows[0]["vin"]
        vehicle_db.commit()
    elif issue == "ambiguous":
        vehicles[1].material_code = "BOM-A"
        vehicle_db.commit()
    else:
        countries = {"SE"}
    preview = vehicle_service.preview_vehicle_import(vehicle_db, rows, pi_code=pi, allow_replacing=True, allowed_countries=countries)
    assert preview["status"] == "error"
    with pytest.raises(HTTPException):
        vehicle_service.apply_vehicle_import(vehicle_db, rows, "tester", vin_preview=preview, allowed_countries=countries)
    assert vehicles[0].vin is None
    assert len(vehicle_repo.list_vehicles_for_bulk_update(vehicle_db, pi_code=pi)) == 2


def test_vin_fill_stale_preview_rejects_every_row(vehicle_db):
    pi, vehicles = _vin_fill_pi(vehicle_db)
    rows = _vin_rows("BOM-A", 2)
    preview = vehicle_service.preview_vehicle_import(vehicle_db, rows, pi_code=pi)
    vehicles[1].row_version += 1
    vehicle_db.commit()
    with pytest.raises(HTTPException) as error:
        vehicle_service.apply_vehicle_import(vehicle_db, rows, "tester", vin_preview=preview)
    assert error.value.status_code == 409
    assert all(v.vin is None for v in vehicles)


def test_vin_fill_apply_preview_owner_is_checked(tmp_path, monkeypatch):
    monkeypatch.setattr(vehicle_route, "IMPORT_SESSION_DIR", tmp_path)
    (tmp_path / "preview.json").write_text(json.dumps({"owner": "another", "rows": [], "vinPreview": {"piCode": "PI-CH-202609-001"}}))
    with pytest.raises(HTTPException) as error:
        vehicle_route.apply_import("preview", session=object(), user=SimpleNamespace(name="tester", role="admin"))
    assert error.value.status_code == 403


def test_vin_import_runtime_uses_configured_writable_ops_root():
    result = subprocess.run([sys.executable, "-c", "from app.api.routes.order_genius_vehicle_allocation import IMPORT_SESSION_DIR; print(IMPORT_SESSION_DIR)"],
                            env={**os.environ, "APP_PROJECT_ROOT": "/readonly-release", "APP_COC_MATCH_JOB_ROOT": "/var/cache/jato-test/coc_match"},
                            capture_output=True, text=True, check=True)
    assert Path(result.stdout.strip()) == Path("/var/cache/jato-test/vehicle_allocation_imports").resolve()


def test_vin_fill_file_preview_apply_keeps_only_session_json_then_cleans(vehicle_db, tmp_path, monkeypatch):
    pi, vehicles = _vin_fill_pi(vehicle_db)
    monkeypatch.setattr(vehicle_route, "IMPORT_SESSION_DIR", tmp_path)
    workbook = openpyxl.Workbook()
    workbook.active.append(["BOM", "VIN"])
    workbook.active.append(["BOM-A", "LVTDB21B9RD123456"])
    file = BytesIO()
    workbook.save(file)
    file.seek(0)
    user = SimpleNamespace(name="tester", role="admin")
    preview = vehicle_route.preview_import(file=UploadFile(file=file, filename="production.xlsx"), pi_code=pi,
                                           pi_codes=None, include_hidden=False, allow_replacing=False, session=vehicle_db, user=user)
    assert len(list(tmp_path.iterdir())) == 1
    assert json.loads((tmp_path / f'{preview["importId"]}.json').read_text())["owner"] == "tester"
    result = vehicle_route.apply_import(preview["importId"], session=vehicle_db, user=user)
    assert result["createdUnits"] == 0 and result["updatedUnits"] == 1
    assert vehicles[0].vin == "LVTDB21B9RD123456"
    assert not list(tmp_path.iterdir())


def test_vin_fill_failed_write_rolls_back_earlier_updates(vehicle_db, monkeypatch):
    pi, vehicles = _vin_fill_pi(vehicle_db)
    rows = _vin_rows("BOM-A", 2)
    preview = vehicle_service.preview_vehicle_import(vehicle_db, rows, pi_code=pi)
    original = vehicle_service._apply_vehicle_updates
    def fail_second(session, vehicle, payload, username):
        if vehicle.car_code == vehicles[1].car_code:
            raise HTTPException(409, "Concurrent conflict")
        original(session, vehicle, payload, username)
    monkeypatch.setattr(vehicle_service, "_apply_vehicle_updates", fail_second)
    with pytest.raises(HTTPException):
        vehicle_service.apply_vehicle_import(vehicle_db, rows, "tester", vin_preview=preview)
    assert all(v.vin is None for v in vehicles)


def test_custom_header_and_values_are_exported_as_text_not_formulas():
    book = openpyxl.load_workbook(generate_vehicle_allocation_excel([{"custom:test": "=1+1"}],
        ["custom:test"], custom_labels={"custom:test": "=2+2"}))
    assert book.active["A1"].data_type == book.active["A2"].data_type == "s"


def test_shared_custom_columns_ownership_admin_and_soft_delete(vehicle_db):
    alice, bob, admin = [UserContext(role=role, name=name) for name, role in [("alice", "viewer"), ("bob", "viewer"), ("admin", "admin")]]
    column = vehicle_route.create_custom_column({"label": "船批参考"}, vehicle_db, alice)
    assert vehicle_route.list_custom_columns(vehicle_db, bob)["items"] == [{**column, "canDelete": False}]
    with pytest.raises(HTTPException) as forbidden:
        vehicle_route.delete_custom_column(column["id"], vehicle_db, bob)
    assert forbidden.value.status_code == 403
    vehicle_route.delete_custom_column(column["id"], vehicle_db, admin)
    assert vehicle_route.list_custom_columns(vehicle_db, alice)["items"] == []
    assert vehicle_db.get(models.VehicleCustomColumn, column["id"]).is_active is False
    own = vehicle_route.create_custom_column({"label": "另一列"}, vehicle_db, alice)
    vehicle_route.delete_custom_column(own["id"], vehicle_db, alice)
    with pytest.raises(HTTPException) as system:
        vehicle_route.delete_custom_column("engineId", vehicle_db, admin)
    assert system.value.status_code == 404


@pytest.mark.parametrize("label", ["", "VIN", "engineId", "FOB (EUR)", "x" * 61, None])
def test_custom_column_rejects_invalid_or_system_names(vehicle_db, label):
    with pytest.raises(HTTPException):
        vehicle_route.create_custom_column({"label": label}, vehicle_db, UserContext(role="admin", name="admin"))


def test_shared_custom_values_reuse_vehicle_scope_versions_and_exports(vehicle_db, mixed_market_pi):
    pi, cars = mixed_market_pi
    column = vehicle_route.create_custom_column({"label": "船批参考"}, vehicle_db, UserContext(role="admin", name="admin"))
    key = column["id"]
    editor = models.User(username="shared-editor", password_hash="test", role="editor", is_active=True,
                         primary_country_code="CH", secondary_country_codes=[], brands=["OMODA"])
    vehicle_db.add(editor); vehicle_db.commit()
    user = UserContext(role="editor", name=editor.username)
    payload = {"carCodes": [cars[0].car_code], "rowVersions": {cars[0].car_code: cars[0].row_version}, "fields": {"customValues": {key: "=not a formula"}}}
    before = vehicle_service.get_pi_detail(vehicle_db, pi)
    with pytest.raises(HTTPException) as denied:
        vehicle_route.update_custom_values(payload, vehicle_db, UserContext(role="viewer", name="readonly"))
    assert denied.value.status_code == 403
    vehicle_route.update_custom_values(payload, vehicle_db, user)
    result = vehicle_service.get_pi_detail(vehicle_db, pi)
    assert result["header"] == before["header"] and result["lines"] == before["lines"]
    assert cars[0].custom_values == {key: "=not a formula"} and all(v.custom_values is None for v in cars[1:])
    with pytest.raises(HTTPException) as stale:
        vehicle_route.update_custom_values(payload, vehicle_db, user)
    assert stale.value.status_code == 409
    payload["carCodes"] = [cars[2].car_code]; payload["rowVersions"] = {cars[2].car_code: cars[2].row_version}
    with pytest.raises(HTTPException) as denied:
        vehicle_route.update_custom_values(payload, vehicle_db, user)
    assert denied.value.status_code == 403 and cars[2].custom_values is None
    payload["fields"] = {"freightEur": 100}
    with pytest.raises(HTTPException) as limited:
        vehicle_route.update_custom_values(payload, vehicle_db, user)
    assert limited.value.status_code == 400
    buffer = vehicle_service.export_vehicle_units(vehicle_db, columns=["carCode", f"custom:{key}"], car_codes=[cars[0].car_code], pi_code=pi, page_size=10000)
    sheet = openpyxl.load_workbook(buffer).active
    assert sheet.cell(1, 2).value == "船批参考" and sheet.cell(2, 2).data_type != "f"
    vehicle_route.delete_custom_column(key, vehicle_db, UserContext(role="admin", name="admin"))
    assert cars[0].custom_values == {key: "=not a formula"}
    payload = {"carCodes": [cars[0].car_code], "rowVersions": {cars[0].car_code: cars[0].row_version}, "fields": {"customValues": {key: "later"}}}
    with pytest.raises(HTTPException) as removed:
        vehicle_route.update_custom_values(payload, vehicle_db, user)
    assert removed.value.status_code == 409


def test_bom_search_material_and_country_columns_share_business_semantics(vehicle_db):
    for code in ("T7000MY0009", "T7000MY0010"):
        _colour_sku(vehicle_db, code)
        for country in ("CH", "SE", "HR"):
            vehicle_db.add(models.CountrySkuFobResolved(baseline_version_id=vehicle_db.info["baseline"], country_code=country,
                material_code=code, payment_term_code="TT", base_fob_eur=10000, uploaded_fob_eur=10000,
                final_fob_eur=10000, is_active=True, fob_source_mode="template_base"))
    vehicle_db.flush()
    for query, expected_codes, expected_countries in [("ch，se，hr", {"T7000MY0009", "T7000MY0010"}, {"CH", "SE", "HR"}),
            ("0009,ch", {"T7000MY0009"}, {"CH"}), ("0009,ch,se", {"T7000MY0009"}, {"CH", "SE"})]:
        rows, countries = order_repo.list_bom_with_fob(vehicle_db, search=query)
        assert {row["materialCode"] for row in rows} == expected_codes and set(countries) == expected_countries


def test_business_search_combines_country_union_with_material_intersection(vehicle_db):
    all_cars = []
    for country in ["CH", "SE", "HR"]:
        _, cars = _vin_fill_pi(vehicle_db, materials=("T7000MY0009", "T7000MY0010"), quantity=1, country=country)
        all_cars.extend(cars)
    for keyword, count in [("ch，se，hr", 6), ("0009", 3), ("0009,ch", 1), ("0009,ch,se", 2), ("0009,0010,ch", 2)]:
        result = vehicle_service.search_vehicle_allocation(vehicle_db, keyword)
        assert result["matched"] == count and len(result["vehicles"]) == count
    assert vehicle_service.search_vehicle_allocation(vehicle_db, "0009,ch,se", allowed_countries={"HR"})["matched"] == 0
    all_cars[0].powertrain, all_cars[1].powertrain = "PHEV", "HEV"; vehicle_db.flush()
    assert vehicle_service.search_vehicle_allocation(vehicle_db, "ch,HEV")["matched"] == 1
    assert vehicle_service.search_vehicle_allocation(vehicle_db, "ch,EV")["matched"] == 0
    assert vehicle_service.search_vehicle_allocation(vehicle_db, "ch,SHS")["matched"] == 1
    all_cars[0].version, all_cars[1].version = "Exclusive FWD", "Exclusive AWD"; vehicle_db.flush()
    assert vehicle_service.search_vehicle_allocation(vehicle_db, "CH Exclusive FWD")["matched"] == 1


def test_vin_fill_cannot_use_a_vin_from_another_pi(vehicle_db):
    pi, vehicles = _vin_fill_pi(vehicle_db)
    other_pi, other = _vin_fill_pi(vehicle_db)
    other[0].vin = "LVTDB21B9RD123456"
    vehicle_db.commit()
    preview = vehicle_service.preview_vehicle_import(vehicle_db, [{"sourceRow": 2, "bom": "BOM-A", "vin": other[0].vin}], pi_code=pi, allow_replacing=True)
    assert pi != other_pi and preview["status"] == "error"
    assert vehicles[0].vin is None
