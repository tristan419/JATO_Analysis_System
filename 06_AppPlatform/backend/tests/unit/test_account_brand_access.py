"""Country × saved-brand permissions, using the existing ordering DB fixture."""
from contextlib import contextmanager
import importlib.util
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID

import openpyxl
import pytest
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient
from sqlalchemy import text

from app.api.routes import auth, order_genius as ordering, order_genius_vehicle_allocation as allocation
from app.core import security
from app.core.security import UserContext, ordering_brands, ordering_countries, require_roles, validate_brand_access
from app.db import models, session as db_session
from app.infra import order_genius_repository as materials
from app.infra import order_genius_vehicle_repository as vehicles
from app.services import auth_service, order_genius_vehicle_service as pi_service
from test_order_genius_vehicle_allocation import vehicle_db, _colour_sku, _vin_fill_pi


def account(db, name="filler", role="order_filler", brands=None, countries=None):
    user = models.User(username=name, password_hash="test", role=role, is_active=True,
                       primary_country_code="CH", secondary_country_codes=countries or [],
                       brands=brands if brands is not None else ["OMODA"])
    db.add(user)
    db.commit()
    return user, UserContext(name=name, role=role)


def mixed_pi(db):
    pi, cars = _vin_fill_pi(db, materials=("OLD-OMODA", "OLD-JAECOO"), quantity=2)
    header = vehicles.get_header_by_code(db, pi)
    lines = vehicles.list_lines_by_pi(db, header.pi_id)
    for line, brand in zip(lines, ("OMODA", "JAECOO")):
        line.brand = brand
        for car in cars:
            if car.pi_line_id == line.pi_line_id:
                car.brand = brand
    db.commit()
    return pi, cars


def test_migration_backfills_only_existing_fillers_and_new_users_stay_empty(vehicle_db, monkeypatch):
    filler, _ = account(vehicle_db, brands=[])
    editor, _ = account(vehicle_db, "editor", "editor", [])
    admin, _ = account(vehicle_db, "admin", "admin", [])
    path = Path(__file__).parents[2] / "alembic/versions/20261009_0055_user_brands.py"
    spec = importlib.util.spec_from_file_location("brand_migration", path)
    migration = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(migration)
    added = []
    def execute(sql):
        sql = sql.replace("auth.users", "users")
        if vehicle_db.bind.dialect.name == "sqlite":
            sql = sql.replace("::jsonb", "")
        vehicle_db.execute(text(sql))
    monkeypatch.setattr(migration, "op", SimpleNamespace(
        add_column=lambda table, column, **kwargs: added.append((table, column.name)), execute=execute,
    ))
    migration.upgrade()
    vehicle_db.commit()
    vehicle_db.expire_all()
    assert filler.brands == ["OMODA", "JAECOO"]
    assert editor.brands == admin.brands == []
    assert filler.primary_country_code == "CH" and filler.role == "order_filler"
    new = models.User(username="new", password_hash="test", role="order_filler", is_active=True)
    vehicle_db.add(new)
    vehicle_db.flush()
    assert new.brands == []
    assert added == [("users", "brands"), ("role_upgrade_requests", "requested_brands")]


@pytest.mark.parametrize("role", ["admin", "developer"])
def test_admin_level_ignores_saved_country_and_brand_assignments(vehicle_db, role):
    _, user = account(vehicle_db, role, role, [])
    assert ordering_brands(vehicle_db, user) is None
    assert ordering_countries(vehicle_db, user) is None
    assert require_roles("editor", "admin")(user) == user


def test_viewer_needs_no_brands_but_cannot_use_order_write_dependency(vehicle_db):
    _, user = account(vehicle_db, "viewer", "viewer", [])
    assert ordering_brands(vehicle_db, user) == set()
    with pytest.raises(HTTPException) as denied:
        require_roles("order_filler", "editor", "admin")(user)
    assert denied.value.status_code == 403


@pytest.mark.parametrize("role", ["viewer", "editor", "order_filler", "admin", "developer"])
def test_country_directory_does_not_expose_payment_terms_to_non_admins(vehicle_db, monkeypatch, role):
    _, user = account(vehicle_db, role, role)
    terms = {"paymentTermCode": "LC60", "paymentMethod": "LC", "lcDays": 60}
    countries = [{"countryCode": code, "countryName": name, **terms}
                 for code, name in [("CH", "Switzerland"), ("SE", "Sweden")]]
    monkeypatch.setattr(materials, "list_ordering_country_options", lambda session: countries)
    directory = ordering.list_account_country_options(vehicle_db, user)["items"]
    assert [(c["countryCode"], c["countryName"]) for c in directory] == [("CH", "Switzerland"), ("SE", "Sweden")]
    if role in {"admin", "developer"}:
        assert directory == countries
    else:
        assert all(c[field] is None for c in directory for field in terms)
    if role in {"editor", "order_filler"}:
        assert ordering.list_countries_with_payment_terms(vehicle_db, user)["items"] == [countries[0]]
        assert countries[0]["lcDays"] == 60


@pytest.mark.parametrize("role", ["order_filler", "editor"])
def test_empty_brands_do_not_mean_all_and_parameters_cannot_expand_scope(vehicle_db, role):
    _, user = account(vehicle_db, role, role, [])
    mixed_pi(vehicle_db)
    rows, total = vehicles.list_vehicles(vehicle_db, brand="OMODA", allowed_countries={"CH"},
                                        allowed_brands=ordering_brands(vehicle_db, user))
    assert rows == [] and total == 0
    headers, count = vehicles.list_headers(vehicle_db, allowed_countries={"CH"}, allowed_brands=set())
    assert headers == [] and count == 0
    with pytest.raises(HTTPException):
        validate_brand_access(vehicle_db, user, "OMODA")


def test_mixed_pi_projection_summary_months_and_export_use_saved_brands(vehicle_db):
    _, user = account(vehicle_db)
    pi, cars = mixed_pi(vehicle_db)
    # A new master with the same code cannot change the brand of the historical order.
    _colour_sku(vehicle_db, "OLD-OMODA", brand="JAECOO")
    vehicle_db.commit()
    detail = allocation.get_pi_order(pi, vehicle_db, user)
    assert len(detail["lines"]) == 1 and detail["vehicleTotal"] == 2
    assert detail["summary"]["totalUnits"] == 2 and detail["canDelete"] is False
    rows, total = vehicles.list_vehicles(vehicle_db, allowed_countries={"CH"}, allowed_brands={"OMODA"}, page_size=1)
    assert len(rows) == 1 and total == 2
    assert vehicles.pi_month_summary(vehicle_db, 2026, allowed_countries={"CH"}, allowed_brands={"OMODA"})["items"][0]["vehicleCount"] == 2
    with pytest.raises(HTTPException) as denied:
        allocation.export_vehicle_allocation({"carCodes": [cars[-1].car_code]}, vehicle_db, user)
    assert denied.value.status_code == 403


def test_mixed_batch_write_and_whole_pi_delete_reject_before_any_write(vehicle_db):
    _, user = account(vehicle_db, "editor", "editor")
    pi, cars = mixed_pi(vehicle_db)
    before = [(car.car_code, car.row_version, car.remark) for car in cars]
    body = {"piCode": pi, "carCodes": [car.car_code for car in cars], "rowVersions": {car.car_code: car.row_version for car in cars},
            "fields": {"remark": "must not save", "freightEur": 100}}
    with pytest.raises(HTTPException) as denied:
        allocation.bulk_update_vehicles(body, vehicle_db, user)
    assert denied.value.status_code == 403
    with pytest.raises(HTTPException):
        allocation.delete_pi_order(pi, vehicle_db, user)
    assert [(car.car_code, car.row_version, car.remark) for car in cars] == before
    assert vehicles.get_header_by_code(vehicle_db, pi) is not None
    stored = vehicle_db.query(models.User).filter_by(username="editor").one()
    stored.brands = ["OMODA", "JAECOO"]
    vehicle_db.commit()
    assert allocation.get_pi_order(pi, vehicle_db, user)["canDelete"] is True
    allocation.delete_pi_order(pi, vehicle_db, user)
    assert vehicles.get_header_by_code(vehicle_db, pi) is None


def test_line_write_checks_actual_vehicle_brand_not_only_line_brand(vehicle_db):
    _, user = account(vehicle_db, "editor", "editor")
    pi, cars = mixed_pi(vehicle_db)
    cars[0].brand = "CHERY"
    vehicle_db.commit()
    detail = pi_service.get_pi_detail(vehicle_db, pi)
    with pytest.raises(HTTPException) as denied:
        allocation._validate_line_countries(vehicle_db, user, detail, cars[0].pi_line_code)
    assert denied.value.status_code == 403


@pytest.mark.parametrize("role", ["viewer", "editor", "order_filler"])
def test_self_country_changes_and_brand_escalation(vehicle_db, role):
    stored, user = account(vehicle_db, role, role)
    with pytest.raises(HTTPException) as denied:
        auth.update_my_profile(auth.UserProfileBody(primaryCountry="SE"), vehicle_db, user)
    assert denied.value.status_code == 403 and stored.primary_country_code == "CH"
    with pytest.raises(HTTPException):
        auth.update_my_profile(auth.UserProfileBody(brands=["CHERY"]), vehicle_db, user)
    assert stored.brands == ["OMODA"]


def test_brand_application_reuses_approval_without_role_upgrade(vehicle_db):
    stored, user = account(vehicle_db, brands=[])
    request = auth.request_role_upgrade(auth.RoleUpgradeRequestBody(requestedBrands=["omoda", "jaecoo"],
                                       reason="Responsible for CH vehicle deliveries"), vehicle_db, user)
    with pytest.raises(HTTPException) as duplicate:
        auth.request_role_upgrade(auth.RoleUpgradeRequestBody(requestedBrands=["OMODA"], reason="again"), vehicle_db, user)
    assert duplicate.value.status_code == 409
    reviewed = auth.review_role_upgrade(UUID(request["requestId"]), auth.ReviewUpgradeBody(status="approved", brands=["JAECOO"]),
                                       vehicle_db, UserContext(name="admin", role="admin"))
    assert reviewed["brands"] == ["JAECOO"] and stored.role == "order_filler"
    assert stored.brands == ["JAECOO"]


def test_bom_brand_is_requestable_but_needs_approval_for_templates(vehicle_db):
    stored, user = account(vehicle_db, brands=[])
    _colour_sku(vehicle_db, "BR-001", brand="NOVA")
    _colour_sku(vehicle_db, "BR-002", brand="NOVA")
    assert auth.list_ordering_brands(vehicle_db, user).count("NOVA") == 1
    with pytest.raises(HTTPException) as unknown:
        auth.request_role_upgrade(auth.RoleUpgradeRequestBody(requestedBrands=["UNKNOWN"], reason="Test"), vehicle_db, user)
    assert unknown.value.status_code == 400
    request = auth.request_role_upgrade(auth.RoleUpgradeRequestBody(requestedBrands=["nova"], reason="New range"), vehicle_db, user)
    with pytest.raises(HTTPException) as denied:
        allocation._management_scope(vehicle_db, user, "CH", ["NOVA"])
    assert denied.value.status_code == 403
    auth.review_role_upgrade(UUID(request["requestId"]), auth.ReviewUpgradeBody(status="approved"),
                             vehicle_db, UserContext(name="admin", role="admin"))
    assert stored.role == "order_filler" and ordering_brands(vehicle_db, user) == {"NOVA"}
    assert allocation._management_scope(vehicle_db, user, "CH", ["nova"]) == ("CH", {"NOVA"})


def test_old_token_uses_current_db_role_active_status_and_scope(vehicle_db, monkeypatch):
    stored, _ = account(vehicle_db, "changed", "admin")
    token = auth_service.session_store.create("changed", "admin")
    @contextmanager
    def context():
        yield vehicle_db
    monkeypatch.setattr(db_session, "get_session_factory", lambda: context)
    stored.role, stored.brands = "order_filler", []
    vehicle_db.commit()
    current = auth_service.session_store.lookup(token)
    assert current.role == "order_filler"
    assert ordering_brands(vehicle_db, UserContext(current.role, current.username)) == set()
    stored.is_active = False
    vehicle_db.commit()
    assert auth_service.session_store.lookup(token) is None


def test_required_auth_does_not_accept_legacy_static_role_tokens(monkeypatch):
    monkeypatch.setattr(security, "AUTH_REQUIRED", True)
    monkeypatch.setattr(security, "TOKEN_ROLE_MAP", {"legacy": "admin"})
    monkeypatch.setattr(security.session_store, "lookup", lambda token: None)
    with pytest.raises(HTTPException) as denied:
        security.get_authenticated_user("legacy", "admin")
    assert denied.value.status_code == 401


def test_material_preview_counts_only_saved_brands_and_rechecks_access(vehicle_db, monkeypatch):
    stored, editor = account(vehicle_db, "editor", "editor")
    _colour_sku(vehicle_db, "ONE")
    _colour_sku(vehicle_db, "TWO", brand="JAECOO")
    rows = [{"material_code": code, "brand": "OMODA"} for code in ("ONE", "TWO", "ONE", "NEW")]
    upload = {"status": "parsed", "parsed": {"rows": rows}}
    monkeypatch.setattr(ordering.upload_svc, "_load_session_meta", lambda _: upload)
    monkeypatch.setattr(ordering.upload_svc, "_save_session_meta", lambda *_: None)

    preview = ordering.preview_material_master_upload("sample", vehicle_db, editor)
    assert (preview["existing_skus"], preview["new_skus"]) == (2, 2)
    stored.brands = []
    vehicle_db.commit()
    with pytest.raises(HTTPException) as denied:
        ordering.preview_material_master_upload("sample", vehicle_db, editor)
    assert denied.value.status_code == 403
    admin = UserContext(role="admin", name="admin")
    preview = ordering.preview_material_master_upload("sample", vehicle_db, admin)
    assert (preview["existing_skus"], preview["new_skus"]) == (3, 1)


def test_editor_shared_colour_scope_is_brand_not_country_and_keeps_pi_prices(vehicle_db):
    _, user = account(vehicle_db, "editor", "editor")
    sku = _colour_sku(vehicle_db, "OLD-OMODA")
    pi, cars = _vin_fill_pi(vehicle_db, materials=(sku.material_code,), quantity=2)
    for car in cars:
        car.brand, car.exterior_color_code, car.country_code = "OMODA", "BX", "SE"
    vehicle_db.commit()
    before = [(car.material_code, car.exterior_color_name, car.bom) for car in cars]
    ordering.set_colour_hex_rule_standard({"brand": "OMODA", "colourCode": "BX", "colourName": "Reviewed white", "colourHex": "#112233"}, vehicle_db, user)
    assert sku.colour_hex == "#112233"
    assert pi_service.get_pi_detail(vehicle_db, pi)["vehicles"][0]["colourHex"] == "#112233"
    assert [(car.material_code, car.exterior_color_name, car.bom) for car in cars] == before
    with pytest.raises(HTTPException):
        ordering.set_colour_hex_rule_standard({"brand": "JAECOO", "colourCode": "BX", "colourName": "White"}, vehicle_db, user)


def test_revoked_brand_cannot_apply_a_previously_valid_colour_preview(vehicle_db):
    stored, user = account(vehicle_db, "editor", "editor")
    sku = _colour_sku(vehicle_db, "OLD-OMODA")
    vehicle_db.commit()
    preview = materials.preview_colour_rule_fills(vehicle_db, allowed_brands={"OMODA"})
    stored.brands = []
    vehicle_db.commit()
    with pytest.raises(HTTPException):
        ordering.apply_colour_rule_fills({"materialCodes": [sku.material_code], "previewFingerprint": preview["fingerprint"]}, vehicle_db, user)
    assert sku.colour_hex is None


def test_colour_reads_do_not_authorize_missing_brand_by_model_name(vehicle_db):
    _, user = account(vehicle_db, "editor", "editor")
    sku = _colour_sku(vehicle_db, "UNKNOWN-BRAND", brand="OMODA")
    sku.brand = ""
    vehicle_db.commit()
    assert ordering.list_colour_hex_rules(vehicle_db, user)["items"] == []
    lookup = ordering.lookup_colour_rule("OMODA", "BX", None, vehicle_db, user)
    assert lookup["source"] == "none" and lookup["colourHex"] is None
    with pytest.raises(HTTPException):
        ordering.get_sku_fob(sku.material_code, "SE", vehicle_db, user)


def test_country_fob_read_rejects_other_country_even_for_assigned_brand(vehicle_db):
    _, user = account(vehicle_db, "editor", "editor")
    sku = _colour_sku(vehicle_db, "ALLOWED-OMODA")
    vehicle_db.commit()
    with pytest.raises(HTTPException) as denied:
        ordering.get_sku_fob(sku.material_code, "SE", vehicle_db, user)
    assert denied.value.status_code == 403


def test_editor_single_fob_write_and_clear_require_assigned_country(vehicle_db):
    _, editor = account(vehicle_db, "editor", "editor", countries=["SI"])
    sku = _colour_sku(vehicle_db, "TESTBX001")
    saved = ordering.patch_sku_fob(sku.material_code, {"countryCode": "si", "baseFobEur": 23000}, vehicle_db, editor)
    assert saved["countryCode"] == "SI" and saved["baseFobEur"] == 23000
    for value in (21000, None):
        with pytest.raises(HTTPException) as denied:
            ordering.patch_sku_fob(sku.material_code, {"country_code": "SE", "baseFobEur": value}, vehicle_db, editor)
        assert denied.value.status_code == 403
    assert vehicle_db.query(models.CountrySkuFobResolved).one().country_code == "SI"


def test_editor_cbu_list_detail_and_save_stay_within_country_and_brand(vehicle_db):
    stored, editor = account(vehicle_db, "editor", "editor")
    _colour_sku(vehicle_db, "TESTBX001")
    _colour_sku(vehicle_db, "OTHERBX002", bom_template="OTHER**002", brand="JAECOO")
    vehicle_db.commit()

    def rows(country="CH", brand=None):
        return ordering.list_country_material_finance(
            country, brand, None, None, None, None, vehicle_db, editor,
        )["items"]

    assert [row["materialCode"] for row in rows()] == ["TEST**001"]
    assert rows(brand="JAECOO") == []
    for operation in (
        lambda: rows(country="SE"),
        lambda: ordering.get_material_sku_country_finance("TEST**001", "SE", vehicle_db, editor),
        lambda: ordering.patch_material_sku_country_finance("TESTBX001", {"countryCode": "SE", "fobEur": 1}, vehicle_db, editor),
    ):
        with pytest.raises(HTTPException) as denied:
            operation()
        assert denied.value.status_code == 403
    for code in ("OTHER**002", "OTHERBX002"):
        with pytest.raises(HTTPException) as hidden:
            ordering.get_material_sku_country_finance(code, "CH", vehicle_db, editor)
        assert hidden.value.status_code == 404
        with pytest.raises(HTTPException) as denied:
            ordering.patch_material_sku_country_finance(code, {"countryCode": "CH", "fobEur": 1}, vehicle_db, editor)
        assert denied.value.status_code == 404
    assert vehicle_db.query(models.CountryMaterialFinance).count() == 0
    assert vehicle_db.query(models.CountrySkuFobResolved).count() == 0

    saved = ordering.patch_material_sku_country_finance("TEST**001", {"countryCode": "CH", "costEur": 19000}, vehicle_db, editor)
    assert saved["costEur"] == 19000
    assert ordering.get_material_sku_country_finance("TESTBX001", "CH", vehicle_db, editor)["costEur"] == 19000
    stored.brands = []
    vehicle_db.commit()
    assert rows() == []


def test_cbu_options_and_preview_share_template_scope_without_writes(vehicle_db):
    _, editor = account(vehicle_db, "editor", "editor")
    _colour_sku(vehicle_db, "TESTBX001")
    _colour_sku(vehicle_db, "ALTWH002", bom_template="ALT**002", model_name="Second", version="Base")
    _colour_sku(vehicle_db, "OTHERBX003", bom_template="OTHER**003", brand="JAECOO")
    _colour_sku(vehicle_db, "MIXBX004", bom_template="MIX**004")
    _colour_sku(vehicle_db, "MIXWH004", bom_template="MIX**004", brand="JAECOO")
    vehicle_db.commit()
    options = ordering.get_country_material_finance_options(
        "ch", "OMODA", "Test model", None, None, vehicle_db, editor,
    )
    assert options["brands"] == ["OMODA"] and options["models"] == ["Second", "Test model"]
    assert options["versions"] == ["Premium"] and options["materialCodes"] == ["TEST**001"]
    data = "Material Code\tCost\nTEST**001\t100\nOTHER**003\t200\nMIX**004\t300\nUNKNOWN**005\t400"
    preview = ordering.preview_country_material_finance_import("ch", None, data, vehicle_db, editor)
    first, *hidden = preview["rows"]
    assert first["update"]["costEur"] == 100 and first["update"]["countryCode"] == "CH"
    assert all(row["error"] and row["update"] is None for row in hidden)
    for table in (models.CountryMaterialFinance, models.CountryMaterialFinanceHistory, models.CountrySkuFobResolved):
        assert vehicle_db.query(table).count() == 0
    for operation in (
        lambda: ordering.get_country_material_finance_options("SE", None, None, None, None, vehicle_db, editor),
        lambda: ordering.list_country_material_finance_history("SE", "TEST**001", 80, vehicle_db, editor),
        lambda: ordering.preview_country_material_finance_import("SE", None, data, vehicle_db, editor),
    ):
        with pytest.raises(HTTPException) as denied:
            operation()
        assert denied.value.status_code == 403
    for code in ("OTHER**003", "MIX**004"):
        with pytest.raises(HTTPException) as hidden:
            ordering.list_country_material_finance_history("CH", code, 80, vehicle_db, editor)
        assert hidden.value.status_code == 404


def test_cbu_template_selection_is_not_cut_off_by_the_first_thousand_skus(vehicle_db):
    _, editor = account(vehicle_db, "editor", "editor")
    for index in range(1000):
        _colour_sku(vehicle_db, f"A{index:04}", bom_template="EARLY**001")
    _colour_sku(vehicle_db, "ZZZBX002", bom_template="ZZZ**002", model_name="Late model")
    vehicle_db.commit()
    options = ordering.get_country_material_finance_options("CH", None, None, None, None, vehicle_db, editor)
    assert options["materialCodes"] == ["EARLY**001", "ZZZ**002"]
    assert ordering.list_country_material_finance_history("CH", "ZZZ**002", 80, vehicle_db, editor)["items"] == []
    data = "Material Code\tCost\nZZZ**002\t200"
    row = ordering.preview_country_material_finance_import("CH", None, data, vehicle_db, editor)["rows"][0]
    assert row["error"] == "" and row["update"]["costEur"] == 200


def test_cbu_history_records_only_real_changes_in_the_save_transaction(vehicle_db):
    _, editor = account(vehicle_db, "editor", "editor", countries=["SE"])
    _colour_sku(vehicle_db, "TESTBX001")
    vehicle_db.commit()

    def save(country, cost):
        return ordering.patch_material_sku_country_finance(
            "TEST**001", {"countryCode": country, "costEur": cost, "sourceMode": "uploaded"}, vehicle_db, editor,
        )

    def history(limit=80):
        return ordering.list_country_material_finance_history("ch", "TEST**001", limit, vehicle_db, editor)["items"]

    assert history() == []
    saved = save("CH", 100.45)
    save("CH", 100.451)
    save("CH", None)
    save("SE", 250)
    recent, initial = history()
    assert initial["financeId"] == saved["financeId"] and initial["oldValues"] is None
    assert initial["newValues"]["costEur"] == 100.45
    assert recent["changedFields"] == ["costEur"] and recent["oldValues"]["costEur"] == 100.45
    assert recent["newValues"]["costEur"] is None and recent["sourceMode"] == "uploaded"
    assert recent["changedBy"] == editor.name and history(1) == [recent]
    materials.upsert_country_material_finance(vehicle_db, "CH", "TEST**001", {"cost_eur": 99})
    vehicle_db.flush()
    assert len(history()) == 3
    vehicle_db.rollback()
    assert history() == [recent, initial]
    ordering.patch_material_sku_country_finance("TESTBX001", {"countryCode": "CH", "memo": "SKU"}, vehicle_db, editor)
    sku_history = ordering.list_country_material_finance_history("CH", "testbx001", 80, vehicle_db, editor)["items"]
    assert sku_history[0]["newValues"]["memo"] == "SKU" and history() == [recent, initial]


def test_cbu_http_routes_require_editor_and_accept_form_uploads(monkeypatch):
    app = FastAPI()
    app.include_router(ordering.router)
    app.dependency_overrides[db_session.get_db_session] = lambda: None
    app.dependency_overrides[security.get_current_user] = lambda: UserContext(role="order_filler", name="filler")
    client = TestClient(app)
    path = "/order-genius/country-material-finance"
    assert client.get(f"{path}/options?country=CH").status_code == 403
    assert client.get(f"{path}/history?country=CH&material_code=TEST**001").status_code == 403
    assert client.post(f"{path}/import-preview", data={"country": "CH", "text": "x"}).status_code == 403
    app.dependency_overrides[security.get_current_user] = lambda: UserContext(role="admin", name="admin")
    monkeypatch.setattr(materials, "list_country_material_finance", lambda *a, **kw: [{"materialCode": "TEST**001"}])
    preview = f"{path}/import-preview"
    response = client.post(preview, data={"country": "CH"}, files={
        "file": ("cbu.csv", b'Material Code,Cost\nTEST**001,"1,250"', "text/csv"),
    })
    assert response.status_code == 200 and response.json()["rows"][0]["update"]["costEur"] == 1250
    book = openpyxl.Workbook()
    book.active.append(["Material Code", "Margin %"])
    book.active.append(["TEST**001", 0.125])
    content = BytesIO()
    book.save(content)
    result = client.post(preview, data={"country": "CH"}, files={"file": ("test.xlsx", content.getvalue())})
    assert result.json()["rows"][0]["update"]["vehicleMarginRate"] == 0.125
    book.active.cell(row=10001, column=65, value="outside")
    content = BytesIO()
    book.save(content)
    result = client.post(preview, data={"country": "CH"}, files={"file": ("large.xlsx", content.getvalue())})
    assert result.json()["rows"] == [] and "10,000 rows" in result.json()["warnings"][0]
    assert client.post(preview, data={"country": "CH"}).status_code == 400
    assert client.post(preview, data={"country": "CH"}, files={"file": ("bad.xlsx", b"bad")}).status_code == 400
    assert client.get(f"{path}/history?country=CH&material_code=TEST**001&limit=0").status_code == 422
    assert client.get(f"{path}/history?country=CH&material_code=%20").status_code == 400
    monkeypatch.setattr(ordering.finance_import, "_parse_country_material_finance_image_with_gemini",
                        lambda *a, **kw: pytest.fail("Finance uploads must stay local"))
    result = client.post(preview, data={"country": "CH"}, files={"file": ("bad.png", b"bad", "image/png")})
    assert result.status_code == 200 and result.json()["warnings"][0].startswith("Local OCR")


def test_editor_cbu_mixed_brand_template_rejected_before_finance_or_fob_write(vehicle_db):
    _, editor = account(vehicle_db, "editor", "editor")
    _colour_sku(vehicle_db, "TESTBX001")
    _colour_sku(vehicle_db, "TESTZZ001", brand="JAECOO")
    vehicle_db.commit()
    assert ordering.list_country_material_finance("CH", "OMODA", None, None, None, None, vehicle_db, editor)["items"] == []
    with pytest.raises(HTTPException) as hidden:
        ordering.get_material_sku_country_finance("TESTBX001", "CH", vehicle_db, editor)
    assert hidden.value.status_code == 404
    with pytest.raises(HTTPException) as denied:
        ordering.patch_material_sku_country_finance("TEST**001", {"countryCode": "CH", "fobEur": 1}, vehicle_db, editor)
    assert denied.value.status_code == 404
    assert vehicle_db.query(models.CountryMaterialFinance).count() == 0
    assert vehicle_db.query(models.CountrySkuFobResolved).count() == 0
    admin = UserContext(role="admin", name="admin")
    assert ordering.get_material_sku_country_finance("TEST**001", "SE", vehicle_db, admin)["sourcePayload"]["skuCount"] == 2


def test_editor_surcharge_reprice_uses_stored_brand_not_name_guess(vehicle_db):
    known = _colour_sku(vehicle_db, "ALLOWED-OMODA")
    unknown = _colour_sku(vehicle_db, "UNKNOWN-OMODA")
    unknown.brand = ""
    vehicle_db.commit()
    result = materials.reprice_brand_colour_surcharge_fobs(vehicle_db, "OMODA", "single",
              allowed_brands={"OMODA"}, allowed_countries={"CH"})
    assert result["skus"] == 1
    known.colour_tier = unknown.colour_tier = "special"
    vehicle_db.flush()
    result = materials.reprice_special_colour_surcharge_fobs(vehicle_db, "OMODA", "BX",
              allowed_brands={"OMODA"}, allowed_countries={"CH"})
    assert result["skus"] == 1
