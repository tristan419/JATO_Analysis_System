"""Regression coverage for multi-sheet shipment plans and plain VIN imports."""

from datetime import date

import openpyxl
import pytest

from app.services.order_genius_vehicle_import_parser import (
    parse_vehicle_allocation_xlsx,
    parse_vehicle_vin_list_xlsx,
)


ETD = date(2026, 12, 1)
ETA = date(2027, 1, 2)


def _plan():
    workbook = openpyxl.Workbook()
    sheet = workbook.active
    sheet.title = "Overview"
    sheet.append(["Order plan"])
    sheet.append(["Ship Name", "ETD", "ETA"])
    sheet.append(["Ocean Blue", ETD, ETA])
    return workbook


def _detail(book, name, vin, etd=ETD, eta=ETA):
    sheet = book.create_sheet(name)
    sheet.append(["NO", "BOM", "VIN", "ETD", "ETA", "Port"])
    sheet.append([1, "SKU-A", vin, etd, eta, "ZEE"])
    return sheet


def test_logistics_tracks_source_and_skips_hidden_or_unrelated_sheets(tmp_path):
    book = _plan()
    book.active.append(["Pacific", ETD, ETA])
    first = _detail(book, "2611 ORDER-2-OCEANBLUE", "vin-1")
    first.append([2, "SKU-B", "vin-2", ETD, ETA])
    first.row_dimensions[3].hidden = True
    book.create_sheet("Notes").append(["not a VIN"])
    _detail(book, "Hidden", "vin-3").sheet_state = "hidden"
    _detail(book, "2611 ORDER-1-Pacific", "vin-4")
    path = tmp_path / "plan.xlsx"
    book.save(path)

    rows = parse_vehicle_allocation_xlsx(path, vin_fill=True)
    assert [(r["sourceRow"], r["sourceSheet"], r["sheetRow"]) for r in rows] == [
        (1, first.title, 2), (2, first.title, 3), (3, "2611 ORDER-1-Pacific", 2),
    ]
    assert rows[1]["sourceHidden"] is True
    assert [r["ship_name"] for r in rows] == ["Ocean Blue", "Ocean Blue", "Pacific"]
    assert all((r["etd"], r["eta"]) == ("2026-12-01", "2027-01-02") for r in rows)
    for row in rows:
        assert not {"logisticsWarning", "pi_code", "country_code", "car_code", "logistics_status", "logistics_no"} & row.keys()
    assert parse_vehicle_vin_list_xlsx(path) == ["VIN-1", "VIN-4"]
    with pytest.raises(ValueError, match="Missing PI"):
        parse_vehicle_allocation_xlsx(path)


@pytest.mark.parametrize("label", ["Logistics No", "Logistics No.", "Logistics Number", "物流号", "物流单号"])
def test_detail_uses_only_explicit_logistics_number_headers(tmp_path, label):
    book = _plan()
    detail = _detail(book, "2611-Ocean Blue", "vin-1")
    detail.append([2, "SKU-A", "vin-2", ETD, ETA])
    for col, name in enumerate([label, "SAL", "商检号", "NO"], 7):
        detail.cell(1, col, name)
        detail.cell(2, col, "00123" if name == label else "NOT-LOGISTICS")
    path = tmp_path / "numbers.xlsx"
    book.save(path)
    first, second = parse_vehicle_allocation_xlsx(path, vin_fill=True)
    assert first["logistics_no"] == "00123" and second["logistics_no"] is None
    assert first["ship_name"] == "Ocean Blue" and first["eta"] == ETA.isoformat()


@pytest.mark.parametrize(("eta", "reason"), [
    ("2027-01-06", "do not match"),
    (date(2026, 1, 4), "precedes"),
    ("01/04/27", "invalid"),
    (None, "Missing"),
])
def test_unconfirmed_dates_never_override_the_plan_or_prevent_vin_import(tmp_path, eta, reason):
    book = _plan()
    _detail(book, "2611-1-Ocean Blue", "vin-1", eta=eta)
    path = tmp_path / "dates.xlsx"
    book.save(path)
    row, = parse_vehicle_allocation_xlsx(path, vin_fill=True)
    assert row["ship_name"] == "Ocean Blue" and row["vin"] == "vin-1"
    assert "etd" not in row and "eta" not in row
    assert reason in row["logisticsWarning"]
    assert "2027-01-02" in row["logisticsWarning"] and str(eta or "—") in row["logisticsWarning"]


def test_ship_suffix_must_be_complete_and_voyage_unique(tmp_path):
    book = _plan()
    book.active.append(["OceanBlue", ETD, date(2027, 1, 8)])
    _detail(book, "2611-1-NOTOCEANBLUE", "vin-1")
    _detail(book, "2611-1-OCEANBLUE", "vin-2")
    path = tmp_path / "ambiguous.xlsx"
    book.save(path)
    unmatched, repeated = parse_vehicle_allocation_xlsx(path, vin_fill=True)
    assert "ship_name" not in unmatched
    assert repeated["ship_name"] == "Ocean Blue"
    for row in (unmatched, repeated):
        assert "unique" in row["logisticsWarning"]
        assert "etd" not in row and "eta" not in row


def test_plain_first_sheet_stays_authoritative_and_unrelated_summary_is_not_a_plan(tmp_path):
    book = openpyxl.Workbook()
    book.active.title = "Overview"
    book.active.append(["BOM", "VIN"])
    book.active.append(["SKU-A", "vin-1"])
    _detail(book, "Another sheet", "vin-2")
    path = tmp_path / "ordinary.xlsx"
    book.save(path)
    assert parse_vehicle_allocation_xlsx(path, vin_fill=True) == [
        {"sourceRow": 2, "bom": "SKU-A", "vin": "vin-1"},
    ]
    book.active.delete_rows(1, 2)
    book.active.append(["Ship Name", "ETD"])
    book.save(path)
    with pytest.raises(ValueError, match="Material Code"):
        parse_vehicle_allocation_xlsx(path, vin_fill=True)
