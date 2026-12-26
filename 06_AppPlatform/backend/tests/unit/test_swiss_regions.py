from io import BytesIO
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from fastapi import FastAPI, HTTPException, UploadFile
from openpyxl import Workbook
from fastapi.testclient import TestClient

from app.api.routes import market_scan, msrp_monthly_update
from app.core.security import UserContext, get_authenticated_user
from app.db.session import get_db_session
from app.services import swiss_regions as swiss


COLUMNS = ["Countries", "Region level 1", "Vehicle/Volumes type", "2026 Nov", "2026", "YTD 2026 (Nov)"]
CARS, LCV = swiss.VEHICLES


def test_regional_spikes_compare_same_versions_across_complete_canton_windows(tmp_path, monkeypatch):
    dates = ["2026-08", "2026-09", "2026-10", "2026-11"]
    monkeypatch.setattr(swiss, "ROOT", tmp_path)
    monkeypatch.setattr(swiss, "_published", lambda: {"sources": {"a": dates[:2], "b": dates[2:]}})
    swiss._aggregate(iter([
        [*COLUMNS[:3], "Make", "Model", "Version name", "动总规整", "细分市场（按车长）",
         "2026 Aug", "2026 Sep", "2026 Oct", "2026 Nov"],
        ["Switzerland", "Berne", CARS, "A", "X", "Plus", "BEV", "SUV", 10, 10, 10, 15],
        ["Switzerland", "Vaud", CARS, "A", "X", "Plus", "BEV", "SUV", 0, 0, 0, 6],
        ["Switzerland", "Berne", CARS, "B", "Y", "Plus", "BEV", "SUV", 10, 10, 10, 14],
        ["Switzerland", "Jura", CARS, "A", "X", "Plus", "BEV", "SUV", 0, None, 0, 60],
        ["Switzerland", "?", CARS, "A", "X", "Plus", "BEV", "SUV", 1, 1, 1, 80],
        ["Switzerland", "Berne", LCV, "A", "X", "Plus", "BEV", "SUV", 0, 0, 0, 70],
    ]), tmp_path / "a.parquet")
    (tmp_path / "b.parquet").write_bytes((tmp_path / "a.parquet").read_bytes())
    query = {"spike_period": dates[-1], "spike_vehicle": "bev"}
    assert swiss.read_swiss_regions(spike_group="version", **query)["spikes"] == [
        {"label": "A · X · Plus", "cantons": [
            {"code": "VD", "now": 6, "avg": 0}, {"code": "BE", "now": 15, "avg": 10}]}]
    assert swiss.read_swiss_regions({"make": ["B"]}, **query) == {"spikes": []}
    assert swiss.read_swiss_regions({"model": ["X"]}, **query)["spikes"][0]["label"] == "SUV"
    assert swiss.read_swiss_regions(spike_period=dates[-2]) == {"spikes": None}


def test_months_do_not_include_annual_ytd_or_empty_periods():
    months = swiss._aggregate(iter([
        [*COLUMNS, "2026 Oct", "2026 Dec"],
        ["Switzerland", "Zuerich", CARS, 7, 100, 40, 1, ""],
        ["Switzerland", "Zuerich", CARS, 4, 100, 40, 2, ""],
        ["Switzerland", "Berne", LCV, 5, 100, 40, 0, ""],
        ["Switzerland", "Furstentum Liechtenstein", CARS, 3, 100, 40, "", ""],
        ["Switzerland", "?", CARS, 2, 100, 40, "", ""],
    ]))
    assert months == {
        "2026-11": {"cars": {"ZH": 11, "FL": 3, "unknown": 2}, "lcv": {"BE": 5}},
        "2026-10": {"cars": {"ZH": 3}, "lcv": {"BE": 0}},
    }


def test_bev_uses_passenger_powertrain_not_electric_fuel_or_lcv():
    months = swiss._aggregate(iter([
        [*COLUMNS[:4], "Fuel type", "Powertrain type", "动总规整", "2026 Oct"],
        ["Switzerland", "Jura", CARS, 6, "electric", "BEV", "BEV", None],
        ["Switzerland", "Jura", CARS, 2, "electric", "BEV", " bev ", 0],
        ["Switzerland", "Jura", CARS, 4, "electric", "BEV", "PHEV", 3],
        ["Switzerland", "Jura", LCV, 9, "electric", "BEV", "BEV", 4],
        ["Switzerland", "Berne", CARS, 3, "electric", "PHEV", "PHEV", 1],
    ]))
    assert months["2026-11"] == {"cars": {"JU": 12, "BE": 3}, "lcv": {"JU": 9}, "bev": {"JU": 8}}
    assert months["2026-10"]["bev"] == {"JU": 0}


def test_bev_accepts_raw_powertrain_only_when_present():
    row = ["Switzerland", "Jura", CARS, 3]
    raw = swiss._aggregate(iter([[*COLUMNS[:4], "Powertrain type"], [*row, "BEV"]]))
    assert raw["2026-11"]["bev"] == {"JU": 3}
    fuel_only = swiss._aggregate(iter([[*COLUMNS[:4], "Fuel type"], [*row, "electric"]]))
    assert fuel_only["2026-11"] == {"cars": {"JU": 3}}


@pytest.mark.parametrize("row", [
    ["France", "Zuerich", CARS, 1], ["Switzerland", "Total", CARS, 2],
    ["Switzerland", "Berne", "Total", 2], ["Switzerland", "Berne", CARS, -1],
    ["Switzerland", "Berne", CARS, 1.5], ["Switzerland", "Berne", CARS, ""],
])
def test_invalid_rows_fail_closed(row):
    with pytest.raises(HTTPException, match="422"):
        swiss._aggregate(iter([COLUMNS, row]))


def test_invalid_file_or_duplicate_month_is_not_accepted():
    with pytest.raises(HTTPException, match="422"):
        swiss.digest_swiss_regions(BytesIO(b"not an excel file"))
    with pytest.raises(HTTPException, match="Duplicate"):
        swiss._aggregate(iter([[*COLUMNS, "2026 NOV"]]))


def test_filter_details_follow_month_replacement_and_never_mix_with_unfiltered_totals(tmp_path, monkeypatch):
    monkeypatch.setattr(swiss, "ROOT", tmp_path)

    def publish(periods, rows):
        book = Workbook()
        sheet = book.active
        sheet.title = "Data Export"
        sheet.append([*COLUMNS[:3], "Make", "Model", "动总规整", *periods])
        for row in rows:
            sheet.append(["Switzerland", *row])
        buf = BytesIO()
        book.save(buf)
        file = UploadFile(buf, filename="test.xlsx", size=buf.tell())
        buf.seek(0)
        preview = swiss.preview_swiss_regions(file, "tester")
        assert "sources" not in swiss.publish_swiss_regions(preview["id"], "tester")

    rows = [
        ["Zuerich", CARS, "A", "X", "BEV", 7, 0],
        ["Berne", CARS, "A", "X", "PHEV", 0, 3],
        ["Berne", CARS, "B", "Y", "MHEV", 8, 2],
        ["Zuerich", LCV, "A", "Z", "BEV", 4, None],
    ]
    publish(["2026 Oct", "2026 Nov"], rows)
    selection = {"make": ["A"], "powertrain": ["BEV", "PHEV"]}
    data = swiss.read_swiss_regions(selection)
    assert data["months"]["2026-10"] == {"cars": {"ZH": 7, "BE": 0}, "bev": {"ZH": 7}, "lcv": {"ZH": 4}}
    assert data["options"]["model"] == ["X", "Z"]
    assert "lcv" not in data["months"]["2026-11"]
    makes = swiss.read_swiss_regions({"make": ["A", "B"]}, by_make=True)["byMake"]
    assert makes["A"] == data["months"]
    assert makes["B"]["2026-10"] == {"cars": {"BE": 8}}
    assert "B" not in swiss.read_swiss_regions({"make": ["A", "B"], "model": ["X"]}, by_make=True)["byMake"]
    publish(["2026 Nov"], [["Berne", CARS, "B", "Y", "ICE", 6]])
    new = swiss.read_swiss_regions(selection)
    assert new["months"]["2026-11"] == {}
    assert new["months"]["2026-10"] == data["months"]["2026-10"]
    updated = swiss.read_swiss_regions({"make": ["A", "B"]}, by_make=True)["byMake"]
    assert "2026-11" not in updated["A"]
    assert updated["B"]["2026-11"] == {"cars": {"BE": 6}}
    assert swiss.read_swiss_regions({"origin": ["EU"]})["unavailable"] == ["2026-10", "2026-11"]


def test_deck_scope_crosses_volume_types_and_market_excludes_product_filters(tmp_path, monkeypatch):
    monkeypatch.setattr(swiss, "ROOT", tmp_path)
    period = "2026-11"
    columns = [*COLUMNS[:4], "Make", "Model", "车型类别", "动总规整"]
    rows = [[CARS, 10, "A", "X", "Car", "BEV"], [LCV, 6, "A", "X", " Pickup ", "BEV"],
            [CARS, 20, "B", "Y", "SUV", "BEV"], [CARS, 9, "A", "X", "Van", "BEV"],
            [CARS, 12, "B", "Y", "MPV", "ICE"]]
    months = swiss._aggregate(iter([columns, *[["Switzerland", "Zuerich", *r] for r in rows]]),
                              tmp_path / "batch.parquet")
    monkeypatch.setattr(swiss, "_published", lambda: {"months": months, "sources": {"batch": [period]}})
    assert months[period]["deck"] == {"ZH": 48}
    focus = {"make": ["A"], "model": ["X"]}
    assert swiss.read_swiss_regions(focus, by_make=True)["market"] == months
    result = swiss.read_swiss_regions({**focus, "powertrain": ["BEV"]}, by_make=True)
    assert result["market"][period]["deck"] == {"ZH": 36}
    assert result["byMake"]["A"][period]["deck"] == {"ZH": 16}
    assert result["byMake"]["A"][period]["bev"] == {"ZH": 19}
    assert swiss.read_swiss_regions(focus)["months"][period]["deck"] == {"ZH": 16}


def test_canton_mix_keeps_month_vehicle_and_filter_scope(tmp_path, monkeypatch):
    monkeypatch.setattr(swiss, "ROOT", tmp_path)
    columns = [*COLUMNS[:4], "Make", "动总规整", "细分市场（按车长）", "车型类别", "2026 Oct"]
    rows = [
        ["Zuerich", CARS, 10, "A", "BEV", "SUV C", "SUV", 0],
        ["Zuerich", CARS, 5, "A", "PHEV", "SUV C", "SUV", 3],
        ["Zuerich", CARS, 7, "A", "BEV", None, "Car", None],
        ["Zuerich", CARS, 20, "B", "ICE", "Car A", "Car", 2],
        ["Zuerich", LCV, 8, "A", "BEV", "Pickup", "Pickup", 1],
        ["Berne", CARS, 900, "A", "BEV", "SUV C", "SUV", 400],
    ]
    months = swiss._aggregate(iter([columns, *[["Switzerland", *row] for row in rows]]), tmp_path / "mix.parquet")
    monkeypatch.setattr(swiss, "_published", lambda: {"months": months, "sources": {"mix": list(months)}})
    mix = swiss.read_swiss_regions({"make": ["A"]}, mix_canton="ZH")["mix"]
    assert mix["powertrain"]["2026-11"] == {
        "cars": {"BEV": 17, "PHEV": 5}, "bev": {"BEV": 17}, "lcv": {"BEV": 8},
        "deck": {"BEV": 25, "PHEV": 5},
    }
    assert mix["segment"]["2026-11"]["cars"] == {"SUV C": 15, "Unclassified": 7}
    assert mix["powertrain"]["2026-10"]["cars"] == {"BEV": 0, "PHEV": 3}
    assert mix["segment"]["2026-10"]["cars"] == {"SUV C": 3}
    assert swiss.read_swiss_regions(mix_canton="ZH")["mix"]["powertrain"]["2026-11"]["cars"]["ICE"] == 20
    assert swiss.read_swiss_regions({"origin": ["EU"]}, mix_canton="ZH")["mix"]["segment"] == {}
    for code in ("FL", "unknown", "", "NA"):
        with pytest.raises(HTTPException, match="422"):
            swiss.read_swiss_regions(mix_canton=code)


def test_model_shares_keep_all_competitors_and_split_powertrains_without_double_counting(tmp_path, monkeypatch):
    monkeypatch.setattr(swiss, "ROOT", tmp_path)
    period = "2026-11"
    columns = [*COLUMNS[:4], "Make", "Model", "动总规整", "细分市场（按车长）"]
    rows = [
        ["Zuerich", CARS, 10, "A", "X", "BEV", "SUV C"],
        ["Zuerich", CARS, 5, "A", "X", "PHEV", "SUV C"],
        ["Zuerich", CARS, 10, "B", "X", "BEV", "SUV C"],
        ["Zuerich", CARS, 25, "B", "Other", "PHEV", "SUV C"],
        ["Zuerich", CARS, 50, "C", "Z", "BEV", "SUV A"],
        ["Zuerich", LCV, 1000, "A", "X", "BEV", "SUV C"],
        ["Furstentum Liechtenstein", CARS, 1000, "A", "X", "BEV", "SUV C"],
        ["?", CARS, 1000, "A", "X", "BEV", "SUV C"],
    ]
    rows.extend([region, CARS, 1, "A", "X", "BEV", "SUV C"]
                for region, code in swiss.REGIONS.items() if code not in ("FL", "unknown", "ZH"))
    months = swiss._aggregate(iter([columns, *[["Switzerland", *row] for row in rows]]), tmp_path / "batch.parquet")
    monkeypatch.setattr(swiss, "_published", lambda: {"months": months, "sources": {"batch": [period]}})
    selected = {"make": ["A"], "model": ["X"]}
    mix = swiss.read_swiss_regions({"powertrain": ["BEV"]}, mix_canton="ZH", mix_models=True)["mix"]
    assert mix["model"][period]["cars"] == {"A · X": 10, "B · X": 10, "C · Z": 50}
    mix = swiss.read_swiss_regions({"make": ["A"], "segment": ["SUV C"]},
                                  mix_canton="ZH", mix_models=True)["mix"]
    assert mix["model"][period]["cars"] == {"A · X": 15}
    with pytest.raises(HTTPException, match="422"):
        swiss.read_swiss_regions({}, mix_canton="ZH", mix_models=True)
    result = swiss.read_swiss_regions(selected, share_period=period, share_canton="ZH")
    assert result["market"] == 100
    model, = result["shares"]
    assert model["units"] == 15
    segment, = model["segments"]
    assert (segment["units"], segment["market"]) == (15, 50)
    assert {p["name"]: (p["units"], p["market"]) for p in segment["powertrains"]} == {
        "BEV": (10, 20), "PHEV": (5, 30)}
    ch = swiss.read_swiss_regions({**selected, "powertrain": ["BEV"]}, share_period=period)
    assert ch["market"] == 125 and ch["shares"][0]["units"] == 35
    assert ch["shares"][0]["segments"][0]["market"] == 75
    assert swiss.read_swiss_regions({"model": ["Other"]}, share_period=period)["shares"][0]["units"] is None
    assert swiss.read_swiss_regions(selected, share_period="2026-09") == {"shares": None}
    with pytest.raises(HTTPException, match="422"):
        swiss.read_swiss_regions(selected, share_period=period, share_canton="FL")


def test_model_shares_rolling_year_uses_published_columns_and_complete_canton_months(tmp_path, monkeypatch):
    monkeypatch.setattr(swiss, "ROOT", tmp_path)
    keys = ["Make", "Model", "动总规整", "细分市场（按车长）"]
    labels = ["2025 Dec", *("2026 " + m for m in "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov".split())]
    months = swiss._aggregate(iter([
        [*COLUMNS[:3], *keys, *labels],
        ["Switzerland", "Zuerich", CARS, "A", "X", "BEV", "SUV C", *([1] * 11), 999],
        ["Switzerland", "Zuerich", CARS, "B", "Y", "BEV", "SUV C", *([3] * 11), 999],
        ["Switzerland", "Zuerich", CARS, "C", "Z", "ICE", "SUV A", *([6] * 11), 999],
        ["Switzerland", "Berne", CARS, "A", "X", "BEV", "SUV C", *([1] * 11), 999],
    ]), tmp_path / "original.parquet")
    months.update(swiss._aggregate(iter([
        [*COLUMNS[:3], *keys, "2026 Nov"],
        ["Switzerland", "Zuerich", CARS, "A", "X", "BEV", "SUV C", 0],
        ["Switzerland", "Zuerich", CARS, "B", "Y", "BEV", "SUV C", 6],
        ["Switzerland", "Zuerich", CARS, "C", "Z", "ICE", "SUV A", 10],
        ["Switzerland", "Berne", CARS, "B", "Y", "BEV", "SUV C", 1],
    ]), tmp_path / "updated.parquet"))
    sources = {"original": sorted(months)[:-1], "updated": ["2026-11"]}
    monkeypatch.setattr(swiss, "_published", lambda: {"months": months, "sources": sources})
    window = {"share_start": "2025-12", "share_period": "2026-11", "share_canton": "ZH"}
    selected = {"make": ["A"], "model": ["X"]}
    result = swiss.read_swiss_regions(selected, **window)
    model, = result["shares"]
    assert (model["units"], result["market"]) == (11, 126)
    segment, = model["segments"]
    assert (segment["units"], segment["market"]) == (11, 50)
    assert segment["powertrains"] == [{"name": "BEV", "units": 11, "market": 50}]
    # No matching rows in one source is not equivalent to a recorded zero.
    berne = swiss.read_swiss_regions(selected, **{**window, "share_canton": "BE"})
    assert berne["market"] == 12 and berne["shares"][0]["units"] is None
    sources["original"].remove("2026-05")
    assert swiss.read_swiss_regions(selected, **window) == {"shares": None}
    with pytest.raises(HTTPException, match="422"):
        swiss.read_swiss_regions(selected, share_start="2026-12", share_period="2026-11")


def test_candidate_swiss_sandbox_does_not_unlock_national_updates(tmp_path, monkeypatch):
    sandbox = tmp_path / "candidate" / "swiss_regions"
    monkeypatch.setattr(swiss, "CANDIDATE_ROOT", sandbox)
    monkeypatch.setattr(swiss, "ROOT", sandbox)
    monkeypatch.setenv("APP_RELEASE_ROLE", "candidate")
    monkeypatch.setenv("APP_JATO_MONTHLY_ENABLED", "false")
    monkeypatch.setenv("APP_RELEASE_SLOT", "8000")
    app = FastAPI()
    app.include_router(msrp_monthly_update.swiss_router)
    app.include_router(msrp_monthly_update.router)
    user = UserContext("admin", "tester")
    app.dependency_overrides[get_authenticated_user] = lambda: user
    client = TestClient(app)
    files = {"file": ("regions.xlsx", b"synthetic")}
    preview = "/msrp/swiss-regions/preview"
    assert client.post(preview, files=files).status_code == 423
    monkeypatch.setenv("APP_RELEASE_SLOT", "8001")
    assert client.post("/msrp/monthly-update-jobs", files=files).status_code == 423
    user = UserContext("editor", "tester")
    assert client.post(preview, files=files).status_code == 403
    user = UserContext("admin", "tester")
    months = {"2026-11": {"cars": {"ZH": 5}}}
    monkeypatch.setattr(swiss, "digest_swiss_regions", lambda _, detail: months)
    batch = client.post(preview, files=files).json()
    assert swiss.read_swiss_regions()["months"] == {}
    result = client.post("/msrp/swiss-regions/publish", data={"preview_id": batch["id"]})
    assert result.json()["months"] == months
    assert (sandbox / "registrations.json").is_file()
    monkeypatch.setattr(swiss, "ROOT", tmp_path / "active")
    assert swiss.read_swiss_regions()["months"] == {}
    assert client.post(preview, files=files).status_code == 423


def test_planning_is_private_idempotent_and_separate_from_registrations(tmp_path, monkeypatch):
    monkeypatch.setattr(swiss, "ROOT", tmp_path)
    monkeypatch.setattr(swiss, "CANDIDATE_ROOT", tmp_path)
    monkeypatch.setenv("APP_RELEASE_ROLE", "candidate")
    monkeypatch.setenv("APP_RELEASE_SLOT", "8001")
    app = FastAPI()
    app.include_router(market_scan.router)
    app.include_router(msrp_monthly_update.swiss_router)
    client = TestClient(app)
    write, read = "/msrp/swiss-regions/planned-dealers", "/market-scan/swiss-regions"
    site = dict(name="A", address="Test 1, Zürich", lat=47.37, lon=8.54, plannedMonth="2027-02")
    assert client.post(write, json=[site]).status_code == 401
    user = UserContext("admin", "tester")
    db = Mock()
    account = SimpleNamespace(primary_country_code="CH", secondary_country_codes=[])
    db.query.return_value.filter.return_value.first.return_value = account
    app.dependency_overrides[get_db_session] = lambda: db
    app.dependency_overrides[get_authenticated_user] = lambda: user
    for bad in ([], [site, dict(site, address="TEST 1 Zürich")], [dict(site, lat=8)], [dict(site, phone="no")]):
        assert client.post(write, json=bad).status_code == 422
    assert client.post(write, json=[site]).json() == {"added": 1, "updated": 0, "total": 1}
    assert client.post(write, json=[site]).json() == {"added": 0, "updated": 0, "total": 1}
    assert client.post(write, json=[dict(site, name="B")]).json()["updated"] == 1
    assert client.post(write, json=[dict(site, address="Test 2")]).json()["total"] == 2
    assert not (tmp_path / "registrations.json").exists()
    user = UserContext("viewer", "tester")
    assert client.get(read).json() == {"months": {}}
    user = UserContext("editor", "tester")
    assert client.post(write, json=[site]).status_code == 403
    assert client.get(read).json()["plannedDealers"][0]["name"] == "B"
    assert client.post(read + "/query?mix_canton=ZH", json={}).json() == {"mix": {"powertrain": {}, "segment": {}}}
    account.primary_country_code = "DE"
    assert client.get(read).status_code == 403
    assert client.post(read + "/query?mix_canton=ZH", json={}).status_code == 403


def test_map_notes_are_private_to_authenticated_ch_editors(tmp_path, monkeypatch):
    monkeypatch.setattr(swiss, "ROOT", tmp_path / "swiss_regions")
    monkeypatch.setenv("APP_JATO_MONTHLY_ENABLED", "true")
    db = Mock()
    account = SimpleNamespace(primary_country_code="DE", secondary_country_codes=[])
    db.query.return_value.filter.return_value.first.return_value = account
    app = FastAPI()
    app.include_router(market_scan.router)
    app.dependency_overrides[get_db_session] = lambda: db
    client = TestClient(app)
    read = "/market-scan/swiss-regions"
    path = read + "/notes"
    draft = {"lat": 47.37, "lon": 8.54, "text": "  考察展厅  "}
    assert client.post(path, json=draft).status_code == 401
    user = UserContext("editor", "alice")
    app.dependency_overrides[get_authenticated_user] = lambda: user
    assert client.post(path, json=draft).status_code == 403
    account.secondary_country_codes = ["CH"]
    for invalid in [{"text": " "}, {"text": "a" * 501}, {"lon": 90}, {"owner": "bob"}]:
        assert client.post(path, json={**draft, **invalid}).status_code == 422
    [note] = client.post(path, json=draft).json()
    assert note["text"] == "考察展厅"
    assert set(note) == {"id", "text", "lat", "lon"}
    view = dict(text="Launch route", lines=[[dict(lat=47, lon=7.1), dict(lat=47, lon=7.2)]],
                layers={"planned": True, "charging": True}, analysis="charging", mode="heat",
                gridMetres=20000, gridNumbers=False, selected="ZH", filters={"make": ["BYD"]},
                matchedOnly=False, sharedOnly=False, term="", planSearch="", vehicle="cars",
                start="2026-01", period="2026-11")
    for invalid in [{"lines": [[dict(lat=47, lon=7)]]}, {"lines": [[dict(lat=47, lon=7)] * 201]},
                    {"selected": "XX"}, {"mode": "unsupported"}, {"layers": {"custom": True}}]:
        assert client.post(path, json={**view, **invalid}).status_code == 422
    saved, original = client.post(path, json=view).json()
    assert saved == {**view, "id": saved["id"]} and original == note
    delete = path + "/" + note["id"]
    assert client.get(read).json()["mapNotes"] == [saved, note]
    user = UserContext("admin", "bob")
    assert client.get(read).json()["mapNotes"] == []
    assert client.post(path, json=note).status_code == 404
    assert client.post(path, json=saved).status_code == 404
    assert client.delete(delete).status_code == 404
    user = UserContext("viewer", "alice")
    assert "mapNotes" not in client.get(read).json()
    assert client.post(path, json=note).status_code == 403
    assert client.delete(delete).status_code == 403
    user = UserContext("editor", "alice")
    assert client.delete(path + "/" + saved["id"]).json() == [note]
    note["text"] = "下周复访"
    assert client.post(path, json=note).json() == [note]
    assert client.get(read).json()["mapNotes"] == [note]
    assert client.delete(delete).json() == []
    assert client.get(read).json()["mapNotes"] == []
    assert not (swiss.ROOT / "registrations.json").exists()


def test_swiss_routes_permissions_preview_and_replacement(tmp_path, monkeypatch):
    monkeypatch.setattr(swiss, "ROOT", tmp_path / "swiss_regions")
    monkeypatch.setattr(swiss.monthly, "MONTHLY_UPDATE_JOB_ROOT", tmp_path / "national")
    app = FastAPI()
    app.include_router(market_scan.router)
    app.include_router(msrp_monthly_update.router)
    app.include_router(msrp_monthly_update.swiss_router)
    user = UserContext("viewer", "tester")
    db = Mock()
    account = SimpleNamespace(primary_country_code="DE", secondary_country_codes=[])
    db.query.return_value.filter.return_value.first.return_value = account
    app.dependency_overrides[get_db_session] = lambda: db
    client = TestClient(app)
    read = "/market-scan/swiss-regions"
    preview = "/msrp/swiss-regions/preview"
    publish = "/msrp/swiss-regions/publish"
    files = {"file": ("regions.xlsx", b"synthetic")}
    assert client.get(read).status_code == 401
    assert client.post(read + "/query", json={"make": ["A"]}).status_code == 401
    assert client.post(preview, files=files).status_code == 401
    assert client.post(publish, data={"preview_id": "x"}).status_code == 401
    app.dependency_overrides[get_authenticated_user] = lambda: user
    assert client.get(read).status_code == 403
    assert client.post(read + "/query", json={"make": ["A"]}).status_code == 403
    assert client.post(read + "/query?share_period=2026-11", json={"model": ["X"]}).status_code == 403
    account.secondary_country_codes = ["CH"]
    assert client.get(read).headers["cache-control"] == "private, no-store"
    assert client.get(read).json() == {"months": {}}
    assert client.post(read + "/query?share_period=2026-11", json={"model": ["X"]}).json() == {"shares": None}
    assert client.post(read + "/query?share_start=2025-12", json={"model": ["X"]}).status_code == 422
    user = UserContext("editor", "tester")
    assert client.post(preview, files=files).status_code == 403
    assert client.post(publish, data={"preview_id": "x"}).status_code == 403
    user = UserContext("admin", "tester")
    monkeypatch.setenv("APP_JATO_MONTHLY_ENABLED", "false")
    assert client.post(preview, files=files).status_code == 423
    monkeypatch.setenv("APP_JATO_MONTHLY_ENABLED", "true")
    months = {"2026-10": {"cars": {"ZH": 2}}, "2026-11": {"cars": {"ZH": 5}}}
    monkeypatch.setattr(swiss, "digest_swiss_regions", lambda _, detail: months)
    first = client.post(preview, files=files).json()
    assert first["added"] == ["2026-10", "2026-11"]
    assert client.get(read).json()["months"] == {}
    assert client.post(publish, data={"preview_id": first["id"]}).json()["months"] == months
    months = {"2026-11": {"cars": {"ZH": 8}}}
    second = client.post(preview, files=files).json()
    assert second["replaced"] == ["2026-11"]
    assert client.post(publish, data={"preview_id": first["id"]}).status_code == 409
    user = UserContext("admin", "other")
    assert client.post(publish, data={"preview_id": second["id"]}).status_code == 409
    user = UserContext("admin", "tester")
    assert client.post(publish, data={"preview_id": second["id"]}).status_code == 200
    assert client.get(read).json()["months"] == {
        "2026-10": {"cars": {"ZH": 2}}, "2026-11": {"cars": {"ZH": 8}},
    }
    assert not swiss.monthly.MONTHLY_UPDATE_JOB_ROOT.exists()
