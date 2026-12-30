import io

import pandas as pd
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from openpyxl import load_workbook

from app.api.market_query_schemas import MarketFilters
from app.api.routes.analysis import router
from app.core.security import UserContext, get_authenticated_user
from app.infra import parquet_repository as repo
from app.services import market_query_service as market

PATH = "/v1/analysis/market-query"


@pytest.fixture
def warehouse(monkeypatch, tmp_path):
    data = pd.DataFrame({
        "国家": ["瑞典", "瑞典", "丹麦", "Newland"],
        "Brand": ["Example", "Example", "Example", "=2+2"],
        "Model": ["A", "B", "A", "C"],
        "动总规整": ["BEV", "HEV", "BEV", "BEV"],
        "Registration type": ["Private", "Business", "Private", "Private"],
        "Battery kWh": [60.0, 12.0, 60.0, 73.5],
        "Local region": [None, None, None, "New County"],
        "VIN": ["hidden"] * 4,
        "customer_email": ["hidden"] * 4,
        "2025 Sep": [10, 8, None, None],
        "2026": [999, 999, 999, 999],
        **{f"2026 {month}": [1, 2, 0, None] for month in ("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul")},
        "2026 Aug": [10, 0, 5, None],
        "2026 Sep": [20, 10, None, 3],
    })
    path = tmp_path / "registrations.parquet"
    data.to_parquet(path, index=False)
    monkeypatch.setattr(repo, "PARQUET_PATH", path)
    monkeypatch.setattr(repo, "PARTITIONED_PATH", tmp_path / "not-present")
    monkeypatch.setattr(repo, "METADATA_PERSISTENT_CACHE_ENABLED", False)
    app = FastAPI()
    app.include_router(router, prefix="/v1")
    app.dependency_overrides[get_authenticated_user] = lambda: UserContext("admin", "tester")
    with TestClient(app) as client:
        yield client, path, data


def test_discovery_and_country_specific_fields_follow_snapshot(warehouse):
    _, path, data = warehouse
    schema = market.describe_schema("registrations")
    names = {field["id"] for field in schema["fields"]}
    assert {"Country", "Local region", "Battery kWh"} <= names
    assert not {"VIN", "customer_email", "2026 Sep", "2026"} & names
    assert market.list_datasets()["datasets"][0]["id"] == "registrations"
    countries = {country["country"]: country for country in market.list_countries("registrations")["countries"]}
    assert countries["丹麦"]["latestMonth"] == "2026-08"
    assert "2026-01" in countries["丹麦"]["coveredMonths"]  # Recorded zero.
    assert countries["Newland"]["coveredMonths"] == ["2026-09"]
    options = market.get_field_values("registrations", "Local region", MarketFilters(countries=["Newland"]))
    assert options["values"] == ["New County"]
    data.assign(**{"New field": "New value", "2026 Oct": 1}).to_parquet(path, index=False)
    updated = market.describe_schema("registrations")
    assert updated["datasetVersion"] != schema["datasetVersion"]
    assert "New field" in {field["id"] for field in updated["fields"]}
    assert "2026-10" in updated["months"]


def test_full_projection_and_export_follow_the_same_authorized_catalog(warehouse):
    client, path, data = warehouse
    private = {"VIN", "customer_email", "FOB (EUR)", "Order_Number", "configuration_file", "_internal"}
    data.assign(**{
        **{name: "hidden" for name in private},
        **{f"Local attribute {index}": index for index in range(75)},
        "Make": "Example", "车型规整": "Normalized A", "YTD 2026 (Sep)": 90,
        "Unreported": None,
        "District": pd.Categorical(["North", "South", "South", "South"]),
    }).to_parquet(path, index=False)
    schema = market.describe_schema("registrations")
    fields = {field["id"]: field for field in schema["fields"]}
    assert len(fields) > 80 and not private.intersection(fields)
    assert all(field["definition"] for field in fields.values())
    assert "do not sum" in fields["YTD 2026 (Sep)"]["definition"]
    assert fields["District"]["type"] == "string"
    assert schema["dashboardFields"]["brand"] == "Make"
    assert schema["dashboardFields"]["modelTrend"] == "车型规整"
    assert schema["dashboardFields"]["powertrain"] == "动总规整"
    assert market.get_field_values("registrations", "District", MarketFilters())["values"] == ["North", "South"]
    body = {"columns": ["*"], "filters": {"fields": {"District": ["North"]}}, "dataset_version": schema["datasetVersion"]}
    result = client.post(PATH, json=body).json()
    assert result["columns"] == list(fields)
    assert result["total"] == 1 and result["items"][0]["Model"] == "A"
    assert result["items"][0]["Unreported"] is None
    assert result["items"] == client.post(PATH, json={**body, "columns": list(fields)}).json()["items"]
    exported = client.post(PATH + "/export", json={"query": body, "format": "json"}).json()
    assert exported["items"] == result["items"]
    for name in private:
        assert client.post(PATH, json={"columns": [name]}).json()["detail"]["code"] == "field_unavailable"
    assert client.post(PATH, json={"columns": ["*", "VIN"]}).status_code == 422
    client.app.dependency_overrides[get_authenticated_user] = lambda: UserContext("viewer", "tester")
    assert client.post(PATH, json=body).status_code == 403


def test_latest_snapshot_defaults_to_observed_intersection(warehouse):
    client, path, data = warehouse
    query = {"filters": {"countries": ["SE", "DK"]}, "group_by": ["Country"]}
    single = client.post(PATH, json={"filters": {"countries": ["DK"]}}).json()
    assert single["items"] == [{"registrations": 5}]
    common = client.post(PATH, json=query).json()
    assert common["effectiveFilters"]["timeRange"] == {"start": "2026-08", "end": "2026-08"}
    assert [row["registrations"] for row in common["items"]] == [10, 5]
    chart = market.get_chart_data("registrations", "market_structure", "powertrain_mix",
                                  MarketFilters(countries=["SE", "DK"]), 20)
    assert chart["source"]["request"]["time_range"] == common["effectiveFilters"]["timeRange"]
    trend = client.post(PATH, json={**query, "group_by": ["Month"]}).json()
    assert len(trend["items"]) == 12 and trend["effectiveFilters"]["timeRange"]["end"] == "2026-08"
    assert client.post(PATH, json={}).json()["detail"]["code"] == "no_common_month"
    # August is Denmark's last observation but Sweden has a hole; July has an explicit zero.
    data.loc[data["国家"] == "瑞典", "2026 Aug"] = None
    data.to_parquet(path, index=False)
    common = client.post(PATH, json=query).json()
    assert common["effectiveFilters"]["timeRange"]["end"] == "2026-07"
    assert [row["registrations"] for row in common["items"]] == [3, 0]


def test_latest_by_country_labels_and_comparisons(warehouse):
    client, _, _ = warehouse
    body = {"latest_per_country": True, "comparisons": ["MoM"], "metrics": ["registrations", "market_share"]}
    result = client.post(PATH, json=body).json()
    assert result["effectiveFilters"]["timeRange"] is None
    assert result["effectiveFilters"]["latestMonthByCountry"] == {
        "瑞典": "2026-09", "丹麦": "2026-08", "Newland": "2026-09"}
    assert not result["missingMonthsByCountry"]
    assert result["comparisonMissingMonthsByCountry"] == {"Newland": ["2026-08"]}
    assert [(r["Country"], r["Month"], r["registrations"], r["MoM"], r["market_share"]) for r in result["items"]] == [
        ("瑞典", "2026-09", 30, 200, 100), ("丹麦", "2026-08", 5, None, 100), ("Newland", "2026-09", 3, None, 100)]
    exported = client.post(PATH + "/export", json={"query": {**body, "limit": 1}, "format": "json"}).json()
    assert exported["items"] == result["items"]
    assert exported["queryId"] == result["queryId"]
    for conflict in ({"filters": {"time_range": {"start": "2026-08", "end": "2026-09"}}},
                     {"columns": ["Model"]}, {"metrics": ["rank"]}, {"group_by": ["Year"]}):
        assert client.post(PATH, json={**body, **conflict}).json()["detail"]["code"] == "invalid_latest_per_country"


def test_advanced_query_distinguishes_null_zero_and_market_share(warehouse):
    client, _, _ = warehouse
    filters = {"time_range": {"start": "2026-08", "end": "2026-09"}}
    response = client.post(PATH, json={"filters": filters, "group_by": ["Country", "Month"]})
    assert response.status_code == 200, response.text
    result = response.json()
    assert result["missingMonthsByCountry"] == {"丹麦": ["2026-09"], "Newland": ["2026-08"]}
    lookup = {(row["Country"], row["Month"]): row["registrations"] for row in result["items"]}
    assert lookup[("丹麦", "2026-09")] is None
    assert lookup[("Newland", "2026-09")] == 3

    filters |= {"countries": ["SE"], "fields": {"动总规整": ["BEV"]}}
    query = {"filters": filters, "group_by": ["Country", "Month", "Brand"],
             "metrics": ["registrations", "market_share", "rank", {"field": "Battery kWh", "aggregation": "avg"}],
             "comparisons": ["MoM", "YoY", "YTD", "R12"]}
    response = client.post(PATH, json=query)
    assert response.status_code == 200, response.text
    rows = {row["Month"]: row for row in response.json()["items"]}
    assert rows["2026-09"] == {
        "Country": "瑞典", "Month": "2026-09", "Brand": "Example", "registrations": 20,
        "avg:Battery kWh": 60, "MoM": 100, "YoY": 100, "YTD": 37, "R12": None,
        "market_share": 66.66666666666667, "rank": 1,
    }
    zero = client.post(PATH, json={"filters": {**filters, "time_range": {"start": "2026-08", "end": "2026-08"},
                                               "fields": {"动总规整": ["HEV"]}}, "group_by": ["Model"]})
    assert zero.json()["items"] == [{"Model": "B", "registrations": 0}]


def test_comparisons_require_same_market_coverage_and_unmatched_is_not_zero(warehouse):
    client, _, _ = warehouse
    body = {
        "filters": {"countries": ["SE", "DK"], "time_range": {"start": "2026-08", "end": "2026-09"}},
        "comparisons": ["MoM"],
    }
    result = client.post(PATH, json=body).json()
    by_month = {row["Month"]: row for row in result["items"]}
    assert result["status"] == "partial"
    assert result["comparisonMissingMonthsByCountry"] == {"丹麦": ["2026-09"]}
    assert by_month["2026-08"]["MoM"] == 400
    assert by_month["2026-09"] == {"Month": "2026-09", "registrations": 30, "MoM": None}
    grouped = client.post(PATH, json={**body, "group_by": ["Country"]}).json()["items"]
    assert next(row for row in grouped if row["Month"] == "2026-09" and row["Country"] == "瑞典")["MoM"] == 200
    empty = client.post(PATH, json={"filters": {**body["filters"], "fields": {"Model": ["Missing"]}}}).json()
    assert empty["status"] == "no_data"
    assert empty["items"] == [{"registrations": None}]


def test_typed_raw_pagination_and_snapshot_protection(warehouse):
    client, _, _ = warehouse
    body = {"filters": {"ranges": {"Battery kWh": [55, 80]}},
            "columns": ["Country", "Model", "Battery kWh", "Local region"], "limit": 2}
    first = client.post(PATH, json=body).json()
    assert first["total"] == 3 and first["nextOffset"] == 2
    second = client.post(PATH, json={**body, "offset": 2, "dataset_version": first["datasetVersion"]}).json()
    assert second["queryId"] == first["queryId"] and second["nextOffset"] is None
    assert client.post(PATH, json={**body, "dataset_version": "1" * 64}).status_code == 409
    assert client.post(PATH, json={**body, "columns": ["VIN"]}).json()["detail"]["code"] == "field_unavailable"
    assert client.post(PATH, json={"filters": {"countries": [], "fields": {}}}).status_code == 422
    assert client.post(PATH, json={"dataset": "orders"}).json()["detail"]["code"] == "dataset_unavailable"
    client.app.dependency_overrides[get_authenticated_user] = lambda: UserContext("viewer", "tester")
    assert client.post(PATH, json=body).status_code == 403


def test_chart_export_includes_a_separate_numeric_breakdown(warehouse):
    client, _, _ = warehouse
    payload = {
        "headers": ["Market", "EX30"], "rows": [["Denmark", 162]],
        "breakdown": {
            "headers": ["Model · Market", "2WD", "4WD"],
            "rows": [["EX30 · Denmark", 133, 29]],
        },
    }
    response = client.post("/v1/analysis/chart-xlsx", json=payload)
    assert response.status_code == 200
    assert response.headers["cache-control"] == "private, no-store"
    book = load_workbook(io.BytesIO(response.content))
    assert book.sheetnames == ["Data", "Breakdown"]
    assert book.active["B2"].value == 162
    assert list(book["Breakdown"].values)[1] == tuple(payload["breakdown"]["rows"][0])


def test_existing_chart_and_export_keep_site_boundary(warehouse):
    client, _, _ = warehouse
    window = {"start": "2026-08", "end": "2026-08"}
    chart = market.get_chart_data("registrations", "market_structure", "powertrain_mix",
                                  MarketFilters(countries=["SE"], time_range=window), 20)
    assert chart["data"] == client.post(chart["source"]["apiPath"], json=chart["source"]["request"]).json()
    body = {"filters": {"countries": ["Newland"]}, "columns": ["Country", "Brand", "Battery kWh"]}
    expected = client.post(PATH, json=body).json()
    response = client.post(PATH + "/export", json={"query": body, "format": "json"})
    assert response.json()["items"] == expected["items"]
    assert response.headers["X-Ojeur-Query-ID"] == expected["queryId"]
    csv = client.post(PATH + "/export", json={"query": body, "format": "csv"})
    assert "'=2+2" in csv.content.decode("utf-8-sig")
    xlsx = client.post(PATH + "/export", json={"query": body, "format": "xlsx"})
    book = load_workbook(io.BytesIO(xlsx.content), read_only=True)
    cell = book["Data"]["B2"]
    assert cell.value == "=2+2" and cell.data_type == "s"
    assert book["Source"]["B1"].value == expected["datasetVersion"]
    book.close()
    assert client.post(PATH + "/export", json={"query": {"columns": ["Brand"]}, "max_rows": 1}).status_code == 422
