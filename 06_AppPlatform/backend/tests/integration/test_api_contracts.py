from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pandas as pd
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.api.routes import analysis as analysis_routes
from app.api.routes import assistant as assistant_routes
from app.api.routes import market_scan as market_scan_routes
from app.api.routes import metadata as metadata_routes
from app.core.config import API_PREFIX
from app.core.security import UserContext, get_authenticated_user
from app.copilot_governance.semantic_layer import resolve_powertrain
from app.infra import parquet_repository
from app.services import assistant_analysis_service
from app.services.query_service import (
    DashboardOverviewQueryResult,
    GroupedTimeSeriesQueryResult,
)


@pytest.fixture
def client() -> Iterator[TestClient]:
    app = FastAPI()
    app.include_router(analysis_routes.router, prefix=API_PREFIX)
    app.include_router(assistant_routes.router, prefix=API_PREFIX)
    app.include_router(market_scan_routes.router, prefix=API_PREFIX)
    app.include_router(metadata_routes.router, prefix=API_PREFIX)
    with TestClient(app) as test_client:
        yield test_client


@pytest.fixture
def assistant_warehouse(client: TestClient, monkeypatch, tmp_path: Path) -> TestClient:
    dataset = tmp_path / "market.parquet"
    pd.DataFrame({
        "国家": ["瑞典", "瑞典", "瑞典", "丹麦", "丹麦"],
        "Model": ["MODEL Y", "XC60", "EX30", "MODEL Y", "XC60"],
        "车型规整": ["Model Y", "XC60", "EX30", "Model Y", "XC60"],
        "动总规整": ["BEV", "PHEV", "BEV", "BEV", "HEV"],
        "Registration type": ["Private", "Private", "Business", "Private", "Business"],
        "2026 Jul": [10, 7, 2, 4, 1],
        "2026 Aug": [13, 6, 3, 5, 2],
        "2026 Sep": [15, 8, 2, 6, 3],
        "2026 Oct": [16, 9, 1, None, None],
    }).to_parquet(dataset, index=False)
    monkeypatch.setattr(parquet_repository, "PARQUET_PATH", dataset)
    monkeypatch.setattr(parquet_repository, "PARTITIONED_PATH", tmp_path / "no-partition")
    monkeypatch.setattr(parquet_repository, "METADATA_PERSISTENT_CACHE_ENABLED", False)
    monkeypatch.setattr(assistant_analysis_service.query, "GROUPED_TIME_SERIES_PERSISTENT_CACHE_ENABLED", False)
    client.app.dependency_overrides[get_authenticated_user] = lambda: UserContext("admin", "test-admin")
    return client


@pytest.mark.parametrize(("body", "alternate", "count"), [
    ({"intent": "country_comparison", "countries": ["SE", "DK"]}, {"countries": ["丹麦", "Sweden"]}, 6),
    ({"intent": "model_trend", "countries": ["SE"], "model": "Model Y"}, {"countries": ["瑞典"], "model": " MODEL   Y "}, 4),
    ({"intent": "existing_chart", "countries": ["SE"], "chart": "powertrain_mix"}, {"countries": ["Sweden"]}, 2),
])
def test_assistant_query_matches_dashboard(assistant_warehouse, body, alternate, count) -> None:
    response = assistant_warehouse.post("/v1/analysis/assistant-query", json=body)
    assert response.status_code == 200, response.text
    first = response.json()
    assert first["status"] == "ok"
    assert len(first["data"]["items"]) == count
    source = first["source"]
    original = assistant_warehouse.post(source["apiPath"], json=source["request"])
    assert original.status_code == 200
    assert original.json() == first["data"]
    repeat = assistant_warehouse.post("/v1/analysis/assistant-query", json={**body, **alternate})
    assert repeat.json() == first
    if body["intent"] == "country_comparison":
        assert first["latestMonthByCountry"] == {"丹麦": "2026-09", "瑞典": "2026-10"}
        assert source["request"]["time_range"]["end"] == "2026-09"


@pytest.mark.parametrize(("extra", "code"), [
    ({"powertrain": "混动"}, "clarify_powertrain"),
    ({"countries": ["SE", "Unknown"]}, "country_unavailable"),
    ({"countries": ["SE", "瑞典"]}, "country_count"),
    ({"time_range": {"start": "2026-09", "end": "2026-10"}}, "period_unavailable"),
    ({"intent": "model_trend", "countries": ["SE"]}, "required_filter"),
    ({"intent": "model_trend", "countries": ["SE"], "model": "Unknown Model"}, "unavailable_value"),
])
def test_assistant_query_does_not_widen_filters(assistant_warehouse, extra, code) -> None:
    response = assistant_warehouse.post(
        "/v1/analysis/assistant-query", json={"intent": "country_comparison", "countries": ["SE", "DK"], **extra},
    )
    assert response.status_code == 422
    assert response.json()["detail"]["code"] == code


def test_assistant_query_exact_powertrain_and_partial_result(assistant_warehouse) -> None:
    body = {"intent": "country_comparison", "countries": ["SE", "DK"]}
    response = assistant_warehouse.post("/v1/analysis/assistant-query", json={**body, "powertrain": "插混"})
    result = response.json()
    assert response.status_code == 200
    assert result["status"] == "partial"
    assert result["countriesWithoutSeries"] == ["丹麦"]
    assert result["source"]["request"]["filters"]["动总规整"] == ["PHEV"]
    assert [item["value"] for item in result["data"]["items"]] == [7, 6, 8]
    assert assistant_warehouse.post("/v1/analysis/assistant-query", json={**body, "powertrain": "PHEV"}).json() == result
    assert resolve_powertrain("比较 PHEV 和 HEV") == ["PHEV", "HEV"]
    assert resolve_powertrain("插电式混合动力") == ["PHEV"]


def test_assistant_query_requires_admin(client: TestClient) -> None:
    body = {"intent": "country_comparison", "countries": ["SE", "DK"]}
    path = "/v1/analysis/assistant-query"
    assert client.post(path, json=body).status_code == 401
    client.app.dependency_overrides[get_authenticated_user] = lambda: UserContext("viewer", "test-viewer")
    assert client.post(path, json=body).status_code == 403


@pytest.mark.parametrize("enable_v2", [False, True])
def test_ojeur_mcp_uses_same_dashboard_values_and_current_access(assistant_warehouse, monkeypatch, enable_v2) -> None:
    pytest.importorskip("mcp")  # Install requirements-mcp.txt for this pilot check.
    from datetime import datetime, timedelta, timezone
    from types import SimpleNamespace
    from unittest.mock import MagicMock
    from uuid import uuid4

    import jwt
    from cryptography.hazmat.primitives.asymmetric import rsa

    from app import ojeur_mcp

    issuer, resource = "https://login.example.test/", "https://ojeur.example.test/mcp"
    account = SimpleNamespace(id=uuid4(), username="test-admin", role="admin", is_active=True)
    viewer = SimpleNamespace(id=uuid4(), username="test-viewer", role="viewer", is_active=True)
    links = {"linked-identity": str(account.id), "linked-viewer": str(viewer.id)}
    config = (issuer, issuer + "jwks", resource, "test-client")
    with pytest.raises(ValueError):
        ojeur_mcp.create_server(*config, {})
    with pytest.raises(ValueError):
        ojeur_mcp.create_server(*config, {"linked-identity": ""})
    with pytest.raises(ValueError):
        ojeur_mcp.create_server(*config, {**links, "another-admin": str(account.id)})
    with pytest.raises(ValueError):
        ojeur_mcp.create_server(*config, links, additional_client_ids=("*",))
    server = ojeur_mcp.create_server(*config, links, enable_v2=enable_v2,
                                     additional_client_ids=("gemini-web", "ada-cli") if enable_v2 else ())
    db = MagicMock()
    db.__enter__.return_value = db
    db.get.side_effect = lambda _model, target: next((user for user in (account, viewer) if user.id == target), None)
    monkeypatch.setattr(ojeur_mcp, "get_session_factory", lambda: lambda: db)
    signer = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    monkeypatch.setattr(jwt.PyJWKClient, "get_signing_key_from_jwt",
                        lambda *_: SimpleNamespace(key=signer.public_key()))

    def token(**overrides):
        return jwt.encode({"iss": issuer, "aud": resource, "sub": "linked-identity",
                           "client_id": "test-client",
                           "exp": datetime.now(timezone.utc) + timedelta(minutes=5),
                           "scope": ojeur_mcp.SCOPE, **overrides}, signer, algorithm="RS256")

    with TestClient(server.streamable_http_app(), base_url="http://127.0.0.1:8765") as mcp:
        accept = {"Accept": "application/json, text/event-stream"}
        route = "/mcp"

        def rpc(method, params=None, key=None):
            auth = {"Authorization": f"Bearer {key}"} if key else {}
            return mcp.post(route, headers={**accept, **auth}, json={
                "jsonrpc": "2.0", "id": 1, "method": method, "params": params or {},
            })

        assert mcp.get("/.well-known/oauth-protected-resource/mcp").json()["resource"] == resource
        rejected = rpc("tools/list")
        assert rejected.status_code == 401
        assert f'{resource.removesuffix("/mcp")}/.well-known/oauth-protected-resource/mcp' in rejected.headers["WWW-Authenticate"]
        assert rpc("tools/list", key="not-an-oauth-token").status_code == 401
        assert rpc("tools/list", key=token(aud="https://wrong.example/mcp")).status_code == 401
        assert rpc("tools/list", key=token(iss="https://wrong.example/")).status_code == 401
        assert rpc("tools/list", key=token(client_id="wrong-client")).status_code == 401
        for client in ("gemini-web", "ada-cli"):
            assert rpc("tools/list", key=token(client_id=client)).status_code == (200 if enable_v2 else 401)
            assert rpc("tools/list", key=token(client_id=client, sub="unlinked")).status_code == 401
        assert rpc("tools/list", key=token(azp="different-client")).status_code == 401
        assert rpc("tools/list", key=token(client_id=["test-client"])).status_code == 401
        assert rpc("tools/list", key=token(sub="different-admin", ojeur_user_id=str(account.id))).status_code == 401
        assert rpc("tools/list", key=token(exp=0)).status_code == 401
        assert rpc("tools/list", key=token(scope="other")).status_code == 403
        key = token()
        assert rpc("initialize", {"protocolVersion": "2025-11-25", "capabilities": {},
                                 "clientInfo": {"name": "test", "version": "1"}}, key).status_code == 200
        tools = rpc("tools/list", key=key).json()["result"]["tools"]
        expected_tools = {"query_ojeur_market_data"}
        if enable_v2:
            expected_tools.update({"list_datasets", "list_countries", "describe_schema", "get_field_values",
                                   "query_data", "compare_data", "get_chart_data", "export_data"})
        assert {tool["name"] for tool in tools} == expected_tools
        assert all(tool["annotations"]["readOnlyHint"] is True for tool in tools)

        if enable_v2:
            def v2(name, arguments=None, bearer=key):
                return rpc("tools/call", {"name": name, "arguments": arguments or {}}, bearer).json()["result"]

            date_range = {"start": "2026-08", "end": "2026-08"}
            filters = {"countries": ["SE"], "time_range": date_range}
            data_query = {"filters": filters, "group_by": ["Country", "Month"]}
            assert v2("list_datasets")["structuredContent"]["datasets"][0]["id"] == "registrations"
            assert len(v2("list_countries")["structuredContent"]["countries"]) == 2
            assert "Month" in v2("describe_schema")["structuredContent"]["timeDimensions"]
            assert v2("get_field_values", {"field": "动总规整", "filters": filters})["structuredContent"]["values"] == ["BEV", "PHEV"]
            v2_result = v2("query_data", {"query": data_query})
            website = assistant_warehouse.post("/v1/analysis/market-query", json=data_query)
            assert website.status_code == 200, website.text
            assert v2_result["structuredContent"] == website.json()
            snapshot = v2("compare_data", {"query": {"group_by": ["Country"]}})["structuredContent"]
            assert snapshot["effectiveFilters"]["timeRange"] == {"start": "2026-09", "end": "2026-09"}
            assert [r["registrations"] for r in snapshot["items"]] == [25, 9]
            latest = {"latest_per_country": True}
            dated = v2("query_data", {"query": latest})["structuredContent"]
            assert dated == assistant_warehouse.post("/v1/analysis/market-query", json=latest).json()
            assert [(r["Country"], r["Month"], r["registrations"]) for r in dated["items"]] == [
                ("瑞典", "2026-10", 26), ("丹麦", "2026-09", 9)]
            comparison = v2("compare_data", {"query": {**data_query, "comparisons": ["MoM"]}})
            assert comparison["structuredContent"]["items"][0]["MoM"] == pytest.approx((22 / 19 - 1) * 100)
            chart = v2("get_chart_data", {"group": "market_structure", "chart": "powertrain_mix", "filters": filters})
            assert chart["structuredContent"]["data"]["rows"] == 2
            export = v2("export_data", {"request": {"query": data_query, "format": "xlsx"}})
            assert export["structuredContent"]["rows"] == 1
            assert export["content"][0]["resource"]["blob"].startswith("UEs")
            assert v2("describe_schema", bearer=token(sub="linked-viewer"))["isError"] is True
            account.is_active = False
            assert v2("list_datasets")["isError"] is True
            account.is_active = True

        def call(query, bearer=key):
            return rpc("tools/call", {"name": "query_ojeur_market_data", "arguments": {"query": query}}, bearer).json()["result"]

        for body in (
            {"intent": "country_comparison", "countries": ["SE", "DK"]},
            {"intent": "model_trend", "countries": ["SE"], "model": "Model Y"},
            {"intent": "existing_chart", "countries": ["SE"], "chart": "powertrain_mix"},
        ):
            existing = assistant_warehouse.post("/v1/analysis/assistant-query", json=body).json()
            result = call(body)
            assert not result.get("isError"), result
            assert result["structuredContent"] == existing
        assert call({"intent": "model_trend", "countries": ["SE"]})["isError"] is True
        assert call({"intent": "country_comparison", "countries": ["SE", "DK"], "powertrain": "混动"})["isError"] is True
        viewer_key = token(sub="linked-viewer", ojeur_user_id=str(account.id))
        for role in ("viewer", "editor", "order_filler"):
            viewer.role = role
            assert call(body, viewer_key)["structuredContent"] == existing
            assert db.get.call_args.args[1] == viewer.id
        viewer.role = "unknown"
        assert call(body, viewer_key)["isError"] is True
        assert not call(body).get("isError")
        account.is_active = False
        assert call(body)["isError"] is True
        account.is_active = True
        account.id = uuid4()
        assert call(body)["isError"] is True


def test_ojeur_mcp_release_requires_matching_resource(monkeypatch) -> None:
    pytest.importorskip("mcp")
    from uuid import uuid4

    from app import ojeur_mcp

    monkeypatch.setenv("OJEUR_MCP_ISSUER", "https://login.example.test/")
    monkeypatch.setenv("OJEUR_MCP_JWKS_URL", "https://login.example.test/jwks")
    monkeypatch.setenv("OJEUR_MCP_CLIENT_ID", "test-client")
    monkeypatch.setenv("OJEUR_MCP_ACCOUNT_LINKS", f'{{"linked-identity":"{uuid4()}"}}')
    monkeypatch.setenv("APP_RELEASE_ROLE", "active")
    monkeypatch.setenv("OJEUR_MCP_RESOURCE_URL", "https://candidate.ojeur.cloud/mcp")
    with pytest.raises(ValueError, match="release environment"):
        ojeur_mcp.create_release_server()
    monkeypatch.setenv("OJEUR_MCP_RESOURCE_URL", "https://www.ojeur.cloud/mcp")
    assert ojeur_mcp.create_release_server() is not None
    monkeypatch.delenv("APP_RELEASE_ROLE")
    with pytest.raises(ValueError, match="release environment"):
        ojeur_mcp.create_release_server()


@pytest.mark.parametrize(("role", "enabled"), [("active", True), ("active", False), ("candidate", True)])
def test_main_mounts_mcp_only_for_opted_in_active(role, enabled, monkeypatch) -> None:
    from importlib.util import find_spec, module_from_spec, spec_from_file_location
    from uuid import uuid4

    from app.core import config, startup_validation

    monkeypatch.setattr(config, "AUTH_REQUIRED", True)
    monkeypatch.setattr(startup_validation, "run_startup_validation", lambda: None)
    monkeypatch.setenv("APP_RELEASE_ROLE", role)
    monkeypatch.setenv("OJEUR_MCP_ENABLE_ACTIVE", str(enabled).lower())
    monkeypatch.setenv("OJEUR_MCP_ISSUER", "https://login.example.test/")
    monkeypatch.setenv("OJEUR_MCP_JWKS_URL", "https://login.example.test/jwks")
    monkeypatch.setenv("OJEUR_MCP_CLIENT_ID", "test-client")
    monkeypatch.setenv("OJEUR_MCP_RESOURCE_URL", "https://www.ojeur.cloud/mcp")
    monkeypatch.setenv("OJEUR_MCP_ACCOUNT_LINKS", f'{{"linked-identity":"{uuid4()}"}}')
    spec = spec_from_file_location("mcp_main_contract", find_spec("app.main").origin)
    main = module_from_spec(spec)
    spec.loader.exec_module(main)

    with TestClient(main.app, base_url="https://www.ojeur.cloud") as transport:
        metadata_path = "/.well-known/oauth-protected-resource/mcp"
        discovery = transport.get(metadata_path)
        rejection = transport.post("/mcp", json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
        assert rejection.status_code == 401
        if role == "active" and enabled:
            assert discovery.json()["resource"] == "https://www.ojeur.cloud/mcp"
            assert metadata_path in rejection.headers["WWW-Authenticate"]
        else:
            assert discovery.status_code == 401
            assert rejection.headers["WWW-Authenticate"] == "Bearer"
        assert transport.get("/healthz").status_code == 200
        assert transport.post("/v1/analysis/assistant-query", json={}).status_code == 401
        assert transport.get("/mcp/unrelated").status_code == 401


def test_assistant_query_rejects_mixed_snapshot_and_arbitrary_fields(assistant_warehouse, monkeypatch) -> None:
    path = "/v1/analysis/assistant-query"
    body = {"intent": "country_comparison", "countries": ["SE", "DK"]}
    assert assistant_warehouse.post(path, json={**body, "group_by": "raw_column"}).status_code == 422
    versions = iter(["before", "after"])
    monkeypatch.setattr(assistant_analysis_service, "current_dataset_token", lambda: next(versions))
    changed = assistant_warehouse.post(path, json=body)
    assert changed.status_code == 409
    assert changed.json()["detail"]["code"] == "dataset_changed"


def test_assistant_query_reports_absent_field(assistant_warehouse, monkeypatch) -> None:
    columns = [col for col in parquet_repository.list_columns() if col != "Registration type"]
    monkeypatch.setattr(assistant_analysis_service.query, "metadata_columns", lambda: columns)
    response = assistant_warehouse.post("/v1/analysis/assistant-query", json={
        "intent": "model_trend", "countries": ["SE"], "model": "Model Y", "registration_type": "Private",
    })
    assert response.status_code == 422
    assert response.json()["detail"] == {"code": "field_unavailable", "field": "registration_type"}


def _market_scan_contract_payload() -> dict[str, Any]:
    delta = {"value": 0.12, "display": "+12.0%", "tone": "positive"}
    data_quality = {
        "requestedCountry": "Sweden",
        "resolvedCountry": "Sweden",
        "resolvedCountryLabel": "Sweden",
        "countryFallbackApplied": False,
        "requestedPeriod": "2026-03",
        "normalizedRequestedPeriod": "2026-03",
        "resolvedPeriod": "2026-03",
        "periodFallbackApplied": False,
        "requestedTimeRange": {"start": "2026-01", "end": "2026-03"},
        "resolvedTimeRange": {"start": "2026-01", "end": "2026-03"},
        "timeRangeFallbackApplied": False,
        "requestedFuelTypes": ["PHEV"],
        "resolvedFuelTypes": ["PHEV"],
        "unavailableFuelTypes": [],
        "fuelFallbackApplied": False,
        "fuelRowsExcluded": 0,
        "totalSourceRows": 1,
        "filteredSourceRows": 1,
        "warnings": [],
    }
    ranking_item = {
        "rank": 1,
        "brand": "VOLVO",
        "model": "XC60",
        "volume": 1200,
        "sharePct": 0.18,
        "shareDisplay": "18.0%",
        "driveSharePct": 0.52,
        "driveShareDisplay": "52.0%",
        "yoy": delta,
        "mom": {"value": 0.04, "display": "+4.0%", "tone": "positive"},
        "barPct": 1.0,
        "fuelMix": {"PHEV": 1200},
        "driveMix": {"4WD": 624, "2WD": 576},
        "registrationMix": {"Business": 700, "Private": 450, "Other": 50},
    }
    ranking_group = {"title": "Top brands", "items": [ranking_item]}
    matrix = {
        "columns": ["currentMonth"],
        "rows": [
            {
                "metricKey": "volume",
                "label": "Volume",
                "cells": [{"key": "currentMonth", "value": 1200, "display": "1,200", "tone": "neutral"}],
            }
        ],
    }
    fuel_trend = {"items": [{"label": "26.03", "totalVolume": 1200, "fuelMix": {"PHEV": 1200}}]}
    fuel_panel = {
        "fuelType": "PHEV",
        "monthTitle": "PHEV month",
        "ytdTitle": "PHEV YTD",
        "rolling12Title": "PHEV rolling 12",
        "monthRanking": [ranking_item],
        "ytdRanking": [ranking_item],
        "rolling12Ranking": [ranking_item],
    }
    drilldown = {
        "segment": "SUV-B",
        "segmentLabel": "SUV-B",
        "title": "SUV-B",
        "summaryText": "SUV-B summary",
        "monthTotalRanking": ranking_group,
        "totalRanking": ranking_group,
        "rolling12TotalRanking": ranking_group,
        "monthFuelTrend": fuel_trend,
        "ytdFuelTrend": fuel_trend,
        "rolling12FuelTrend": fuel_trend,
        "fuelPanels": [fuel_panel],
    }
    return {
        "metadata": {
            "protocolVersion": "market-scan/v1",
            "requestedPeriod": "2026-03",
            "resolvedPeriod": "2026-03",
            "selectedTimeRange": {"start": "2026-01", "end": "2026-03"},
            "customRangeActive": True,
            "latestPeriod": "2026-03",
            "priorPeriod": "2026-02",
            "sameMonthLastYearPeriod": "2025-03",
            "selectedCountry": "Sweden",
            "selectedCountryLabel": "Sweden",
            "selectedFuelTypes": ["PHEV"],
            "selectedDrilldownSegment": "SUV-B",
            "dataQuality": data_quality,
            "availableCountries": [{"value": "Sweden", "label": "Sweden"}],
            "availablePeriods": [{"value": "2026-03", "label": "26.03"}],
            "availableFuelTypes": ["PHEV"],
            "availableSegments": [{"value": "SUV-B", "label": "SUV-B"}],
            "labels": {
                "pageTitle": "Sweden 2026-03 Market Scan",
                "currentMonthShort": "26.03",
                "previousMonthShort": "26.02",
                "sameMonthLastYearShort": "25.03",
                "currentYtd": "2026 YTD",
                "priorYtd": "2025 YTD",
                "ytdWindow": "Jan-Mar",
            },
        },
        "dataQuality": data_quality,
        "results": {
            "overview": {
                "summary": {
                    "headline": "Sweden total market",
                    "subheadline": "Stable",
                    "currentMonthVolume": 1200,
                    "currentMonthYoY": delta,
                    "rolling12Volume": 14200,
                    "rolling12YoY": delta,
                    "ytdVolume": 3600,
                    "ytdYoY": delta,
                    "customRangeVolume": 3600,
                    "customRangeYoY": delta,
                    "customRangeLabel": "2026-01 ~ 2026-03",
                },
                "trend": {
                    "periods": ["2026-03"],
                    "items": [
                        {
                            "period": "2026-03",
                            "label": "26.03",
                            "totalVolume": 1200,
                            "fuelMix": {"PHEV": 1200},
                            "mom": delta,
                            "yoy": delta,
                        }
                    ],
                },
                "ytdBrandRanking": ranking_group,
                "rolling12BrandRanking": ranking_group,
                "monthlyBrandRanking": ranking_group,
                "customRangeBrandRanking": ranking_group,
            },
            "origin": {
                "summaryText": "Origin summary",
                "trend": {"series": [{"origin": "Europe", "points": [{"period": "2026-03", "label": "26.03", "volume": 1200, "sharePct": 1.0}]}]},
                "brandTrend": {"groups": [{"origin": "Europe", "series": [{"brand": "VOLVO", "points": [{"period": "2026-03", "label": "26.03", "volume": 1200, "sharePct": 1.0}]}]}]},
                "matrix": matrix,
            },
            "segment": {
                "summaryText": "Segment summary",
                "matrix": matrix,
                "bodyShareTrend": {"items": [{"period": "2026-03", "label": "26.03", "totalVolume": 1200, "suvSharePct": 1.0, "sedanSharePct": 0.0}]},
                "suvSegmentShareTrend": {"items": [{"period": "2026-03", "label": "26.03", "totalVolume": 1200, "segmentSharePct": {"SUV-B": 1.0}}]},
                "channelMix": {
                    "options": [{"value": "overall", "label": "Overall"}],
                    "month": {"title": "Month", "items": [{"label": "Overall", "volume": 1200, "channelMix": {"Business": 700}, "channelSharePct": {"Business": 0.58}}]},
                    "ytd": {"title": "YTD", "items": []},
                    "rolling12": {"title": "Rolling 12", "items": []},
                    "customRange": {"title": "Custom", "items": []},
                },
            },
            "drilldown": drilldown,
            "suvAll": drilldown,
            "suvA": drilldown,
            "suvB": drilldown,
        },
    }


def test_market_scan_deck_contract_carries_custom_range(
    client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured: dict[str, Any] = {}

    def fake_query_market_scan_deck(**kwargs: Any) -> dict[str, Any]:
        captured.update(kwargs)
        return _market_scan_contract_payload()

    monkeypatch.setattr(
        market_scan_routes,
        "query_market_scan_deck",
        fake_query_market_scan_deck,
    )

    response = client.post(
        "/v1/market-scan/deck",
        json={
            "country": "Sweden",
            "target_period": "2026-03",
            "time_range": {"start": "2026-01", "end": "2026-03"},
            "fuel_types": ["PHEV"],
            "ranking_limit": 10,
            "drilldown_segment": "SUV-B",
        },
    )

    assert response.status_code == 200
    data = response.json()
    assert captured["country"] == "Sweden"
    assert captured["time_range"] == {"start": "2026-01", "end": "2026-03"}
    assert data["metadata"]["protocolVersion"] == "market-scan/v1"
    assert data["metadata"]["customRangeActive"] is True
    assert data["dataQuality"]["warnings"] == []
    assert data["metadata"]["dataQuality"]["resolvedTimeRange"] == {"start": "2026-01", "end": "2026-03"}
    assert set(data["results"]) == {
        "overview",
        "origin",
        "segment",
        "drilldown",
        "suvAll",
        "suvA",
        "suvB",
    }
    assert "rolling12BrandRanking" in data["results"]["overview"]
    assert "channelMix" in data["results"]["segment"]


def test_market_scan_deck_rejects_invalid_ranking_limit(client: TestClient) -> None:
    response = client.post("/v1/market-scan/deck", json={"ranking_limit": 9})

    assert response.status_code == 422


def test_filter_metadata_snapshot_contract(
    client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        metadata_routes,
        "metadata_filter_snapshot",
        lambda: {
            "columns": ["Country", "Powertrain"],
            "options": {
                "Country": ["Sweden"],
                "Powertrain": ["BEV"],
            },
        },
    )

    response = client.get("/v1/metadata/filter-snapshot")

    assert response.status_code == 200
    assert response.json() == {
        "columns": ["Country", "Powertrain"],
        "options": {
            "Country": ["Sweden"],
            "Powertrain": ["BEV"],
        },
    }
    assert "stale-while-revalidate" in response.headers["cache-control"]
    assert response.headers["etag"].startswith('W/"metadata-filter-snapshot-')


def test_analysis_query_contract(
    client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured: dict[str, Any] = {}

    def fake_query_analysis(
        filters: dict[str, list[str]],
        group_by: str | None,
        metric_candidates: list[str],
        top_n: int,
        prefer_precomputed: bool,
    ) -> dict[str, Any]:
        captured.update(
            {
                "filters": filters,
                "group_by": group_by,
                "metric_candidates": metric_candidates,
                "top_n": top_n,
                "prefer_precomputed": prefer_precomputed,
            }
        )
        return {
            "route": "dynamic-aggregate",
            "groupBy": group_by,
            "rows": 1,
            "items": [{"Brand": "VOLVO", "Sales": 1200}],
        }

    monkeypatch.setattr(analysis_routes, "query_analysis", fake_query_analysis)

    response = client.post(
        "/v1/analysis/query",
        json={
            "filters": {"Country": ["Sweden"]},
            "group_by": "Brand",
            "metric_candidates": ["Sales"],
            "top_n": 5,
            "prefer_precomputed": False,
        },
    )

    assert response.status_code == 200
    data = response.json()
    assert captured == {
        "filters": {"Country": ["Sweden"]},
        "group_by": "Brand",
        "metric_candidates": ["Sales"],
        "top_n": 5,
        "prefer_precomputed": False,
    }
    assert data["route"] == "dynamic-aggregate"
    assert data["rows"] == 1
    assert data["items"][0]["Brand"] == "VOLVO"


def test_grouped_time_series_exposes_server_cache_header(
    client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured: dict[str, Any] = {}

    def fake_query_grouped_time_series_with_cache_state(**kwargs: Any):
        captured.update(kwargs)
        return GroupedTimeSeriesQueryResult(
            payload={
                "grain": "year",
                "rows": 1,
                "items": [{"time": "2024", "value": 1200, "series": "VOLVO"}],
            },
            cache_state="MEMORY",
        )

    monkeypatch.setattr(
        analysis_routes,
        "query_grouped_time_series_with_cache_state",
        fake_query_grouped_time_series_with_cache_state,
    )

    response = client.post(
        "/v1/analysis/time-series-grouped",
        json={
            "filters": {"Country": ["Sweden"]},
            "grain": "year",
            "group_by": "Brand",
            "top_n": 5,
            "include_others": False,
        },
    )

    assert response.status_code == 200
    assert response.headers["x-jato-server-cache"] == "MEMORY"
    assert response.json()["rows"] == 1
    assert captured["filters"] == {"Country": ["Sweden"]}
    assert captured["grain"] == "year"
    assert captured["group_by"] == "Brand"


def test_overview_exposes_server_cache_header(
    client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured: dict[str, Any] = {}

    def fake_query_overview_with_cache_state(**kwargs: Any):
        captured.update(kwargs)
        return DashboardOverviewQueryResult(
            payload={
                "route": "dynamic-aggregate",
                "kpis": {"totalRows": 10},
                "monthSeries": [],
                "yearSeries": [],
            },
            cache_state="DISK",
        )

    monkeypatch.setattr(
        analysis_routes,
        "query_overview_with_cache_state",
        fake_query_overview_with_cache_state,
    )

    response = client.post(
        "/v1/analysis/overview",
        json={
            "filters": {"Country": ["Sweden"]},
            "prefer_precomputed": True,
            "top_n": 10,
        },
    )

    assert response.status_code == 200
    assert response.headers["x-jato-server-cache"] == "DISK"
    assert response.json()["kpis"]["totalRows"] == 10
    assert captured["filters"] == {"Country": ["Sweden"]}
    assert captured["prefer_precomputed"] is True
    assert captured["top_n"] == 10
    assert captured["cache_scope"] == "admin"


def test_country_chat_contract(
    client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured: dict[str, Any] = {}

    def fake_answer_country_question(
        *,
        country: str,
        question: str,
        history: list[dict[str, Any]],
        news_payload_override: dict[str, Any] | None,
        chat_model: str | None,
    ) -> dict[str, Any]:
        captured.update(
            {
                "country": country,
                "question": question,
                "history": history,
                "news_payload_override": news_payload_override,
                "chat_model": chat_model,
            }
        )
        return {
            "country": country,
            "question": question,
            "answer": "Sweden PHEV demand is stable.",
            "intent": "market_overview",
            "primaryIntent": "market_overview",
            "focusedIntents": ["market_overview"],
            "intentRoute": "market-overview",
            "provider": "stub",
            "model": chat_model,
            "providerAvailable": True,
            "contextSnapshot": {
                "country": country,
                "route": "dynamic-aggregate",
                "kpis": {
                    "totalRows": 1,
                    "countryCount": 1,
                    "brandCount": 1,
                    "modelCount": 1,
                    "versionCount": 1,
                    "cumulativeSales": 1200,
                },
                "yearSeries": [{"time": "2026", "value": 1200}],
                "monthSeries": [{"time": "2026-03", "value": 1200}],
                "topBrands": [{"label": "VOLVO", "value": 1200}],
                "topModels": [{"label": "XC60", "value": 1200}],
                "powertrainMix": [{"label": "PHEV", "value": 1200}],
            },
            "suggestedPrompts": ["Show PHEV mix"],
            "chartLinks": [{"label": "Market Scan", "href": "/market-scan?country=Sweden"}],
        }

    monkeypatch.setattr(
        assistant_routes,
        "answer_country_question",
        fake_answer_country_question,
    )

    response = client.post(
        "/v1/assistant/country/chat",
        json={
            "country": "Sweden",
            "question": "What changed in March?",
            "history": [{"role": "user", "content": "Look at PHEV"}],
            "refresh_news": False,
            "model": "stub-model",
        },
    )

    assert response.status_code == 200
    data = response.json()
    assert captured["country"] == "Sweden"
    assert captured["history"] == [{"role": "user", "content": "Look at PHEV", "extracted_params": {}, "intent_route": None}]
    assert captured["chat_model"] == "stub-model"
    assert data["answer"]
    assert data["contextSnapshot"]["kpis"]["cumulativeSales"] == 1200
    assert data["suggestedPrompts"] == ["Show PHEV mix"]


def test_frontend_api_client_contract_paths_stay_in_sync() -> None:
    repo_root = Path(__file__).resolve().parents[4]
    api_client = repo_root / "06_AppPlatform" / "frontend" / "src" / "api" / "client.ts"
    type_index = repo_root / "06_AppPlatform" / "frontend" / "src" / "types" / "index.ts"
    country_chat_types = repo_root / "06_AppPlatform" / "frontend" / "src" / "types" / "countryChat.ts"

    api_text = api_client.read_text(encoding="utf-8")
    index_text = type_index.read_text(encoding="utf-8")
    country_chat_text = country_chat_types.read_text(encoding="utf-8")

    assert '"/market-scan/deck"' in api_text
    assert '"/analysis/query"' in api_text
    assert '"/assistant/country/chat"' in api_text
    assert "interface MarketScanDeckResponse" in index_text
    assert "interface MarketScanDeckRequest" in index_text
    assert "interface AnalysisQuery" in index_text
    assert "interface CountryChatResponse" in country_chat_text
