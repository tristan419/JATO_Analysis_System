from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from app import main
from app.api.routes import advanced_analysis, analysis, market_scan
from app.services.query_service import DashboardOverviewQueryResult


@pytest.mark.parametrize("encoding", ["gzip, deflate, br", "identity", "br, gzip;q=0"])
def test_page_response_negotiation(monkeypatch, encoding):
    monkeypatch.setattr(main, "AUTH_REQUIRED", False)
    payload = {"rows": ["anonymous dashboard row"] * 1000}
    monkeypatch.setattr(
        analysis, "query_overview_with_cache_state",
        lambda **kwargs: DashboardOverviewQueryResult(payload=payload, cache_state="MEMORY"),
    )
    response = TestClient(main.app).post(
        "/v1/analysis/overview", json={}, headers={"Accept-Encoding": encoding},
    )
    assert response.status_code == 200
    assert response.json() == payload
    assert response.headers["cache-control"] == "no-store"
    assert response.headers["x-jato-server-cache"] == "MEMORY"
    if encoding == "gzip, deflate, br":
        assert response.headers["content-encoding"] == "gzip"
        assert "Accept-Encoding" in response.headers["vary"]
        assert int(response.headers["content-length"]) < len(response.content) // 5
    else:
        assert "content-encoding" not in response.headers


@pytest.mark.parametrize("method,path", [
    ("GET", "/market-scan/swiss-regions"),
    ("POST", "/market-scan/swiss-regions/query"),
    ("POST", "/market-scan/hero-product-deck"),
    ("POST", "/advanced-analysis/transfer-mart"),
    ("POST", "/advanced-analysis/competitor-set"),
])
def test_analysis_reads_preserve_payload_and_cache_policy(monkeypatch, method, path):
    monkeypatch.setattr(main, "AUTH_REQUIRED", False)
    monkeypatch.setitem(main.app.dependency_overrides, market_scan.get_db_session, lambda: None)
    monkeypatch.setitem(main.app.dependency_overrides, market_scan.get_authenticated_user,
                        lambda: SimpleNamespace(name="test", role="viewer"))
    monkeypatch.setattr(market_scan, "validate_country_access", lambda *_: None)
    payload = {"rows": ["Zürich · 瑞士"] * 1000}
    monkeypatch.setattr(market_scan, "read_swiss_regions", lambda *args, **kwargs: payload)
    monkeypatch.setattr(market_scan, "query_hero_product_deck", lambda **kwargs: payload)
    monkeypatch.setattr(advanced_analysis, "compute_transfer_mart", lambda **kwargs: payload)
    monkeypatch.setattr(advanced_analysis, "compute_competitor_set", lambda **kwargs: payload)
    client = TestClient(main.app)
    for encoding in ("gzip", "gzip;q=0"):
        response = client.request(method, "/v1" + path, headers={"Accept-Encoding": encoding},
                                  json={} if method == "POST" else None)
        assert response.status_code == 200
        assert response.json() == payload
        assert response.headers["cache-control"] == ("private, no-store" if "swiss-regions" in path else "no-store")
        assert response.headers.get("content-encoding") == ("gzip" if encoding == "gzip" else None)


def test_small_and_unrelated_responses_stay_uncompressed(monkeypatch):
    monkeypatch.setattr(main, "AUTH_REQUIRED", False)
    monkeypatch.setattr(
        analysis, "query_overview_with_cache_state",
        lambda **kwargs: DashboardOverviewQueryResult(payload={"rows": []}, cache_state="MISS"),
    )
    monkeypatch.setattr(analysis, "query_time_series", lambda **kwargs: {"rows": ["x"] * 5000})
    client = TestClient(main.app, headers={"Accept-Encoding": "gzip"})
    for path in ("/v1/analysis/overview", "/v1/analysis/time-series"):
        response = client.post(path, json={})
        assert response.status_code == 200
        assert "content-encoding" not in response.headers
