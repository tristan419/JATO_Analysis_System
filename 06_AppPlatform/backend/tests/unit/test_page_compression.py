import pytest
from fastapi.testclient import TestClient

from app import main
from app.api.routes import analysis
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
