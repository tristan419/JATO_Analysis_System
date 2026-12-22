from types import SimpleNamespace

import pandas as pd
import pytest

from app.services import advanced_analysis_service


@pytest.fixture(autouse=True)
def clear_advanced_analysis_cache(monkeypatch: pytest.MonkeyPatch):
    advanced_analysis_service._WARMUP_RUN = False
    advanced_analysis_service.clear_advanced_analysis_cache()
    monkeypatch.setattr(advanced_analysis_service, "_load_precomputed", lambda *_, **__: None)
    monkeypatch.setattr(advanced_analysis_service, "_save_precomputed", lambda *_, **__: None)
    yield
    advanced_analysis_service._WARMUP_RUN = False
    advanced_analysis_service.clear_advanced_analysis_cache()


@pytest.mark.parametrize("country", ["CH", None, "AT"])
def test_profile_options_match_monthly_fact_without_expansion(tmp_path, monkeypatch, country):
    pytest.importorskip("duckdb")
    service = advanced_analysis_service
    source = pd.DataFrame(
        [
            ["CH", "SUV", "A", "Zero", "BEV", " AWD ", "fleet", None, 0],
            ["CH", "SUV", "A", "Zero", "BEV", " AWD ", "fleet", 5, 6],
            ["CH", "SUV", "B", "Only zero", "ICE", "fwd", "retail", 0, None],
            ["CH", "Sedan", "C", "Missing", "PHEV", None, None, None, None],
            ["DE", "Van", "D", "Other country", "HEV", None, None, 4, 2],
        ],
        columns=["country", "segment", "make", "model", "powertrain", "drive", "reg", "2026Jan", "2026Feb"],
    )
    path = tmp_path / "sales.parquet"
    source.to_parquet(path, index=False)
    columns = SimpleNamespace(
        country_value="country", segment="segment", make="make", model="model", powertrain="powertrain",
        drive_type="drive", registration_type="reg", origin=None, body_type=None, month_columns=["2026Jan", "2026Feb"],
    )
    monkeypatch.setattr(service, "_get_columns", lambda: columns)
    monkeypatch.setattr(service.repo, "list_columns", lambda: list(source.columns))
    monkeypatch.setattr(service.repo, "_resolve_dataset_path", lambda: path)
    monkeypatch.setattr(service.repo, "current_dataset_token", lambda: "profile-test")
    monthly = service.build_fact_sales_monthly(country=country)
    compact = service.build_fact_sales_monthly(country=country, profile_only=True)
    for frame in (monthly, compact):
        expected = {"Zero": ("4WD", "Business"), "Only zero": ("2WD", "Private")} if country != "AT" else {}
        if country is None:
            expected["Other country"] = ("OTHER", "Other")
        assert {row.model: (row.drive_type, row.registration_type) for row in frame.itertuples()} == expected
    assert monthly["sales"].sum() == {"CH": 11, None: 17, "AT": 0}[country]
    assert "sales" not in compact and "period" not in compact
    assert len(compact) == {"CH": 2, None: 3, "AT": 0}[country]
    result = service.list_profile_filter_options(country=country)
    monkeypatch.setattr(service, "build_fact_sales_monthly", lambda **_: monthly)
    assert result == service.list_profile_filter_options(country=country, cache_scope="reference")


def test_mutable_analysis_cache_is_separate_from_active_summaries(
    tmp_path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    active_summaries = tmp_path / "summaries"
    analysis_cache = tmp_path / "analysis-cache"
    monkeypatch.setenv("JATO_PRECOMPUTED_DIR", str(active_summaries))
    monkeypatch.setenv("JATO_ANALYSIS_CACHE_DIR", str(analysis_cache))

    assert advanced_analysis_service._precomputed_dir() == analysis_cache
    assert (
        advanced_analysis_service._precomputed_path("profile:test").parent
        == analysis_cache
    )
    assert active_summaries not in (
        advanced_analysis_service._precomputed_path("profile:test").parents
    )


def test_transfer_mart_repeated_scope_filters_are_or_filters(monkeypatch: pytest.MonkeyPatch) -> None:
    fact = pd.DataFrame(
        [
            {
                "country": "瑞典",
                "segment": "SUV-A0",
                "make": "BrandA",
                "model": "Model A",
                "powertrain": "BEV",
                "drive_type": "2WD",
                "registration_type": "Business",
                "origin": "欧系",
                "period": "2025-01",
                "sales": 80.0,
            },
            {
                "country": "瑞典",
                "segment": "SUV-A0",
                "make": "BrandB",
                "model": "Model B",
                "powertrain": "PHEV",
                "drive_type": "4WD",
                "registration_type": "Private",
                "origin": "欧系",
                "period": "2025-01",
                "sales": 40.0,
            },
            {
                "country": "瑞典",
                "segment": "SUV-A0",
                "make": "BrandC",
                "model": "Model C",
                "powertrain": "ICE",
                "drive_type": "2WD",
                "registration_type": "Business",
                "origin": "日系",
                "period": "2025-01",
                "sales": 500.0,
            },
            {
                "country": "瑞典",
                "segment": "SUV-A0",
                "make": "BrandA",
                "model": "Model A",
                "powertrain": "BEV",
                "drive_type": "2WD",
                "registration_type": "Business",
                "origin": "欧系",
                "period": "2026-01",
                "sales": 80.0,
            },
            {
                "country": "瑞典",
                "segment": "SUV-A0",
                "make": "BrandB",
                "model": "Model B",
                "powertrain": "PHEV",
                "drive_type": "4WD",
                "registration_type": "Private",
                "origin": "欧系",
                "period": "2026-01",
                "sales": 70.0,
            },
            {
                "country": "瑞典",
                "segment": "SUV-A0",
                "make": "BrandC",
                "model": "Model C",
                "powertrain": "ICE",
                "drive_type": "2WD",
                "registration_type": "Business",
                "origin": "日系",
                "period": "2026-01",
                "sales": 800.0,
            },
        ]
    )

    monkeypatch.setattr(advanced_analysis_service, "build_fact_sales_monthly", lambda **_: fact.copy())

    result = advanced_analysis_service.compute_transfer_mart(
        country="瑞典",
        target_period="2026-01",
        base_period="2025-01",
        scope_filters=[
            {"dim": "powertrain", "value": "BEV"},
            {"dim": "powertrain", "value": "PHEV"},
        ],
        top_n=10,
    )

    assert result["scope_summary"]["total_sales_base"] == pytest.approx(120.0)
    assert result["scope_summary"]["total_sales_tgt"] == pytest.approx(150.0)
    assert {row["model"] for row in result["models"]} == {"Model A", "Model B"}
    assert result["winners"][0]["model"] == "Model B"
    assert result["losers"][0]["model"] == "Model A"


@pytest.mark.parametrize("mode", ["month", "ytd", "rolling12"])
def test_transfer_trends_keep_monthly_scope_and_missing_models(monkeypatch, mode):
    fact = pd.DataFrame(
        [
            ("A", "2025-01", 2), ("A", "2025-01", 3), ("B", "2025-01", 5),
            ("B", "2025-02", 0), ("A", "2026-01", 10),
            ("A", "2026-02", 3), ("B", "2026-02", 9),
        ], columns=["model", "period", "sales"],
    )
    fact["powertrain"] = "BEV"
    fact.loc[len(fact)] = ["C", "2026-02", 500, "ICE"]
    monkeypatch.setattr(advanced_analysis_service, "build_fact_sales_monthly", lambda **_: fact)
    monkeypatch.setattr(advanced_analysis_service.repo, "current_dataset_token", lambda: "monthly")
    result = advanced_analysis_service.compute_transfer_mart(
        country="瑞典", base_period="2025-02", target_period="2026-02", sales_mode=mode,
        scope_filters=[{"dim": "powertrain", "value": "BEV"}],
    )
    momentum = {row["model"]: row["recent_shares"] for row in result["momentum"]}
    assert momentum == {"A": [0.5, 0, 1, 0.25], "B": [0.5, 0, 0, 0.75]}
    for row in result["model_timeseries"]:
        assert [v["share"] for v in row["shares"]] == [v * 100 for v in momentum[row["model"]]]
    assert [row["share"] for row in result["powertrain_timeseries"]] == [1, 0, 1, 1]


def test_transfer_comparison_keeps_intermediate_channels_only_in_trends(monkeypatch):
    service = advanced_analysis_service
    fact = pd.DataFrame(
        [
            ("A", "2025-01", "Business", "2WD", "BEV", "EU", 10),
            ("A", "2025-08", "Private", "4WD", "PHEV", "Asia", 40),
            ("B", "2025-08", "Private", "4WD", "PHEV", "Asia", 60),
            ("A", "2026-01", "Business", "2WD", "BEV", "EU", 20),
        ],
        columns=["model", "period", "registration_type", "drive_type", "powertrain", "origin", "sales"],
    )
    monkeypatch.setattr(service, "build_fact_sales_monthly", lambda **_: fact)
    monkeypatch.setattr(service.repo, "current_dataset_token", lambda: "comparison")
    scope = dict(country="瑞士", base_period="2025-01", target_period="2026-01", sales_mode="month")
    transfer = service.compute_transfer_mart(**scope)
    assert transfer["channel_drive_heatmap"] == [{"channel": "Business", "drive": "2WD", "net_shift": 10}]
    assert transfer["powertrain_origin_breakdown"] == [
        {"powertrain": "BEV", "origin": "EU", "sales": 20, "shift": 10},
    ]
    assert transfer["channel_timeseries"][1] == {"period": "2025-08", "channel": "Private", "volume": 100}
    assert transfer["model_timeseries"][0]["shares"][1] == {"period": "2025-08", "share": 40}

    rivals = service.compute_competitor_set(target_model="A", **scope)
    assert rivals["scope_model_count"] == 1
    assert [(row["period"], row["volume"]) for row in rivals["model_channel_timeseries"]] == [
        ("2025-01", 10), ("2025-08", 40), ("2026-01", 20),
    ]


def test_list_available_countries_uses_active_dataset_options(monkeypatch: pytest.MonkeyPatch) -> None:
    class StubColumns:
        country_value = "国家"

    monkeypatch.setattr(advanced_analysis_service, "_get_columns", lambda: StubColumns())
    monkeypatch.setattr(
        advanced_analysis_service.repo,
        "load_distinct_options",
        lambda column, filters: ["奥地利", "瑞典"] if column == "国家" and filters == {} else [],
    )

    result = advanced_analysis_service.list_available_countries()

    assert result == {"countries": ["奥地利", "瑞典"]}


def test_transfer_mart_cache_key_uses_stable_params_dataset_and_scope(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    keys: list[str] = []
    dataset_token = "dataset-a"

    def current_dataset_token() -> str:
        return dataset_token

    def cached_or_compute(key, compute_fn, ttl=advanced_analysis_service._CACHE_TTL_SECONDS):
        keys.append(key)
        return {"cache_key": key}

    monkeypatch.setattr(advanced_analysis_service.repo, "current_dataset_token", current_dataset_token)
    monkeypatch.setattr(advanced_analysis_service, "_cached_or_compute", cached_or_compute)

    first = advanced_analysis_service.compute_transfer_mart(
        country="瑞典",
        target_period="2026-01",
        time_range={"start": "2025-01", "end": "2026-01"},
        fuel_types=["ICE", "BEV"],
        segments=["SUV-B", "SUV-A"],
        scope_filters=[
            {"dim": "powertrain", "value": "ICE"},
            {"dim": "segment", "value": "SUV-B"},
            {"dim": "powertrain", "value": "BEV"},
            {"dim": "powertrain", "value": "BEV"},
        ],
        cache_scope="viewer",
    )
    reordered = advanced_analysis_service.compute_transfer_mart(
        country="瑞典",
        target_period="2026-01",
        time_range={"end": "2026-01", "start": "2025-01"},
        fuel_types=["BEV", "ICE"],
        segments=["SUV-A", "SUV-B"],
        scope_filters=[
            {"dim": "segment", "value": "SUV-B"},
            {"dim": "powertrain", "value": "BEV"},
            {"dim": "powertrain", "value": "ICE"},
        ],
        cache_scope="viewer",
    )
    dataset_token = "dataset-b"
    new_dataset = advanced_analysis_service.compute_transfer_mart(
        country="瑞典",
        target_period="2026-01",
        time_range={"start": "2025-01", "end": "2026-01"},
        fuel_types=["BEV", "ICE"],
        segments=["SUV-A", "SUV-B"],
        scope_filters=[
            {"dim": "segment", "value": "SUV-B"},
            {"dim": "powertrain", "value": "BEV"},
            {"dim": "powertrain", "value": "ICE"},
        ],
        cache_scope="viewer",
    )
    new_scope = advanced_analysis_service.compute_transfer_mart(
        country="瑞典",
        target_period="2026-01",
        time_range={"start": "2025-01", "end": "2026-01"},
        fuel_types=["BEV", "ICE"],
        segments=["SUV-A", "SUV-B"],
        scope_filters=[
            {"dim": "segment", "value": "SUV-B"},
            {"dim": "powertrain", "value": "BEV"},
            {"dim": "powertrain", "value": "ICE"},
        ],
        cache_scope="admin",
    )

    assert first["cache_key"] == reordered["cache_key"]
    assert new_dataset["cache_key"] != first["cache_key"]
    assert new_scope["cache_key"] != new_dataset["cache_key"]
    assert len(keys) == 4


def test_warmup_cache_uses_env_configured_workload(monkeypatch: pytest.MonkeyPatch) -> None:
    profile_calls: list[dict[str, str | None]] = []
    transfer_calls: list[dict[str, str | int | None]] = []
    competitor_calls: list[dict[str, str | int | None]] = []

    def profile_options(country: str | None = None, cache_scope: str | None = None):
        profile_calls.append({"country": country, "cache_scope": cache_scope})
        return {"options": {}}

    def transfer_mart(
        country: str | None = None,
        sales_mode: str = "month",
        top_n: int = 25,
        cache_scope: str | None = None,
        **_: object,
    ):
        transfer_calls.append({
            "country": country,
            "sales_mode": sales_mode,
            "top_n": top_n,
            "cache_scope": cache_scope,
        })
        return {"models": []}

    def competitor_set(
        country: str | None = None,
        sales_mode: str = "month",
        top_n: int = 12,
        cache_scope: str | None = None,
        **_: object,
    ):
        competitor_calls.append({
            "country": country,
            "sales_mode": sales_mode,
            "top_n": top_n,
            "cache_scope": cache_scope,
        })
        return {"competitors": []}

    monkeypatch.setattr(advanced_analysis_service, "list_profile_filter_options", profile_options)
    monkeypatch.setattr(advanced_analysis_service, "compute_transfer_mart", transfer_mart)
    monkeypatch.setattr(advanced_analysis_service, "compute_competitor_set", competitor_set)
    monkeypatch.setenv("APP_ADVANCED_ANALYSIS_WARMUP_COUNTRIES", "瑞典,德国,瑞典")
    monkeypatch.setenv("APP_ADVANCED_ANALYSIS_WARMUP_SCOPES", "viewer,admin,viewer")
    monkeypatch.setenv("APP_ADVANCED_ANALYSIS_WARMUP_SALES_MODES", "month,ytd,bad")
    monkeypatch.setenv("APP_ADVANCED_ANALYSIS_WARMUP_TOP_N", "7")
    monkeypatch.setenv("APP_ADVANCED_ANALYSIS_WARMUP_PROFILE_OPTIONS", "true")
    monkeypatch.setenv("APP_ADVANCED_ANALYSIS_WARMUP_COMPETITOR_SET", "true")
    monkeypatch.setattr(advanced_analysis_service, "_WARMUP_RUN", False)

    result = advanced_analysis_service.warmup_cache()

    assert result == {"warmed": 20, "failed": 0, "countries": 2, "scopes": 2, "salesModes": 2}
    assert len(profile_calls) == 4
    assert len(transfer_calls) == 8
    assert len(competitor_calls) == 8
    assert {call["cache_scope"] for call in transfer_calls} == {"viewer", "admin"}
    assert {call["sales_mode"] for call in transfer_calls} == {"month", "ytd"}
    assert all(call["top_n"] == 7 for call in transfer_calls)
    assert all(call["top_n"] == 7 for call in competitor_calls)
    assert advanced_analysis_service.warmup_cache() == {"warmed": 0, "failed": 0}


def test_profiles_preserve_weighting_missing_spec_fallback_and_zero_emissions():
    fact = pd.DataFrame([
        ("A", "base", 5, 200, 12, "Alpha"),
        ("A", "target", 1, 0, 0, "Alpha"),
        ("B", "target", -3, 300, 10, "Beta"),
        ("A", "target", 3, None, 4, "Other"),
        ("B", "target", 0, 500, 20, "Beta"),
    ], columns=["model", "period", "sales", "msrp", "co2_emission", "make"],
        index=[9, 12, 24, 27, 40])
    profiles = advanced_analysis_service._dominant_model_profiles(fact, "base", "target")
    assert profiles["A"] == {"msrp": 200, "co2_emission": 3, "make": "Other"}
    assert profiles["B"] == {"msrp": 400, "co2_emission": 15, "make": "Beta"}


def test_competitor_set_returns_product_battlefield_and_channel_series(monkeypatch: pytest.MonkeyPatch) -> None:
    fact = pd.DataFrame(
        [
            ("瑞典", "SUV-A0", "BrandA", "Target", "BEV", "SUV", "2WD", "Business", "欧系", "2025-01", 50.0),
            ("瑞典", "SUV-A0", "BrandA", "Target", "BEV", "SUV", "2WD", "Private", "欧系", "2025-01", 50.0),
            ("瑞典", "SUV-A0", "BrandB", "Donor", "BEV", "SUV", "2WD", "Business", "欧系", "2025-01", 100.0),
            ("瑞典", "SUV-A0", "BrandB", "Donor", "BEV", "SUV", "2WD", "Private", "欧系", "2025-01", 100.0),
            ("瑞典", "SUV-A0", "BrandA", "Target", "BEV", "SUV", "2WD", "Business", "欧系", "2026-01", 90.0),
            ("瑞典", "SUV-A0", "BrandA", "Target", "BEV", "SUV", "2WD", "Private", "欧系", "2026-01", 80.0),
            ("瑞典", "SUV-A0", "BrandB", "Donor", "BEV", "SUV", "2WD", "Business", "欧系", "2026-01", 60.0),
            ("瑞典", "SUV-A0", "BrandB", "Donor", "BEV", "SUV", "2WD", "Private", "欧系", "2026-01", 70.0),
        ],
        columns=[
            "country",
            "segment",
            "make",
            "model",
            "powertrain",
            "body_type",
            "drive_type",
            "registration_type",
            "origin",
            "period",
            "sales",
        ],
    )

    monkeypatch.setattr(advanced_analysis_service, "build_fact_sales_monthly", lambda **_: fact.copy())

    result = advanced_analysis_service.compute_competitor_set(
        country="瑞典",
        target_period="2026-01",
        base_period="2025-01",
        target_model="Target",
        top_n=5,
    )

    assert result["target_model"] == "Target"
    assert result["competitors"][0]["model"] == "Donor"
    assert result["competitors"][0]["role"] == "likely_source"
    assert result["battle_flows"][0]["source"] == "Donor"
    assert result["battle_flows"][0]["target"] == "Target"
    assert result["model_channel_timeseries"]
    assert {row["channel"] for row in result["model_channel_timeseries"] if row["model"] == "Target"} == {"Business", "Private"}


def test_competitor_set_supports_missing_target_profile_filters(monkeypatch: pytest.MonkeyPatch) -> None:
    fact = pd.DataFrame(
        [
            ("瑞典", "SUV-A0", "BrandA", "A", "BEV", "SUV", "2WD", "Business", "欧系", "2025-01", 40.0),
            ("瑞典", "SUV-A", "BrandB", "B", "BEV", "SUV", "4WD", "Private", "欧系", "2025-01", 80.0),
            ("瑞典", "SUV-B", "BrandC", "C", "ICE", "SUV", "2WD", "Business", "日系", "2025-01", 500.0),
            ("瑞典", "SUV-A0", "BrandA", "A", "BEV", "SUV", "2WD", "Business", "欧系", "2026-01", 70.0),
            ("瑞典", "SUV-A", "BrandB", "B", "BEV", "SUV", "4WD", "Private", "欧系", "2026-01", 70.0),
            ("瑞典", "SUV-B", "BrandC", "C", "ICE", "SUV", "2WD", "Business", "日系", "2026-01", 600.0),
        ],
        columns=[
            "country",
            "segment",
            "make",
            "model",
            "powertrain",
            "body_type",
            "drive_type",
            "registration_type",
            "origin",
            "period",
            "sales",
        ],
    )

    monkeypatch.setattr(advanced_analysis_service, "build_fact_sales_monthly", lambda **_: fact.copy())

    result = advanced_analysis_service.compute_competitor_set(
        country="瑞典",
        target_period="2026-01",
        base_period="2025-01",
        scope_filters=[
            {"dim": "segment", "value": "SUV-A0"},
            {"dim": "segment", "value": "SUV-A"},
            {"dim": "powertrain", "value": "BEV"},
        ],
        target_model=None,
        top_n=5,
    )

    assert result["analysis_mode"] == "profile"
    assert result["target_model"].startswith("Profile:")
    assert {row["model"] for row in result["competitors"]} == {"A", "B"}
    assert {row["model"] for row in result["model_channel_timeseries"]} >= {result["target_model"]}
    assert all(row["model"] != "C" for row in result["competitors"])


def test_competitor_set_uses_product_specs_as_match_fields(monkeypatch: pytest.MonkeyPatch) -> None:
    fact = pd.DataFrame(
        [
            ("瑞典", "SUV-A0", "BrandA", "Close", "BEV", "SUV", "2WD", "Private", "欧系", 4430.0, 36000.0, 430.0, 60.0, "2025-01", 100.0),
            ("瑞典", "SUV-A0", "BrandB", "Far", "BEV", "SUV", "2WD", "Private", "欧系", 4900.0, 52000.0, 250.0, 80.0, "2025-01", 100.0),
            ("瑞典", "SUV-A0", "BrandA", "Close", "BEV", "SUV", "2WD", "Private", "欧系", 4430.0, 36000.0, 430.0, 60.0, "2026-01", 150.0),
            ("瑞典", "SUV-A0", "BrandB", "Far", "BEV", "SUV", "2WD", "Private", "欧系", 4900.0, 52000.0, 250.0, 80.0, "2026-01", 110.0),
        ],
        columns=[
            "country",
            "segment",
            "make",
            "model",
            "powertrain",
            "body_type",
            "drive_type",
            "registration_type",
            "origin",
            "length_mm",
            "msrp",
            "ev_range",
            "battery_kwh",
            "period",
            "sales",
        ],
    )

    monkeypatch.setattr(advanced_analysis_service, "build_fact_sales_monthly", lambda **_: fact.copy())

    result = advanced_analysis_service.compute_competitor_set(
        country="瑞典",
        target_period="2026-01",
        base_period="2025-01",
        scope_filters=[
            {"dim": "segment", "value": "SUV-A0"},
            {"dim": "powertrain", "value": "BEV"},
        ],
        profile_specs={"length_mm": 4420.0, "msrp": 36500.0, "ev_range": 420.0, "battery_kwh": 61.0},
        target_model=None,
        top_n=5,
    )

    assert result["analysis_mode"] == "profile"
    assert result["competitors"][0]["model"] == "Close"
    close = next(row for row in result["competitors"] if row["model"] == "Close")
    far = next(row for row in result["competitors"] if row["model"] == "Far")
    assert close["similarity_score"] > far["similarity_score"]
    assert {"length_mm", "msrp", "ev_range"} <= {item["field"] for item in close["match_evidence"]}
