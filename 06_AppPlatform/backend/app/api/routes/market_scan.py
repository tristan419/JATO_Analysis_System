from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Query, Response

from app.api.schemas import (
    HeroProductDeckRequest,
    HeroProductPriceOverrideRequest,
    HeroProductSpecOverrideRequest,
    MarketScanDeckRequest,
    PositioningPricingDeckRequest,
    VersionComparisonDeckRequest,
)
from app.core.security import UserContext, get_authenticated_user, is_admin, optional_viewer, require_min_role, validate_country_access
from app.db.session import get_db_session
from sqlalchemy.orm import Session
from app.services.customer_insight_service import (
    query_nordic_customer_deck,
    query_nordic_hev_customer_deck,
)
from app.services.hero_product_analysis_service import (
    query_hero_product_deck,
    upsert_hero_product_price_override,
    upsert_hero_product_spec_override,
)
from app.services.market_scan_service import (
    query_market_scan_deck,
    query_ranking_trend,
    query_positioning_pricing_deck,
    query_version_comparison_deck,
)
from app.services.swiss_regions import MapNote, change_map_note, read_map_notes, read_planned_dealers, read_swiss_regions

router = APIRouter(prefix="/market-scan", tags=["market-scan"])


@router.post("/swiss-regions/query")
@router.get("/swiss-regions")
def swiss_regions(
    response: Response,
    filters: dict[str, list[str]] | None = None,
    by_make: bool = False,
    share_period: str | None = None,
    share_start: str | None = None,
    share_canton: str | None = None,
    mix_canton: str | None = None,
    mix_models: bool = False,
    spike_period: str | None = None,
    spike_group: Literal["segment", "version"] = "segment",
    spike_vehicle: Literal["cars", "lcv", "bev", "deck", "all"] = "cars",
    user: UserContext = Depends(get_authenticated_user),
    session: Session = Depends(get_db_session),
) -> dict:
    validate_country_access(session, user.name, user.role, "CH")
    response.headers["Cache-Control"] = "private, no-store"
    data = read_swiss_regions(filters, by_make=by_make, share_period=share_period,
                              share_start=share_start, share_canton=share_canton,
                              mix_canton=mix_canton, mix_models=mix_models, spike_period=spike_period,
                              spike_group=spike_group, spike_vehicle=spike_vehicle)
    if spike_period is None and filters is None and not by_make and share_period is None and mix_canton is None and (is_admin(user.role) or user.role == "editor"):
        data["mapNotes"] = read_map_notes(user.name)
        sites = read_planned_dealers()
        if sites:
            data["plannedDealers"] = sites
    return data


def _map_note_owner(
    response: Response,
    user: UserContext = Depends(get_authenticated_user),
    session: Session = Depends(get_db_session),
) -> str:
    validate_country_access(session, user.name, user.role, "CH")
    if not (is_admin(user.role) or user.role == "editor"):
        raise HTTPException(403, "Editor access required")
    response.headers["Cache-Control"] = "private, no-store"
    return user.name


@router.post("/swiss-regions/notes")
def save_map_note(note: MapNote, owner: str = Depends(_map_note_owner)) -> list[dict]:
    return change_map_note(owner, note.id, note)


@router.delete("/swiss-regions/notes/{note_id}")
def delete_map_note(note_id: str, owner: str = Depends(_map_note_owner)) -> list[dict]:
    return change_map_note(owner, note_id, None)


@router.post("/deck")
def market_scan_deck(
    payload: MarketScanDeckRequest,
    _=Depends(optional_viewer),
) -> dict:
    return query_market_scan_deck(
        country=payload.country,
        target_period=payload.target_period,
        time_range=payload.time_range,
        fuel_types=payload.fuel_types,
        trend_window_months=payload.trend_window_months,
        origin_window_months=payload.origin_window_months,
        body_window_months=payload.body_window_months,
        ranking_limit=payload.ranking_limit,
        drilldown_segments=payload.drilldown_segments,
        body_types=payload.body_types,
        view=payload.view,
    )


@router.post("/positioning-pricing-deck")
def positioning_pricing_deck(
    payload: PositioningPricingDeckRequest,
    _=Depends(optional_viewer),
) -> dict:
    return query_positioning_pricing_deck(
        country=payload.country,
        target_period=payload.target_period,
        time_range=payload.time_range,
        fuel_types=payload.fuel_types,
        sales_mode=payload.sales_mode,
        top_n=payload.top_n,
        msrp_min=payload.msrp_min,
        msrp_max=payload.msrp_max,
        length_min=payload.length_min,
        length_max=payload.length_max,
        price_band_size=payload.price_band_size,
    )


@router.post("/version-comparison-deck")
def version_comparison_deck(
    payload: VersionComparisonDeckRequest,
    response: Response,
    _=Depends(optional_viewer),
) -> dict:
    result = query_version_comparison_deck(
        country=payload.country,
        target_period=payload.target_period,
        time_range=payload.time_range,
        fuel_types=payload.fuel_types,
        sales_mode=payload.sales_mode,
        comparison_mode=payload.comparison_mode,
        segment=payload.segment,
        models=payload.models,
        refill_models=payload.refill_models,
        msrp_min=payload.msrp_min,
        msrp_max=payload.msrp_max,
        price_band_size=payload.price_band_size,
        body_type=payload.body_type,
        drive_types=payload.drive_types,
        segments=payload.segments,
        length_min=payload.length_min,
        length_max=payload.length_max,
    )
    cache_state = (result.get("metadata") or {}).get("serverCache")
    if cache_state:
        response.headers["X-JATO-Server-Cache"] = str(cache_state)
    return result


@router.post("/hero-product-deck")
def hero_product_deck(
    payload: HeroProductDeckRequest,
    _=Depends(optional_viewer),
) -> dict:
    return query_hero_product_deck(
        countries=payload.countries,
        price_country=payload.price_country,
        tracking_country=payload.tracking_country,
        target_period=payload.target_period,
        time_range=payload.time_range,
        sales_mode=payload.sales_mode,
        segment=payload.segment,
        fuel_type=payload.fuel_type,
        fuel_types=payload.fuel_types,
        price_source=payload.price_source,
        top_n=payload.top_n,
        ranking_limit=payload.ranking_limit,
        country_limit=payload.country_limit,
        trend_window_months=payload.trend_window_months,
        country_rank_scope=payload.country_rank_scope,
        top_models=payload.top_models,
        hero_models=payload.hero_models,
    )


@router.patch("/hero-product-price")
def patch_hero_product_price(
    payload: HeroProductPriceOverrideRequest,
    session: Session = Depends(get_db_session),
    user: UserContext = Depends(require_min_role("editor")),
) -> dict:
    return {
        "item": upsert_hero_product_price_override(
            session,
            payload.model_dump(),
            updated_by=user.name,
        )
    }


@router.patch("/hero-product-spec")
def patch_hero_product_spec(
    payload: HeroProductSpecOverrideRequest,
    session: Session = Depends(get_db_session),
    user: UserContext = Depends(require_min_role("editor")),
) -> dict:
    return {
        "item": upsert_hero_product_spec_override(
            session,
            payload.model_dump(),
            updated_by=user.name,
        )
    }


@router.get("/ranking-trend")
def ranking_trend(
    country: str = Query(...),
    brand: str = Query(default=""),
    model: str | None = Query(default=None),
    segment: str | None = Query(default=None),
    body_type: str | None = Query(default=None),
    origin: str | None = Query(default=None),
    panel_fuel: str | None = Query(default=None),
    target_period: str | None = Query(default=None, pattern=r"^\d{4}-(0[1-9]|1[0-2])$"),
    source_table: str = Query(default="monthly_brand_ranking"),
    fuel_types: list[str] | None = Query(default=None),
    msrp_min: float | None = Query(default=None),
    msrp_max: float | None = Query(default=None),
    length_min: float | None = Query(default=None),
    length_max: float | None = Query(default=None),
    sort_by: str = Query(default="sales"),
    peers: list[str] | None = Query(default=None, max_length=100),
    _=Depends(optional_viewer),
) -> dict:
    if not brand.strip() and not (model or "").strip():
        raise HTTPException(status_code=422, detail="A brand or model is required.")
    return query_ranking_trend(
        country=country,
        brand=brand,
        model=model,
        segment=segment,
        body_type=body_type,
        origin=origin,
        panel_fuel=panel_fuel,
        target_period=target_period,
        source_table=source_table,
        fuel_types=fuel_types,
        msrp_min=msrp_min,
        msrp_max=msrp_max,
        length_min=length_min,
        length_max=length_max,
        sort_by=sort_by,
        peers=peers,
    )


@router.get("/nordic-customer-deck")
def nordic_customer_deck(
    mode: Literal["benchmark", "forum_live"] = "benchmark",
    countries: list[str] | None = Query(default=None),
    _=Depends(optional_viewer),
) -> dict:
    return query_nordic_customer_deck(mode=mode, country_codes=countries)


@router.get("/nordic-hev-customer-deck")
def nordic_hev_customer_deck(
    mode: Literal["benchmark", "forum_live"] = "benchmark",
    countries: list[str] | None = Query(default=None),
    _=Depends(optional_viewer),
) -> dict:
    return query_nordic_hev_customer_deck(mode=mode, country_codes=countries)
