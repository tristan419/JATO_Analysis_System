import threading

from fastapi import APIRouter, Depends, HTTPException, Response

from app.api.cache_headers import set_strong_json_cache_headers
from app.api.market_query_schemas import ChartTable, MarketExport, MarketQuery
from app.api.schemas import (
    AdvancedChartRequest,
    AnalysisRequest,
    AssistantAnalysisRequest,
    DetailCsvRequest,
    DetailQueryRequest,
    GroupedTimeSeriesRequest,
    ModelVersionsRequest,
    OverviewRequest,
    PositioningMapRequest,
    RvFinanceRequest,
    TimeSeriesRequest,
)
from app.core.config import (
    DASHBOARD_OVERVIEW_PREWARM_ENABLED,
    GROUPED_TIME_SERIES_PREWARM_ENABLED,
    MAX_DETAIL_PAGE_SIZE,
    MAX_EXPORT_ROWS,
    METADATA_PREWARM_ENABLED,
)
from app.core.security import UserContext, get_authenticated_user, is_admin, optional_viewer
from app.services.assistant_analysis_service import run_assistant_analysis
from app.services.market_query_export import MIME, export_chart_table, export_market_query
from app.services.market_query_service import market_query
from app.services.query_service import (
    export_detail_csv,
    get_data_freshness,
    query_analysis,
    query_advanced_chart,
    query_detail,
    query_grouped_time_series_with_cache_state,
    query_model_versions,
    query_overview_with_cache_state,
    query_positioning_map,
    query_rv_finance,
    query_time_series,
    warm_dashboard_overview_cache,
    warm_dashboard_metadata_cache,
    warm_grouped_time_series_cache,
)

router = APIRouter(prefix="/analysis", tags=["analysis"])

if GROUPED_TIME_SERIES_PREWARM_ENABLED:
    threading.Thread(target=warm_grouped_time_series_cache, daemon=True).start()
if DASHBOARD_OVERVIEW_PREWARM_ENABLED:
    threading.Thread(target=warm_dashboard_overview_cache, daemon=True).start()
if METADATA_PREWARM_ENABLED:
    threading.Thread(target=warm_dashboard_metadata_cache, daemon=True).start()


@router.post("/query")
def query(
    payload: AnalysisRequest,
    _=Depends(optional_viewer),
) -> dict:
    return query_analysis(
        filters=payload.filters,
        group_by=payload.group_by,
        metric_candidates=payload.metric_candidates,
        top_n=payload.top_n,
        prefer_precomputed=payload.prefer_precomputed,
    )


@router.post("/assistant-query")
def assistant_query(
    payload: AssistantAnalysisRequest,
    user: UserContext = Depends(get_authenticated_user),
) -> dict:
    return run_assistant_analysis(payload, user)


@router.post("/market-query")
def market_query_v2(payload: MarketQuery, user: UserContext = Depends(get_authenticated_user)) -> dict:
    if not is_admin(user.role):
        raise HTTPException(403, "Market Query V2 is limited to administrators during the pilot")
    return market_query(payload)


@router.post("/market-query/export")
def export_market_query_v2(payload: MarketExport, user: UserContext = Depends(get_authenticated_user)) -> Response:
    if not is_admin(user.role):
        raise HTTPException(403, "Market Query V2 is limited to administrators during the pilot")
    content, metadata = export_market_query(payload)
    return Response(content, media_type=metadata["mimeType"], headers={
        "Content-Disposition": f'attachment; filename="{metadata["filename"]}"',
        "Cache-Control": "private, no-store",
        "X-Ojeur-Dataset-Version": metadata["datasetVersion"],
        "X-Ojeur-Query-ID": metadata["queryId"],
    })


@router.post("/chart-xlsx")
def chart_xlsx(payload: ChartTable, _=Depends(get_authenticated_user)) -> Response:
    return Response(content=export_chart_table(payload), media_type=MIME["xlsx"], headers={
        "Content-Disposition": 'attachment; filename="OJEUR.xlsx"',
        "Cache-Control": "private, no-store",
    })


@router.post("/time-series")
def time_series(
    payload: TimeSeriesRequest,
    _=Depends(optional_viewer),
) -> dict:
    return query_time_series(
        filters=payload.filters,
        grain=payload.grain,
        top_n=payload.top_n,
    )


@router.post("/overview")
def overview(
    payload: OverviewRequest,
    response: Response,
    user=Depends(optional_viewer),
) -> dict:
    result = query_overview_with_cache_state(
        filters=payload.filters,
        prefer_precomputed=payload.prefer_precomputed,
        top_n=payload.top_n,
        cache_scope=user.role,
    )
    response.headers["X-JATO-Server-Cache"] = result.cache_state
    return result.payload


@router.get("/data-freshness")
def data_freshness(
    response: Response,
    _=Depends(optional_viewer),
) -> dict:
    payload = {"items": get_data_freshness()}
    set_strong_json_cache_headers(
        response,
        payload,
        namespace="data-freshness",
    )
    return payload


@router.post("/detail")
def detail(
    payload: DetailQueryRequest,
    _=Depends(optional_viewer),
) -> dict:
    page_size = min(max(1, int(payload.page_size)), MAX_DETAIL_PAGE_SIZE)
    return query_detail(
        filters=payload.filters,
        columns=payload.columns,
        page=payload.page,
        page_size=page_size,
        exclude_zero_sales=payload.exclude_zero_sales,
    )


@router.post("/detail-csv")
def detail_csv(
    payload: DetailCsvRequest,
    _=Depends(optional_viewer),
) -> Response:
    max_rows = min(max(1, int(payload.max_rows)), MAX_EXPORT_ROWS)
    csv_bytes = export_detail_csv(
        filters=payload.filters,
        columns=payload.columns,
        max_rows=max_rows,
        exclude_zero_sales=payload.exclude_zero_sales,
    )
    return Response(
        content=csv_bytes,
        media_type="text/csv; charset=utf-8",
        headers={
            "Content-Disposition": (
                "attachment; filename=jato_detail_preview.csv"
            ),
        },
    )


@router.post("/time-series-grouped")
def time_series_grouped(
    payload: GroupedTimeSeriesRequest,
    response: Response,
    user=Depends(optional_viewer),
) -> dict:
    result = query_grouped_time_series_with_cache_state(
        filters=payload.filters,
        grain=payload.grain,
        group_by=payload.group_by,
        share_split_by=payload.share_split_by,
        top_n=payload.top_n,
        include_others=payload.include_others,
        time_range=(
            payload.time_range.model_dump() if payload.time_range is not None else None
        ),
        cache_scope=user.role,
    )
    response.headers["X-JATO-Server-Cache"] = result.cache_state
    return result.payload


@router.post("/advanced-chart")
def advanced_chart(
    payload: AdvancedChartRequest,
    _=Depends(optional_viewer),
) -> dict:
    return query_advanced_chart(
        group=payload.group,
        chart=payload.chart,
        filters=payload.filters,
        top_n=payload.top_n,
        options=payload.options,
        time_range=(
            payload.time_range.model_dump() if payload.time_range is not None else None
        ),
    )


@router.post("/model-versions")
def model_versions(
    payload: ModelVersionsRequest,
    _=Depends(optional_viewer),
) -> dict:
    return query_model_versions(
        filters=payload.filters,
        model_name=payload.model_name,
        top_n=payload.top_n,
        time_range=(
            payload.time_range.model_dump() if payload.time_range is not None else None
        ),
    )


@router.post("/positioning-map")
def positioning_map(
    payload: PositioningMapRequest,
    _=Depends(optional_viewer),
) -> dict:
    return query_positioning_map(
        filters=payload.filters,
        target_length=payload.target_length,
        target_msrp=payload.target_msrp,
        length_range=payload.length_range,
        manual_competitors=payload.manual_competitors,
        top_n=payload.top_n,
        n_clusters=payload.n_clusters,
        time_range=(
            payload.time_range.model_dump() if payload.time_range is not None else None
        ),
    )


@router.post("/rv-finance")
def rv_finance(
    payload: RvFinanceRequest,
    _=Depends(optional_viewer),
) -> dict:
    return query_rv_finance(
        vehicles=[v.model_dump() for v in payload.vehicles],
        currency=payload.currency,
        fx_rate=payload.fx_rate,
        sensitivity_vehicle_idx=payload.sensitivity_vehicle_idx,
    )
