"""One bounded read of the same results the Dashboard uses."""

import hashlib
import json

from fastapi import HTTPException

from app.api.schemas import AssistantAnalysisRequest
from app.core.security import ROLE_LEVEL, UserContext, is_admin
from app.copilot_governance.semantic_layer import resolve_powertrain_filter
from app.infra.parquet_repository import current_dataset_token
from app.services import query_service as query
from app.services.country_service import to_display_country


def _invalid(code: str, field: str, **details: object) -> HTTPException:
    return HTTPException(422, detail={"code": code, "field": field, **details})


def _month_index(value: object) -> int | None:
    parsed = query._parse_time_label(value)
    if parsed and parsed[0] == "month" and parsed[2] is not None:
        return parsed[1] * 12 + parsed[2] - 1
    return None


def _month_label(index: int) -> str:
    year, month = divmod(index, 12)
    return f"{year:04d}-{month + 1:02d}"


def _resolve_choice(field: str, column: str, value: str, filters: dict[str, list[str]]) -> str:
    normalized = " ".join(value.casefold().split())
    options = query.filters_options(column, filters)["options"]
    matches = [option for option in options if " ".join(option.casefold().split()) == normalized]
    if len(matches) != 1:
        raise _invalid(
            "ambiguous_value" if matches else "unavailable_value",
            field, value=value, matches=matches[:5],
        )
    return matches[0]


def _field(field: str, candidates: list[str], columns: list[str]) -> str:
    column = query._resolve_existing_column(candidates, columns)
    if column is None:
        raise _invalid("field_unavailable", field)
    return column


def run_assistant_analysis(
    payload: AssistantAnalysisRequest, user: UserContext, *, dashboard_reader: bool = False,
) -> dict:
    if dashboard_reader:
        if user.role not in ROLE_LEVEL:
            raise HTTPException(403, detail="The linked Ojeur account cannot read Dashboard analytics")
    elif not is_admin(user.role):
        raise HTTPException(403, detail="Assistant analytics pilot requires an administrator")
    return query_assistant_analysis(**payload.model_dump(), cache_scope=user.role)


def query_assistant_analysis(
    *,
    intent: str,
    countries: list[str],
    time_range: dict[str, str] | None,
    model: str | None,
    powertrain: str | None,
    registration_type: str | None,
    chart: str | None,
    cache_scope: str,
) -> dict:
    if intent == "model_trend" and not model:
        raise _invalid("required_filter", "model")
    if model and intent != "model_trend":
        raise _invalid("unsupported_filter", "model")
    if (intent == "existing_chart") != bool(chart):
        raise _invalid("required_filter" if intent == "existing_chart" else "unsupported_filter", "chart")
    resolved_powertrain = resolve_powertrain_filter(powertrain) if powertrain else None
    if powertrain and resolved_powertrain is None:
        raise _invalid("clarify_powertrain", "powertrain", choices=["BEV", "PHEV", "HEV", "MHEV", "ICE"])

    dataset_token = current_dataset_token()
    columns = query.metadata_columns()
    country_field = _field("countries", query.COUNTRY_CANDIDATES, columns)
    freshness: dict[str, list[tuple[str, int]]] = {}
    for item in query.get_data_freshness():
        name = str(item["country"])
        month = _month_index(item["latestMonth"])
        if month is not None:
            freshness.setdefault(to_display_country(name).casefold(), []).append((name, month))
    latest: dict[str, int] = {}
    for country in countries:
        matches = freshness.get(to_display_country(country).casefold(), [])
        if len(matches) != 1:
            raise _invalid("ambiguous_country" if matches else "country_unavailable", "countries", value=country)
        name, month = matches[0]
        latest[name] = month
    if (intent == "country_comparison" and len(latest) < 2) or (
        intent != "country_comparison" and len(latest) != 1
    ):
        raise _invalid("country_count", "countries", expected="2–5" if intent == "country_comparison" else "1")

    common_end = min(latest.values())
    coverage = {country: _month_label(latest[country]) for country in sorted(latest)}
    months = {index for column in query._month_columns(columns) if (index := _month_index(column)) is not None}
    if not months:
        raise _invalid("field_unavailable", "time_range")
    start = _month_index(time_range["start"]) if time_range else max(min(months), common_end - 11)
    end = _month_index(time_range["end"]) if time_range else common_end
    if start is None or end is None or not 0 <= end - start < 36:
        raise _invalid("invalid_period", "time_range", maxMonths=36)
    if end > common_end or not months.issuperset(range(start, end + 1)):
        raise _invalid("period_unavailable", "time_range", latestCommonMonth=_month_label(common_end), coverage=coverage)
    period = {"start": _month_label(start), "end": _month_label(end)}

    filters = {country_field: sorted(latest)}
    group_by = country_field
    if model:
        group_by = _field("model", ["车型规整", *query.MODEL_CANDIDATES], columns)
        filters[group_by] = [_resolve_choice("model", group_by, model, filters)]
    if resolved_powertrain:
        column = _field("powertrain", query.POWERTRAIN_CANDIDATES, columns)
        filters[column] = [_resolve_choice("powertrain", column, resolved_powertrain, filters)]
    if registration_type:
        column = _field("registration_type", ["Registration type"], columns)
        filters[column] = [_resolve_choice("registration_type", column, registration_type, filters)]

    if chart == "powertrain_mix":
        _field("powertrain", query.POWERTRAIN_CANDIDATES, columns)
        path = "/v1/analysis/advanced-chart"
        request = {"group": "market_structure", "chart": chart, "filters": filters, "top_n": 20, "time_range": period}
        result = query.query_advanced_chart(**request)
    else:
        path = "/v1/analysis/time-series-grouped"
        request = {"filters": filters, "group_by": group_by, "grain": "month", "time_range": period, "top_n": 10, "include_others": False}
        result = query.query_grouped_time_series(**request, cache_scope=cache_scope)

    if current_dataset_token() != dataset_token:
        raise HTTPException(409, detail={"code": "dataset_changed", "message": "Run the same query again on the new dataset."})
    version = hashlib.sha256(dataset_token.encode()).hexdigest()
    identity = json.dumps([version, path, request], sort_keys=True, ensure_ascii=False)
    items = result["items"]
    unreturned = sorted(set(latest) - {item["series"] for item in items}) if intent == "country_comparison" else []
    return {
        "status": ("partial" if unreturned else "ok") if items else "no_data",
        "metric": "registrations",
        "datasetVersion": version,
        "queryId": hashlib.sha256(identity.encode()).hexdigest(),
        "latestMonthByCountry": coverage,
        "countriesWithoutSeries": unreturned,
        "source": {"pagePath": "/dashboard", "apiPath": path, "request": request},
        "data": result,
    }
