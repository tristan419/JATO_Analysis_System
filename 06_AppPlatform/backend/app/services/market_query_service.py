"""Read-only, schema-driven queries against the Dashboard's published data."""

from __future__ import annotations

import hashlib
import json
import math
import re
from functools import lru_cache

import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
from fastapi import HTTPException

from app.api.market_query_schemas import COMPARISONS, FieldMetric, MarketFilters, MarketQuery
from app.infra import parquet_repository as repo
from app.services import query_service as dashboard
from app.services.assistant_analysis_service import _month_index, _month_label
from app.services.country_service import to_display_country

DATASET = "registrations"
TIME_FIELDS = {"Month", "Quarter", "Year"}
BASE_METRICS = ("registrations", "market_share", "rank")
RESERVED_FIELDS = {name.casefold() for name in ("Country", *TIME_FIELDS, *BASE_METRICS, *COMPARISONS)}
MAX_CELLS = 20_000_000
MAX_RESULT_CELLS = 4_000_000
MAX_RESPONSE_BYTES = 1_500_000
PRIVATE_FIELDS = re.compile(
    r"(?i)(?:^|\W)(?:vin|e[-_ ]?mail|phone|password|secret|token|customer[ _]?(?:id|name)|"
    r"chassis[ _]?(?:no|number)|license[ _]?plate|fob(?:price|eur)?|orders?(?:id|no|number)?|"
    r"(?:configuration|config|bom)[ _]?(?:file|url|path|document))(?:$|\W)|车架号|手机号|身份证|订单|配置原件"
)
# Only annotations; the published schema, not this glossary, determines field availability.
FIELD_DEFINITIONS = {
    "Country": "Registered market; use filters.countries to select markets.",
    "Vehicle/Volumes type": "Source vehicle or volume classification.",
    "Countries": "Original source market label, distinct from the Dashboard country key.",
    "区域划分": "Assigned region; not necessarily a subnational location.",
    "Registration type": "Registration channel or owner category.",
    "JATO global segment": "JATO global vehicle segment.",
    "JATO regional segment": "JATO regional vehicle segment.",
    "Make group": "Manufacturer group.",
    "Make": "Source vehicle brand.",
    "Model group": "Source model family.",
    "Model": "Source model name, before Ojeur normalization.",
    "MakeModel": "Combined make and model.",
    "MakeModel%Body type%JATO global segment": "Combined make/model, body type and global segment key.",
    "车型规整": "Normalized model used by Ojeur model trends.",
    "品牌 (英)": "English brand name.",
    "品牌 (中)": "Chinese brand name.",
    "品牌 (奇瑞集团整合)": "Brand with Chery group consolidation.",
    "车型类别": "Vehicle category.",
    "细分市场-欧": "European market segment.",
    "车系": "Model series.",
    "细分市场（按车长）": "Vehicle segment based on length.",
    "Version name": "Source vehicle version or configuration name.",
    "Powertrain type": "Source powertrain classification.",
    "动总规整": "Normalized Dashboard powertrain classification.",
    "Trim level": "Equipment or trim grade.",
    "Body type": "Vehicle body style.",
    "Fuel type": "Source fuel type.",
    "燃料规整": "Normalized fuel category.",
    "Transmission type": "Transmission classification.",
    "Driven wheels": "Driven axle or drivetrain configuration.",
    "CO2 level - (g/km) combined": "Combined CO2 emissions in g/km.",
    "WLTP Emission combined": "Combined WLTP emissions as reported.",
    "Maximum power kW": "Maximum power in kW.",
    "Maximum power hp/PS": "Maximum power as reported in hp/PS; check field type before aggregating.",
    "Battery type": "Source battery technology.",
    "Battery kwh": "Reported battery capacity in kWh; distinct from usable capacity.",
    "电量区间": "Battery capacity band.",
    "Useable battery kilowatt hour (kWh)": "Usable battery energy in kWh.",
    "Battery range": "Electric driving range as reported.",
    "Seating capacity": "Reported passenger seating capacity.",
    "cargo volume (l)": "Cargo capacity in litres.",
    "length (mm)": "Vehicle length in millimetres.",
    "width (mm)": "Vehicle width in millimetres.",
    "height (mm)": "Vehicle height in millimetres.",
    "wheelbase (mm)": "Wheelbase in millimetres.",
    "curb weight (kg)": "Curb weight in kilograms.",
    "MSRP including delivery charge": "List price including delivery, in source currency.",
    "Base price": "Source base price, not normalized MSRP.",
    "Retail price": "Source retail price, not normalized MSRP.",
    "MSRP规整": "Normalized MSRP used for Dashboard pricing.",
    "MSRP区间": "Normalized MSRP band.",
    "Currency": "Currency of source prices.",
    "币种换算": "Currency conversion value from the source.",
}
CHARTS = {
    "market_structure": ("powertrain_mix", "segment_share", "powertrain_bubble", "segment_share_by_length"),
    "nev_analysis": ("nev_range_distribution", "nev_capacity_vs_msrp", "nev_length_vs_range"),
    "price_value": ("top_makes", "price_migration", "length_vs_price", "price_per_meter", "sales_vs_price", "powertrain_vs_price"),
    "cost_analysis": ("estimated_tco",),
    "time_insight": ("seasonality_heatmap",),
}


def _error(code: str, **detail):
    raise HTTPException(422, {"code": code, **detail})


def _version(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


def _stable(token: str) -> None:
    if repo.current_dataset_token() != token:
        raise HTTPException(409, {"code": "dataset_changed", "message": "Retry on the new snapshot."})


def _value_type(dtype):
    return dtype.value_type if pa.types.is_dictionary(dtype) else dtype


def _catalog(dataset: str):
    if dataset != DATASET:
        _error("dataset_unavailable", dataset=dataset)
    token = repo.current_dataset_token()
    schema = repo.list_schema()
    months = {
        index: name for name in schema.names
        if (index := _month_index(name)) is not None
    }
    country = dashboard._resolve_existing_column(dashboard.COUNTRY_CANDIDATES, schema.names)
    if not country or not months:
        _error("dataset_unavailable", dataset=dataset)
    fields = {"Country": country}
    for field in schema:
        dtype = _value_type(field.type)
        if (
            field.name == country or field.name in months.values()
            or field.name.casefold() in RESERVED_FIELDS
            or field.name.startswith("_") or PRIVATE_FIELDS.search(field.name.replace("_", " "))
            or not (
                pa.types.is_boolean(dtype) or pa.types.is_string(dtype)
                or pa.types.is_large_string(dtype) or pa.types.is_integer(dtype)
                or pa.types.is_floating(dtype) or pa.types.is_decimal(dtype)
                or pa.types.is_date(dtype) or pa.types.is_timestamp(dtype) or pa.types.is_null(dtype)
            )
        ):
            continue
        # Published annual totals are not independent dimensions or raw attributes.
        if re.fullmatch(r"[1-9][0-9]{3}", field.name):
            continue
        fields[field.name] = field.name
    return token, schema, fields, dict(sorted(months.items()))


def list_datasets() -> dict:
    token, _, _, months = _catalog(DATASET)
    _stable(token)
    return {"datasets": [{
        "id": DATASET, "title": "Published JATO vehicle registrations",
        "grain": "configuration by market and month", "source": "/dashboard",
        "firstMonth": _month_label(min(months)), "latestMonthInSchema": _month_label(max(months)),
        "datasetVersion": _version(token),
    }]}


def describe_schema(dataset: str) -> dict:
    token, schema, fields, months = _catalog(dataset)
    definitions = []
    for name, physical in fields.items():
        dtype = _value_type(schema.field(physical).type)
        definition = FIELD_DEFINITIONS.get(name, f"Source field: {physical}. Semantics as supplied by the market.")
        if re.fullmatch(r"YTD \d{4} \([A-Za-z]+\)", physical):
            definition = "Source year-to-date snapshot; do not sum across months. Use comparisons=[YTD] for calculated YTD."
        definitions.append({"id": name, "sourceField": physical, "type": str(dtype), "definition": definition})
    roles = {
        "brand": dashboard.MAKE_CANDIDATES, "model": dashboard.MODEL_CANDIDATES,
        "modelTrend": ["车型规整", *dashboard.MODEL_CANDIDATES], "powertrain": dashboard.POWERTRAIN_CANDIDATES,
        "segment": dashboard.SEGMENT_CANDIDATES, "bodyType": dashboard.BODYTYPE_CANDIDATES,
        "version": dashboard.VERSION_CANDIDATES, "trim": dashboard.TRIM_CANDIDATES,
        "msrp": dashboard.MSRP_CANDIDATES, "batteryCapacity": dashboard.BATTERY_CAPACITY_CANDIDATES,
        "range": dashboard.BATTERY_RANGE_CANDIDATES, "length": dashboard.LENGTH_CANDIDATES,
    }
    _stable(token)
    return {
        "dataset": dataset, "datasetVersion": _version(token), "fields": definitions,
        "dashboardFields": {role: field for role, candidates in roles.items()
                            if (field := dashboard._resolve_existing_column(candidates, list(fields))) in fields},
        "rawColumns": 'Use columns=["*"] for every authorized field. Monthly volumes use the registrations metric.',
        "timeDimensions": sorted(TIME_FIELDS),
        "months": [_month_label(month) for month in months],
        "metrics": list(BASE_METRICS),
        "fieldMetrics": ["avg", "min", "max"],
        "comparisons": list(COMPARISONS),
        "charts": CHARTS,
        "source": "/dashboard",
    }


@lru_cache(maxsize=2)
def _coverage(token: str, country: str, dates: tuple[tuple[int, str], ...]) -> dict[str, frozenset[int]]:
    """Observed cells. A recorded zero counts; blank cells don't."""
    present: dict[str, set[int]] = {}
    names = [name for _, name in dates]
    for batch in repo.projected_batches([country, *names]):
        frame = batch.to_pandas()
        observed = frame[names].apply(pd.to_numeric, errors="coerce").notna()
        for name, mask in observed.groupby(frame[country], observed=True).any().iterrows():
            if str(name).strip():
                present.setdefault(str(name), set()).update(month for month, col in dates if mask[col])
    _stable(token)
    return {name: frozenset(months) for name, months in present.items()}


def _country_choices(requested, coverage: dict) -> list[str]:
    if not coverage:
        _error("dataset_has_no_markets")
    if requested is None:
        return sorted(coverage)
    if not requested:
        _error("empty_country_selection", hint="Use null for all available markets.")
    out = set()
    for item in requested:
        aliases = [name for name in coverage if to_display_country(name).casefold() == to_display_country(item).casefold()]
        if len(aliases) != 1:
            _error("country_unavailable" if not aliases else "ambiguous_country", country=item, matches=aliases)
        out.add(aliases[0])
    return sorted(out)


def list_countries(dataset: str) -> dict:
    token, _, fields, months = _catalog(dataset)
    coverage = _coverage(token, fields["Country"], tuple(months.items()))
    _stable(token)
    return {
        "dataset": dataset, "datasetVersion": _version(token),
        "countries": [
            {"country": name, "firstMonth": _month_label(min(available)) if available else None,
             "latestMonth": _month_label(max(available)) if available else None,
             "coveredMonths": [_month_label(month) for month in sorted(available)]}
            for name, available in sorted(coverage.items())
        ],
        "coverageBasis": "published non-null monthly cells (including zero)",
    }


def _field(name: str, fields: dict[str, str]) -> str:
    if name in fields:
        return name
    candidates = [field for field in fields if field.casefold() == name.casefold()]
    if len(candidates) != 1:
        _error("field_unavailable" if not candidates else "ambiguous_field", field=name, matches=candidates)
    return candidates[0]


def _coerce(value, dtype, name):
    if value is None:
        return None
    try:
        raw = str(value).lower() if isinstance(value, bool) else str(value)
        value = pc.cast(pa.array([raw]), dtype)[0].as_py()
        if isinstance(value, float) and not math.isfinite(value):
            raise ValueError()
        return value
    except (pa.ArrowException, ValueError, TypeError, OverflowError):
        _error("invalid_field_value", field=name, type=str(dtype))


def _filter_plan(request: MarketFilters, schema, fields, coverage):
    countries = _country_choices(request.countries, coverage)
    values, ranges = {"Country": countries}, {}
    for raw, choices in request.fields.items():
        field = _field(raw, fields)
        if field in values or not 1 <= len(choices) <= 100 or any(
            isinstance(value, str) and len(value) > 200 for value in choices
        ):
            _error("invalid_field_filter", field=raw)
        values[field] = [_coerce(value, _value_type(schema.field(fields[field]).type), field) for value in choices]
    for raw, (low, high) in request.ranges.items():
        field = _field(raw, fields)
        dtype = _value_type(schema.field(fields[field]).type)
        if (
            field in ranges or not any(check(dtype) for check in (
                pa.types.is_integer, pa.types.is_floating, pa.types.is_decimal, pa.types.is_date, pa.types.is_timestamp
            )) or (low is None and high is None)
        ):
            _error("invalid_range_filter", field=raw)
        limits = (_coerce(low, dtype, field), _coerce(high, dtype, field))
        if limits[0] is not None and limits[1] is not None and limits[0] > limits[1]:
            _error("invalid_range_filter", field=raw)
        ranges[field] = limits
    return countries, values, ranges


def _read(columns, months, fields, values, ranges) -> pd.DataFrame:
    project = {fields[name]: name for name in columns}
    physical = [*project, *months]
    budget = MAX_CELLS // max(len(physical), 1)
    frame = repo.read_projected_frame(
        physical, {fields[k]: v for k, v in values.items()},
        {fields[k]: v for k, v in ranges.items()}, limit=budget + 1,
    )
    if len(frame) > budget:
        _error("scan_limit", hint="Narrow country, period, or selected fields.")
    return frame.rename(columns=project)


def _period(request, countries, coverage, months, *, trend=False, raw=False):
    if not request:
        if raw:
            end = max(set().union(*(coverage[c] for c in countries)) or months)
        else:
            common = frozenset.intersection(*(coverage[c] for c in countries))
            if not common:
                _error("no_common_month", hint="Specify time_range or use query_data with latest_per_country=true.")
            end = max(common)
        return (max(min(months), end - 11) if trend or raw else end), end
    start, end = _month_index(request.start), _month_index(request.end)
    if start is None or end is None or not 0 <= end - start < 36:
        _error("invalid_period", maxMonths=36)
    return start, end


def get_field_values(dataset: str, field: str, filters: MarketFilters, search: str = "", limit: int = 50, offset: int = 0) -> dict:
    token, schema, fields, months = _catalog(dataset)
    field = _field(field, fields)
    coverage = _coverage(token, fields["Country"], tuple(months.items()))
    countries, values, ranges = _filter_plan(filters, schema, fields, coverage)
    dates = []
    if filters.time_range:
        start, end = _period(filters.time_range, countries, coverage, months)
        dates = [col for month, col in months.items() if start <= month <= end]
    frame = _read([field], dates, fields, values, ranges)
    if filters.time_range:
        frame = frame.loc[frame[dates].apply(pd.to_numeric, errors="coerce").notna().any(axis=1)]
    choices = (
        frame.loc[frame[field].notna() & frame[field].astype(str).str.casefold().str.contains(
            search.casefold(), regex=False
        ), [field]]
        .drop_duplicates().sort_values(field)
    )
    _stable(token)
    return {"dataset": dataset, "datasetVersion": _version(token), "field": field,
            "total": len(choices), "offset": offset, "values": [
                row[field] for row in _records(choices.iloc[offset:offset + limit])
            ]}


def _records(frame: pd.DataFrame) -> list[dict]:
    return json.loads(frame.to_json(orient="records", date_format="iso", double_precision=15))


def _period_key(month: int, grain: str | None) -> str:
    y, m = divmod(month, 12)
    if grain == "Year":
        return str(y)
    if grain == "Quarter":
        return f"{y}-Q{m // 3 + 1}"
    return _month_label(month)


def _group(frame, dimensions, grain, buckets, months, metrics):
    group_count = len(frame[dimensions].drop_duplicates()) if dimensions else 1
    if group_count * len(buckets) * (len(dimensions) + len(metrics) + 2) > MAX_RESULT_CELLS:
        _error("group_limit", hint="Choose fewer dimensions or a shorter period.")
    parts = []
    for label, indices in buckets.items():
        columns = [months[index] for index in indices if index in months]
        period = frame[dimensions].copy()
        period["registrations"] = frame[columns].sum(axis=1, min_count=1)
        for key, (field, _) in metrics.items():
            period[key] = frame[field].where(period["registrations"].notna())
        if grain:
            period[grain] = label
        keys = [*dimensions, *([grain] if grain else [])]
        metric_ops = {key: operation for key, (_, operation) in metrics.items()}
        groups = period.groupby(keys, dropna=False, observed=True, sort=False) if keys else None
        sums = groups["registrations"].sum(min_count=1).to_frame() if groups is not None else pd.DataFrame(
            {"registrations": [period["registrations"].sum(min_count=1)]}
        )
        for key, operation in metric_ops.items():
            sums[key] = groups[key].agg(operation) if groups is not None else period[key].agg(operation)
        parts.append(sums.reset_index() if keys else sums)
    return pd.concat(parts, ignore_index=True)


def _comparison_months(month, method):
    if method in ("MoM", "YoY"):
        return (month - (1 if method == "MoM" else 12), month)
    start = month - (month % 12 if method == "YTD" else 11)
    return range(start, month + 1)


def _comparisons(frame, dimensions, periods, countries, coverage):
    def key(row):
        return tuple(None if pd.isna(row[name]) else row[name] for name in dimensions)

    series = {}
    for row in frame.to_dict("records"):
        series.setdefault(key(row), {})[_month_index(row["Month"])] = row["registrations"]
    labels = {_month_label(month): windows for month, windows in periods.items()}
    result = frame.loc[frame["Month"].isin(labels)].copy()
    common_coverage = frozenset.intersection(*(coverage[country] for country in countries))
    numbers = {method: [] for windows in periods.values() for method in windows}
    for row in result.to_dict("records"):
        observed = series[key(row)]
        available = coverage[row["Country"]] if "Country" in dimensions else common_coverage
        for method, window in labels[row["Month"]].items():
            values = [observed.get(month) for month in window]
            if not available.issuperset(window) or any(pd.isna(value) for value in values):
                numbers[method].append(None)
                continue
            if method in ("MoM", "YoY"):
                previous, now = values
                value = (now / previous - 1) * 100 if previous != 0 else None
            else:
                value = sum(values)
            numbers[method].append(value)
    for method, values in numbers.items():
        result[method] = values
    return result


def _sort(frame, requested, keys):
    names = [item.field for item in requested]
    invalid = [name for name in names if name not in frame.columns]
    if invalid or len(set(names)) != len(names):
        _error("invalid_sort", fields=invalid or names)
    if not names and "registrations" in frame.columns:
        names, directions = ["registrations"], [False]
    elif not names and "rank" in frame.columns:
        names, directions = ["rank"], [True]
    elif not names and "market_share" in frame.columns:
        names, directions = ["market_share"], [False]
    else:
        directions = [item.direction == "asc" for item in requested]
    stable = [key for key in keys if key not in names]
    return frame.sort_values([*names, *stable], ascending=[*directions, *([True] * len(stable))],
                             na_position="last", kind="stable") if names or stable else frame


def market_query(request: MarketQuery, *, export_cap: int | None = None) -> dict:
    token, schema, fields, months = _catalog(request.dataset)
    version = _version(token)
    if request.dataset_version and request.dataset_version != version:
        raise HTTPException(409, {"code": "dataset_changed", "datasetVersion": version})
    coverage = _coverage(token, fields["Country"], tuple(months.items()))
    countries, values, ranges = _filter_plan(request.filters, schema, fields, coverage)
    dimensions = [_field(name, fields) for name in request.group_by if name not in TIME_FIELDS]
    time_dims = [name for name in request.group_by if name in TIME_FIELDS]
    if len(time_dims) > 1 or len(dimensions) != len(set(dimensions)):
        _error("invalid_grouping")
    latest = {}
    if request.latest_per_country:
        if request.filters.time_range or request.columns or time_dims not in ([], ["Month"]) or "rank" in request.metrics:
            _error("invalid_latest_per_country", hint="Use monthly aggregates without time_range, columns or rank.")
        latest = {c: max(coverage[c], default=None) for c in countries}
        requested_months = set(latest.values()) - {None}
        if not requested_months:
            _error("no_observed_month")
        start, end = min(requested_months), max(requested_months)
        if "Country" not in dimensions:
            dimensions.insert(0, "Country")
    else:
        start, end = _period(request.filters.time_range, countries, coverage, months,
                             trend=bool(time_dims), raw=bool(request.columns))
        requested_months = set(range(start, end + 1))
    grain = next(iter(time_dims), "Month" if request.comparisons or latest else None)
    if request.comparisons and grain != "Month":
        _error("comparison_requires_month")
    periods = {month: {method: _comparison_months(month, method) for method in request.comparisons}
               for month in sorted(requested_months)} if request.comparisons else {}
    comparison_months = {month for windows in periods.values() for window in windows.values() for month in window}
    gaps, comparison_gaps = {}, {}
    for name in countries:
        if latest and latest[name] is None:
            gaps[name] = []
            continue
        target = {latest[name]} if latest else requested_months
        if missing := target - coverage[name]:
            gaps[name] = [_month_label(i) for i in sorted(missing)]
        required = {i for m in target for window in periods.get(m, {}).values() for i in window}
        if missing := required - coverage[name]:
            comparison_gaps[name] = [_month_label(i) for i in sorted(missing)]
    dates = [months[index] for index in sorted(requested_months) if index in months]
    share_keys = []
    if request.columns:
        if request.group_by or request.comparisons or request.share_base_filters or request.metrics not in ([], ["registrations"]):
            _error("raw_and_aggregate_are_mutually_exclusive")
        keys = list(fields) if request.columns == ["*"] else list(dict.fromkeys(_field(name, fields) for name in request.columns))
        raw = _read(keys, dates, fields, values, ranges)
        frame = raw.loc[raw[dates].apply(pd.to_numeric, errors="coerce").notna().any(axis=1), keys]
        has_data = not frame.empty
    else:
        keys = [*dimensions, *([grain] if grain else [])]
        indices = sorted(requested_months | comparison_months)
        buckets = {}
        for index in indices:
            buckets.setdefault(_period_key(index, grain) if grain else "", []).append(index)
        columns = [months[index] for index in indices if index in months]
        names = {metric for metric in request.metrics if isinstance(metric, str)}
        numeric = {}
        for metric in request.metrics:
            if isinstance(metric, FieldMetric):
                field = _field(metric.field, fields)
                dtype = _value_type(schema.field(fields[field]).type)
                if not (pa.types.is_floating(dtype) or pa.types.is_integer(dtype) or pa.types.is_decimal(dtype)):
                    _error("metric_requires_numeric_field", field=field)
                label = f"{metric.aggregation}:{field}"
                if label in keys:
                    _error("metric_name_conflict", field=field)
                numeric[label] = (field, "mean" if metric.aggregation == "avg" else metric.aggregation)
        frame = _read(list(dict.fromkeys([*dimensions, *(field for field, _ in numeric.values())])),
                      columns, fields, values, ranges)
        frame[columns] = frame[columns].apply(pd.to_numeric, errors="coerce")
        frame = _group(frame, dimensions, grain, buckets, months, numeric)
        if periods:
            frame = _comparisons(frame, dimensions, periods, countries, coverage)
        if latest:
            labels = {c: _month_label(i) if i is not None else None for c, i in latest.items()}
            frame = frame.loc[frame["Month"].eq(frame["Country"].map(labels))].copy()
        has_data = bool(frame["registrations"].notna().any())
        if request.share_base_filters and "market_share" not in names:
            _error("share_base_requires_market_share")
        if "market_share" in names:
            share_keys = list(dict.fromkeys(_field(name, fields) for name in request.share_base_filters))
            if any(key not in values and key not in ranges for key in share_keys):
                _error("share_base_filter_not_in_query")
            audience = {"Country", *share_keys}
            split = ["Country"] if "Country" in dimensions else []
            groups = [*split, *([grain] if grain else [])]
            base = _read(split, dates, fields, {k: v for k, v in values.items() if k in audience},
                         {k: v for k, v in ranges.items() if k in audience})
            base[dates] = base[dates].apply(pd.to_numeric, errors="coerce")
            eligible = {k: ids for k, ids in buckets.items() if ids[0] in requested_months}
            base = _group(base, split, grain, eligible, months, {}).rename(columns={"registrations": "__total"})
            if groups:
                frame = frame.merge(base, on=groups, how="left", validate="many_to_one")
            else:
                frame["__total"] = base["__total"].iloc[0]
            frame["market_share"] = (frame["registrations"] * 100 / frame["__total"].where(frame["__total"] > 0))
            frame = frame.drop(columns="__total")
        if "rank" in names:
            ranked = frame.groupby(grain)["registrations"] if grain else frame["registrations"]
            frame["rank"] = ranked.rank(method="min", ascending=False)
        if "registrations" not in names and not request.comparisons:
            frame = frame.drop(columns="registrations")
    total = len(frame)
    frame = _sort(frame, request.order_by, keys)
    if export_cap is not None and total > export_cap:
        _error("export_row_limit", total=total, limit=export_cap)
    offset, limit = (0, export_cap) if export_cap is not None else (request.offset, request.limit)
    page = _records(frame.iloc[offset:offset + limit])
    effective = {"countries": countries, "timeRange": {"start": _month_label(start), "end": _month_label(end)},
                 "fields": request.filters.fields, "ranges": request.filters.ranges, "shareBaseFilters": share_keys}
    if latest:
        effective.update(timeRange=None, latestMonthByCountry=labels)
    _stable(token)
    if export_cap is None and len(json.dumps(page, ensure_ascii=False).encode()) > MAX_RESPONSE_BYTES:
        _error("response_limit", hint="Request fewer rows or fields.")
    query_identity = request.model_dump(mode="json", exclude={"offset", "limit", "dataset_version"})
    encoded = json.dumps([version, query_identity], sort_keys=True, ensure_ascii=False)
    return {"dataset": request.dataset, "datasetVersion": version, "queryId": hashlib.sha256(encoded.encode()).hexdigest(),
            "source": {"pagePath": "/dashboard", "apiPath": "/v1/analysis/market-query"},
            "status": "no_data" if not has_data else "partial" if gaps or comparison_gaps else "ok",
            "effectiveFilters": effective, "countriesWithCoverageGaps": list(gaps), "missingMonthsByCountry": gaps,
            "comparisonMissingMonthsByCountry": comparison_gaps,
            "columns": list(frame.columns), "total": total, "offset": offset,
            "nextOffset": offset + len(page) if offset + len(page) < total else None, "items": page}


def get_chart_data(dataset: str, group: str, chart: str, filters: MarketFilters, limit: int) -> dict:
    if chart not in CHARTS.get(group, ()):
        _error("chart_unavailable", group=group, chart=chart)
    token, schema, fields, months = _catalog(dataset)
    coverage = _coverage(token, fields["Country"], tuple(months.items()))
    countries, values, ranges = _filter_plan(filters, schema, fields, coverage)
    if ranges or any(not isinstance(value, str) for choices in values.values() for value in choices):
        _error("chart_supports_only_text_filters", hint="Use query_data for typed filters.")
    start, end = _period(filters.time_range, countries, coverage, months,
                         trend=group == "time_insight" or chart == "price_migration")
    if not all(coverage[c].issuperset(range(start, end + 1)) for c in countries):
        _error("chart_requires_covered_period", hint="Use query_data to inspect coverage gaps.")
    request = {"group": group, "chart": chart, "filters": {fields[k]: v for k, v in values.items()},
               "time_range": {"start": _month_label(start), "end": _month_label(end)}, "top_n": limit}
    data = dashboard.query_advanced_chart(**request)
    _stable(token)
    if len(json.dumps(data, default=str, ensure_ascii=False).encode()) > MAX_RESPONSE_BYTES:
        _error("response_limit", hint="Select fewer markets or a shorter period.")
    return {"dataset": dataset, "datasetVersion": _version(token),
            "source": {"pagePath": "/dashboard", "apiPath": "/v1/analysis/advanced-chart", "request": request},
            "data": json.loads(json.dumps(data, default=str, ensure_ascii=False), parse_constant=lambda _: None)}
