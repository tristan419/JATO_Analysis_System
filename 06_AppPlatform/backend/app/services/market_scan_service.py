from __future__ import annotations

import hashlib
import json
import logging
import math
import re
import threading
import time
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Any
from uuid import uuid4

import pandas as pd

try:
    import duckdb
except ImportError:  # pragma: no cover - optional runtime dependency
    duckdb = None

from app.core.config import (
    VERSION_COMPARISON_PERSISTENT_CACHE_DIR,
    VERSION_COMPARISON_PERSISTENT_CACHE_ENABLED,
    VERSION_COMPARISON_PERSISTENT_CACHE_MAX_ENTRIES,
    VERSION_COMPARISON_PERSISTENT_CACHE_TTL_SECONDS,
)
from app.db.session import get_engine
from app.infra import parquet_repository as repo
from app.infra.redis_client import get_redis_client
from app.services.version_labels import version_labels
from app.services.market_scan_cache import (
    acquire_compute_lock,
    build_deck_cache_key,
    get_cached_deck,
    release_compute_lock,
    set_cached_deck,
    wait_for_cache,
)

logger = logging.getLogger(__name__)

_DECK_CACHE_TTL_SECONDS = 300
_deck_cache: dict[str, tuple[float, str, dict[str, Any]]] = {}
_deck_cache_lock = threading.Lock()
_VERSION_COMPARISON_DISK_CACHE_SCHEMA = 1


def _version_comparison_cache_key(
    *,
    country: str | None,
    target_period: str | None,
    time_range: dict[str, str] | None,
    fuel_types: list[str],
    sales_mode: str,
    comparison_mode: str,
    segment: str | None,
    models: list[str],
    refill_models: bool,
    msrp_min: float | None,
    msrp_max: float | None,
    price_band_size: int | None,
    body_type: str | None,
    drive_types: list[str] | None,
    segments: list[str] | None,
    length_min: float | None,
    length_max: float | None,
) -> str:
    payload = {
        "kind": "version-comparison/v4",
        "country": str(country or "").strip(),
        "targetPeriod": str(target_period or "").strip(),
        "timeRange": {
            "start": str(time_range.get("start", "")).strip(),
            "end": str(time_range.get("end", "")).strip(),
        } if time_range else None,
        "fuelTypes": sorted({str(value).strip().upper() for value in fuel_types if str(value).strip()}),
        "salesMode": sales_mode,
        "comparisonMode": comparison_mode,
        "segment": str(segment or "").strip(),
        "models": [str(value).strip() for value in models if str(value).strip()],
        "refillModels": bool(refill_models),
        "msrpMin": msrp_min,
        "msrpMax": msrp_max,
        "priceBandSize": price_band_size,
        "bodyType": str(body_type or "").strip(),
        "driveTypes": sorted({str(value).strip() for value in (drive_types or []) if str(value).strip()}),
        "segments": sorted({str(value).strip() for value in (segments or []) if str(value).strip()}),
        "lengthMin": length_min,
        "lengthMax": length_max,
    }
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _version_comparison_redis_key(request_key: str, dataset_token: str) -> str:
    digest = hashlib.sha256(f"{request_key}|{dataset_token}".encode("utf-8")).hexdigest()
    return f"ms:version-comparison:v2:{digest}"


def _version_comparison_disk_payload_key(
    request_key: str,
    dataset_token: str,
) -> dict[str, Any]:
    return {
        "schema": _VERSION_COMPARISON_DISK_CACHE_SCHEMA,
        "dataset": dataset_token,
        "cacheKey": request_key,
    }


def _version_comparison_disk_cache_path(
    request_key: str,
    dataset_token: str,
) -> Path:
    payload_key = _version_comparison_disk_payload_key(request_key, dataset_token)
    digest = hashlib.sha256(
        json.dumps(payload_key, ensure_ascii=False, sort_keys=True).encode("utf-8")
    ).hexdigest()
    return VERSION_COMPARISON_PERSISTENT_CACHE_DIR / f"{digest}.json"


def _without_version_comparison_cache_state(payload: dict[str, Any]) -> dict[str, Any]:
    result = dict(payload)
    metadata = result.get("metadata")
    if isinstance(metadata, dict):
        clean_metadata = dict(metadata)
        clean_metadata.pop("serverCache", None)
        result["metadata"] = clean_metadata
    return result


def _with_version_comparison_cache_state(
    payload: dict[str, Any],
    cache_state: str,
) -> dict[str, Any]:
    result = dict(payload)
    metadata = dict(result.get("metadata") or {})
    metadata["serverCache"] = cache_state
    result["metadata"] = metadata
    return result


def _read_version_comparison_persistent_cache(
    request_key: str,
    dataset_token: str,
) -> dict[str, Any] | None:
    if not VERSION_COMPARISON_PERSISTENT_CACHE_ENABLED:
        return None
    cache_path = _version_comparison_disk_cache_path(request_key, dataset_token)
    try:
        if not cache_path.exists():
            return None
        payload = json.loads(cache_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None

    if payload.get("schema") != _VERSION_COMPARISON_DISK_CACHE_SCHEMA:
        return None
    if payload.get("dataset") != dataset_token:
        return None
    cached_at = float(payload.get("cachedAt", 0.0) or 0.0)
    if (time.time() - cached_at) >= VERSION_COMPARISON_PERSISTENT_CACHE_TTL_SECONDS:
        return None
    result = payload.get("result")
    return result if isinstance(result, dict) else None


def _prune_version_comparison_persistent_cache() -> None:
    if not VERSION_COMPARISON_PERSISTENT_CACHE_ENABLED:
        return
    try:
        cache_files = sorted(
            VERSION_COMPARISON_PERSISTENT_CACHE_DIR.glob("*.json"),
            key=lambda path: path.stat().st_mtime,
        )
    except OSError:
        return

    max_entries = max(1, int(VERSION_COMPARISON_PERSISTENT_CACHE_MAX_ENTRIES))
    overflow = len(cache_files) - max_entries
    if overflow <= 0:
        return
    for path in cache_files[:overflow]:
        try:
            path.unlink()
        except OSError:
            continue


def _write_version_comparison_persistent_cache(
    request_key: str,
    dataset_token: str,
    result: dict[str, Any],
) -> None:
    if not VERSION_COMPARISON_PERSISTENT_CACHE_ENABLED:
        return
    try:
        VERSION_COMPARISON_PERSISTENT_CACHE_DIR.mkdir(parents=True, exist_ok=True)
        cache_path = _version_comparison_disk_cache_path(request_key, dataset_token)
        tmp_path = cache_path.with_suffix(f".{uuid4().hex}.tmp")
        tmp_path.write_text(
            json.dumps(
                {
                    "schema": _VERSION_COMPARISON_DISK_CACHE_SCHEMA,
                    "dataset": dataset_token,
                    "cachedAt": time.time(),
                    "result": _without_version_comparison_cache_state(result),
                },
                ensure_ascii=False,
                separators=(",", ":"),
            ),
            encoding="utf-8",
        )
        tmp_path.replace(cache_path)
        _prune_version_comparison_persistent_cache()
    except OSError as exc:
        logger.warning("Could not write version-comparison persistent cache: %s", exc)


def _store_version_comparison_local_cache(
    local_key: str,
    dataset_token: str,
    result: dict[str, Any],
    cached_at: float | None = None,
) -> None:
    with _deck_cache_lock:
        _deck_cache[local_key] = (
            cached_at if cached_at is not None else time.monotonic(),
            dataset_token,
            _without_version_comparison_cache_state(result),
        )
        if len(_deck_cache) > 32:
            oldest_key = min(_deck_cache, key=lambda key: _deck_cache[key][0])
            _deck_cache.pop(oldest_key, None)


def clear_market_scan_local_cache() -> dict[str, Any]:
    with _deck_cache_lock:
        cleared_count = len(_deck_cache)
        _deck_cache.clear()
    return {"enabled": True, "clearedCount": cleared_count}

def build_deck_cache_key(*args, **kwargs):
    from app.services.market_scan_cache import build_deck_cache_key as _bck
    return _bck(*args, **kwargs)

def get_cached_deck(client, key):
    from app.services.market_scan_cache import get_cached_deck as _gcd
    return _gcd(client, key)

def acquire_compute_lock(client, key):
    from app.services.market_scan_cache import acquire_compute_lock as _acl
    return _acl(client, key)

def wait_for_cache(client, key):
    from app.services.market_scan_cache import wait_for_cache as _wfc
    return _wfc(client, key)

def set_cached_deck(client, key, payload, ttl=None):
    from app.services.market_scan_cache import set_cached_deck as _scd
    return _scd(client, key, payload, ttl)

def release_compute_lock(client, key):
    from app.services.market_scan_cache import release_compute_lock as _rcl
    _rcl(client, key)

MONTH_NAME_TO_NUMBER = {
    "Jan": 1,
    "Feb": 2,
    "Mar": 3,
    "Apr": 4,
    "May": 5,
    "Jun": 6,
    "Jul": 7,
    "Aug": 8,
    "Sep": 9,
    "Oct": 10,
    "Nov": 11,
    "Dec": 12,
}
NUMBER_TO_MONTH_NAME = {value: key for key, value in MONTH_NAME_TO_NUMBER.items()}
DEFAULT_FUEL_TYPES = ("ICE", "MHEV", "HEV", "PHEV", "BEV", "LPG")
DRILLDOWN_PANEL_FUELS = ("BEV", "PHEV", "HEV", "MHEV", "ICE")
POSITIONING_FUEL_ORDER = ("BEV", "HEV", "PHEV", "MHEV", "ICE")
VERSION_COMPARISON_MODEL_LIMIT = 10
PRIMARY_ORIGINS = ("欧系", "日系", "韩系", "美系", "中系")
ORIGIN_BRAND_TREND_LIMIT = 4
MONTHLY_BRAND_MODEL_STACK_LIMIT = 10
SEGMENT_MATRIX_ORDER = (
    "SUV-A00",
    "SUV-A0",
    "SUV-A",
    "≥SUV-B",
    "SD-A00",
    "SD-A0",
    "SD-A",
    "SD-B",
    "SD-C",
)
SUV_SEGMENT_SHARE_ORDER = (
    "SUV-A00",
    "SUV-A0",
    "SUV-A",
    "≥SUV-B",
)
SEDAN_SEGMENT_SHARE_ORDER = (
    "SD-A00",
    "SD-A0",
    "SD-A",
    "SD-B",
    "SD-C",
)
DEFAULT_DRILLDOWN_SEGMENT = "SUV A0"
ALL_SUV_DRILLDOWN_KEY = "__ALL_SUV__"
FALLBACK_DRILLDOWN_FUELS = ("BEV", "PHEV")
MIN_MARKET_SCAN_RANKING_LIMIT = 10
POSITIONING_BUBBLE_LIMIT = 60
POSITIONING_SALES_MODES = ("month", "ytd", "rolling12")
MSRP_CANDIDATES = (
    "MSRP规整",
    "MSRP including delivery charge",
    "MSRP",
    "MSRP区间",
)
LENGTH_CANDIDATES = (
    "length (mm)",
    "车长(mm)",
    "车长",
    "length",
)
VERSION_CANDIDATES = (
    "Version name",
    "version name",
    "Version Name",
    "Version",
    "版本",
    "版型",
)
TRIM_CANDIDATES = (
    "Trim level",
    "Trim Level",
    "trim level",
    "Trim",
    "trim",
    "配置",
)
OVERLAY_KEY_PATTERN = re.compile(r"[^0-9a-z\u4e00-\u9fff]+", re.IGNORECASE)


@dataclass(frozen=True)
class ColumnMap:
    country_value: str
    country_label: str | None
    make: str
    model: str
    version: str | None
    trim: str | None
    length: str | None
    msrp: str | None
    origin: str | None
    segment: str
    powertrain: str
    body_type: str | None
    drive_type: str | None
    registration_type: str | None
    month_columns: tuple[str, ...]


def _resolve_existing_column(candidates: list[str], columns: list[str]) -> str | None:
    normalized = {str(column).strip().lower(): str(column).strip() for column in columns}
    for candidate in candidates:
        hit = normalized.get(str(candidate).strip().lower())
        if hit:
            return hit
    return None


def _list_month_columns(columns: list[str]) -> list[str]:
    def sort_key(column: str) -> tuple[int, int]:
        parts = column.split(" ", 1)
        if len(parts) != 2:
            return (0, 0)
        year_text, month_name = parts
        return (int(year_text), MONTH_NAME_TO_NUMBER.get(month_name, 0))

    month_columns = [
        column
        for column in columns
        if len(column) >= 8 and column[:4].isdigit() and " " in column
    ]
    return sorted(month_columns, key=sort_key)


@lru_cache(maxsize=8)
def _resolve_columns(dataset_token: str) -> ColumnMap:
    columns = repo.list_columns()
    country_value = _resolve_existing_column(["国家", "Country", "country"], columns)
    make = _resolve_existing_column(["Make", "品牌 (英)", "品牌", "make"], columns)
    model = _resolve_existing_column(["车型规整", "Model", "model"], columns)
    segment = _resolve_existing_column(["细分市场（按车长）", "JATO global segment", "细分市场"], columns)
    powertrain = _resolve_existing_column(["动总规整", "Powertrain type", "Fuel type", "powertrain"], columns)
    if country_value is None or make is None or model is None or segment is None or powertrain is None:
        missing = {
            "country": country_value,
            "make": make,
            "model": model,
            "segment": segment,
            "powertrain": powertrain,
        }
        raise RuntimeError(f"Market scan columns are incomplete: {missing}")
    return ColumnMap(
        country_value=country_value,
        country_label=_resolve_existing_column(["Countries", "Country"], columns),
        make=make,
        model=model,
        version=_resolve_existing_column(list(VERSION_CANDIDATES), columns),
        trim=_resolve_existing_column(list(TRIM_CANDIDATES), columns),
        length=_resolve_existing_column(list(LENGTH_CANDIDATES), columns),
        msrp=_resolve_existing_column(list(MSRP_CANDIDATES), columns),
        origin=_resolve_existing_column(["车系", "Origin", "Series"], columns),
        segment=segment,
        powertrain=powertrain,
        drive_type=_resolve_existing_column(["Driven wheels", "Drive type", "Drive", "驱动形式"], columns),
        body_type=_resolve_existing_column(["Body type", "Body Type", "body type", "车身形式"], columns),
        registration_type=_resolve_existing_column(["Registration type", "Registration Type", "registration type"], columns),
        month_columns=tuple(_list_month_columns(columns)),
    )


def _get_columns() -> ColumnMap:
    return _resolve_columns(repo.current_dataset_token())


def _month_column_to_period(column: str) -> str:
    year_text, month_name = column.split(" ", 1)
    month_number = MONTH_NAME_TO_NUMBER[month_name]
    return f"{int(year_text):04d}-{month_number:02d}"


def _period_to_month_column(period: str) -> str:
    year_text, month_text = period.split("-", 1)
    return f"{int(year_text):04d} {NUMBER_TO_MONTH_NAME[int(month_text)]}"


def _normalize_period_text(value: str | None) -> str | None:
    text = str(value or "").strip()
    if not text:
        return None

    normalized = text.replace("/", "-").replace(".", "-")
    if len(normalized) == 7 and normalized[4] == "-":
        year_text, month_text = normalized.split("-", 1)
        if year_text.isdigit() and month_text.isdigit():
            month_number = int(month_text)
            if 1 <= month_number <= 12:
                return f"{int(year_text):04d}-{month_number:02d}"

    parts = text.split()
    if len(parts) == 2 and parts[0].isdigit():
        month_name = parts[1][:3].title()
        month_number = MONTH_NAME_TO_NUMBER.get(month_name)
        if month_number:
            return f"{int(parts[0]):04d}-{month_number:02d}"

    return None


def _period_to_timestamp(period: str) -> pd.Timestamp:
    return pd.Period(period, freq="M").to_timestamp()


def _shift_period(period: str, months: int) -> str:
    shifted = pd.Period(period, freq="M") + months
    return f"{shifted.year:04d}-{shifted.month:02d}"


def _short_period_label(period: str) -> str:
    year_text, month_text = period.split("-", 1)
    return f"{year_text[2:4]}.{int(month_text):02d}"


def _normalize_drive_type(value: object) -> str:
    text = str(value or "").strip().lower()
    if not text:
        return "OTHER"
    if any(token in text for token in ("awd", "4wd", "4x4", "all wheel", "four wheel", "quattro", "4-matic", "4matic", "xdrive", "all", "four")):
        return "4WD"
    if any(token in text for token in ("fwd", "rwd", "2wd", "front wheel", "rear wheel", "two wheel", "sdrive", "front", "rear")):
        return "2WD"
    return "OTHER"


def _normalize_registration_type(value: object) -> str:
    text = str(value or "").strip().lower()
    if not text or text in {"?", "unknown", "n/a", "na"}:
        return "Other"
    if any(token in text for token in ("business", "fleet", "company", "corporate", "lease", "leasing", "rental")):
        return "Business"
    if any(token in text for token in ("private", "retail", "personal", "consumer")):
        return "Private"
    return "Other"


def _registration_mix_payload(group: pd.DataFrame, current_columns: list[str]) -> dict[str, float]:
    if "__registration_type" not in group.columns:
        return {"Business": 0.0, "Private": 0.0, "Other": 0.0}
    return {
        registration_type: float(_series_sum(group[group["__registration_type"] == registration_type], current_columns).sum())
        for registration_type in ("Business", "Private", "Other")
    }


def _build_channel_mix_items(
    frame: pd.DataFrame,
    current_columns: list[str],
    *,
    group_column: str = "__origin",
    limit: int = 6,
) -> list[dict[str, Any]]:
    if frame.empty or not current_columns or "__registration_type" not in frame.columns:
        return []
    working = frame.copy()
    if group_column in working.columns:
        working["__channel_mix_group"] = working[group_column].fillna("其他").astype(str)
    else:
        working["__channel_mix_group"] = "Overall market"
    working["__channel_mix_volume"] = _series_sum(working, current_columns)
    grouped_volume = (
        working.groupby("__channel_mix_group", dropna=False)["__channel_mix_volume"]
        .sum()
        .sort_values(ascending=False)
    )
    grouped_volume = grouped_volume[grouped_volume > 0].head(max(1, int(limit)))

    items: list[dict[str, Any]] = []
    for label, volume in grouped_volume.items():
        group = working[working["__channel_mix_group"] == label]
        channel_mix = _registration_mix_payload(group, current_columns)
        denominator = float(volume) if float(volume) > 0 else sum(channel_mix.values())
        items.append(
            {
                "label": str(label),
                "volume": float(volume),
                "channelMix": channel_mix,
                "channelSharePct": {
                    channel: _safe_share(value, denominator)
                    for channel, value in channel_mix.items()
                },
            }
        )
    return items


CHANNEL_MIX_OPTIONS = [
    {"value": "overall", "label": "Overall market"},
    {"value": "origin", "label": "By origin"},
]


def _build_channel_mix_window(
    frame: pd.DataFrame,
    current_columns: list[str],
    *,
    title: str,
) -> dict[str, Any]:
    overall_items = _build_channel_mix_items(
        frame,
        current_columns,
        group_column="__overall_market",
        limit=1,
    )
    return {
        "title": title,
        "defaultView": "origin",
        "items": overall_items,
        "views": {
            "overall": {
                "title": f"{title} · Overall",
                "items": overall_items,
            },
            "origin": {
                "title": f"{title} · Origin",
                "items": _build_channel_mix_items(
                    frame,
                    current_columns,
                    group_column="__origin",
                    limit=6,
                ),
            },
        },
    }


def _resolve_period(requested_period: str | None, available_periods: list[str]) -> str:
    if not available_periods:
        raise RuntimeError("No month columns available for market scan")
    if not requested_period:
        return available_periods[-1]

    target = _normalize_period_text(requested_period)
    if target is None:
        return available_periods[-1]

    if target in available_periods:
        return target

    target_ts = _period_to_timestamp(target)
    fallback_candidates = [period for period in available_periods if _period_to_timestamp(period) <= target_ts]
    if fallback_candidates:
        return fallback_candidates[-1]
    return available_periods[-1]


def _normalize_country_lookup(country: str | None, country_options: list[dict[str, str]]) -> dict[str, str]:
    if not country_options:
        raise RuntimeError("No country options available for market scan")

    default_match = next(
        (
            option
            for option in country_options
            if option["label"].strip().lower() == "sweden"
            or option["value"].strip() == "瑞典"
        ),
        country_options[0],
    )
    if not country:
        return default_match

    normalized = country.strip().lower()
    for option in country_options:
        if option["value"].strip().lower() == normalized:
            return option
        if option["label"].strip().lower() == normalized:
            return option
    return default_match


def _coerce_text(value: object) -> str:
    if value is None or pd.isna(value):
        return ""
    return str(value).strip()


def _normalize_overlay_key(value: object) -> str:
    text = _coerce_text(value).lower()
    if not text:
        return ""
    return OVERLAY_KEY_PATTERN.sub("", text)


def _country_overlay_candidates(selected_country: dict[str, str]) -> list[str]:
    raw_candidates = [selected_country.get("value"), selected_country.get("label")]
    candidates: list[str] = []
    seen: set[str] = set()
    for raw_value in raw_candidates:
        text = _coerce_text(raw_value)
        if not text:
            continue
        parts = [text]
        if "/" in text:
            parts.extend(part.strip() for part in text.split("/") if part.strip())
        for part in parts:
            normalized = part.lower()
            if normalized in seen:
                continue
            seen.add(normalized)
            candidates.append(part)
    return candidates


def _sql_quote_literal(value: str) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def _sql_quote_literal_list(values: list[str]) -> str:
    return ", ".join(
        _sql_quote_literal(value)
        for value in values
        if _coerce_text(value)
    )


def _normalize_duckdb_postgres_url(raw_url: str) -> str:
    return (
        str(raw_url)
        .replace("postgresql+psycopg2://", "postgresql://")
        .replace("postgresql+psycopg://", "postgresql://")
        .replace("postgresql+asyncpg://", "postgresql://")
        .replace("postgresql+aiopg://", "postgresql://")
    )


def _load_duckdb_postgres_extension(connection: Any) -> None:
    attempts = (
        ("LOAD postgres",),
        ("LOAD postgres_scanner",),
        ("INSTALL postgres", "LOAD postgres"),
        ("INSTALL postgres_scanner", "LOAD postgres_scanner"),
    )
    last_error: Exception | None = None
    for statements in attempts:
        try:
            for statement in statements:
                connection.execute(statement)
            return
        except Exception as exc:  # noqa: BLE001
            last_error = exc
    raise RuntimeError("DuckDB postgres extension is unavailable") from last_error


def _build_positioning_current_price_candidates(price_frame: pd.DataFrame) -> pd.DataFrame:
    if price_frame.empty:
        return pd.DataFrame(
            columns=[
                "brand_norm",
                "model_norm",
                "trim_norm",
                "powertrain_norm",
                "current_msrp_value",
                "currency",
                "source_url",
                "match_confidence",
                "updated_at_utc",
                "source_tier",
                "source_code",
                "source_type",
                "match_variant",
            ]
        )

    candidate_rows: list[dict[str, Any]] = []
    for row in price_frame.to_dict("records"):
        brand_norm = _normalize_overlay_key(row.get("brand"))
        if not brand_norm:
            continue
        official_trim_parts = [
            _coerce_text(row.get("official_trim")),
            _coerce_text(row.get("official_edition")),
        ]
        official_trim = " ".join(part for part in official_trim_parts if part).strip()
        for model_field, trim_field, powertrain_field, match_variant in (
            ("jato_model", "jato_trim", "jato_powertrain", "jato"),
            ("official_model", "__official_trim", "official_powertrain", "official"),
        ):
            normalized_trim_source = official_trim if trim_field == "__official_trim" else row.get(trim_field)
            model_norm = _normalize_overlay_key(row.get(model_field))
            if not model_norm:
                continue
            normalized_powertrain = _normalize_powertrain(row.get(powertrain_field))
            candidate_rows.append(
                {
                    "brand_norm": brand_norm,
                    "model_norm": model_norm,
                    "trim_norm": _normalize_overlay_key(normalized_trim_source),
                    "powertrain_norm": ""
                    if normalized_powertrain == "OTHER"
                    else _normalize_overlay_key(normalized_powertrain),
                    "current_msrp_value": row.get("current_msrp_value"),
                    "currency": _coerce_text(row.get("currency")),
                    "source_url": _coerce_text(row.get("source_url")),
                    "match_confidence": row.get("match_confidence"),
                    "updated_at_utc": row.get("updated_at_utc"),
                    "source_tier": row.get("source_tier"),
                    "source_code": _coerce_text(row.get("source_code")),
                    "source_type": _coerce_text(row.get("source_type")),
                    "match_variant": match_variant,
                }
            )

    if not candidate_rows:
        return pd.DataFrame(
            columns=[
                "brand_norm",
                "model_norm",
                "trim_norm",
                "powertrain_norm",
                "current_msrp_value",
                "currency",
                "source_url",
                "match_confidence",
                "updated_at_utc",
                "source_tier",
                "source_code",
                "source_type",
                "match_variant",
            ]
        )

    candidates = pd.DataFrame(candidate_rows)
    candidates["current_msrp_value"] = pd.to_numeric(
        candidates["current_msrp_value"],
        errors="coerce",
    ).fillna(0.0)
    candidates["match_confidence"] = pd.to_numeric(
        candidates["match_confidence"],
        errors="coerce",
    ).fillna(0.0)
    candidates["updated_at_utc"] = pd.to_datetime(
        candidates["updated_at_utc"],
        errors="coerce",
    )
    candidates["source_tier"] = pd.to_numeric(
        candidates["source_tier"],
        errors="coerce",
    ).fillna(3).astype(int)
    candidates = candidates[candidates["current_msrp_value"] > 0].copy()
    if candidates.empty:
        return candidates
    return candidates.drop_duplicates(
        subset=[
            "brand_norm",
            "model_norm",
            "trim_norm",
            "powertrain_norm",
            "current_msrp_value",
            "source_url",
            "source_code",
            "match_variant",
        ]
    ).reset_index(drop=True)


def _build_positioning_jato_link_candidates(link_frame: pd.DataFrame) -> pd.DataFrame:
    if link_frame.empty:
        return pd.DataFrame(
            columns=[
                "brand_norm",
                "jato_model_norm",
                "jato_trim_norm",
                "jato_powertrain_norm",
                "official_model_norm",
                "official_trim_norm",
                "official_powertrain_norm",
                "confidence",
                "link_source",
            ]
        )

    rows: list[dict[str, Any]] = []
    for row in link_frame.to_dict("records"):
        brand_norm = _normalize_overlay_key(row.get("brand"))
        jato_model_norm = _normalize_overlay_key(row.get("jato_model"))
        official_model_norm = _normalize_overlay_key(row.get("official_model"))
        if not brand_norm or not jato_model_norm or not official_model_norm:
            continue
        official_trim_parts = [
            _coerce_text(row.get("official_trim")),
            _coerce_text(row.get("official_edition")),
        ]
        jato_powertrain = _normalize_powertrain(row.get("jato_powertrain"))
        official_powertrain = _normalize_powertrain(row.get("official_powertrain"))
        rows.append(
            {
                "brand_norm": brand_norm,
                "jato_model_norm": jato_model_norm,
                "jato_trim_norm": _normalize_overlay_key(row.get("jato_trim")),
                "jato_powertrain_norm": ""
                if jato_powertrain == "OTHER"
                else _normalize_overlay_key(jato_powertrain),
                "official_model_norm": official_model_norm,
                "official_trim_norm": _normalize_overlay_key(
                    " ".join(part for part in official_trim_parts if part)
                ),
                "official_powertrain_norm": ""
                if official_powertrain == "OTHER"
                else _normalize_overlay_key(official_powertrain),
                "confidence": row.get("confidence"),
                "link_source": _coerce_text(row.get("link_source")),
            }
        )

    if not rows:
        return pd.DataFrame(
            columns=[
                "brand_norm",
                "jato_model_norm",
                "jato_trim_norm",
                "jato_powertrain_norm",
                "official_model_norm",
                "official_trim_norm",
                "official_powertrain_norm",
                "confidence",
                "link_source",
            ]
        )

    candidates = pd.DataFrame(rows)
    candidates["confidence"] = pd.to_numeric(
        candidates["confidence"],
        errors="coerce",
    ).fillna(0.0)
    return candidates.drop_duplicates().reset_index(drop=True)


def _load_positioning_overlay_candidates(
    selected_country: dict[str, str],
    frame: pd.DataFrame,
) -> tuple[pd.DataFrame, pd.DataFrame, dict[str, Any]]:
    country_candidates = _country_overlay_candidates(selected_country)
    if not country_candidates:
        return pd.DataFrame(), pd.DataFrame(), {
            "mode": "parquet-only",
            "reason": "country-unresolved",
        }

    if duckdb is None:
        return pd.DataFrame(), pd.DataFrame(), {
            "mode": "parquet-only",
            "reason": "duckdb-unavailable",
        }

    try:
        engine = get_engine()
    except Exception as exc:  # noqa: BLE001
        return pd.DataFrame(), pd.DataFrame(), {
            "mode": "parquet-only",
            "reason": f"database-unavailable: {exc}",
        }

    brand_candidates = sorted(
        {
            _coerce_text(value)
            for value in frame.get("__brand", pd.Series(dtype=str)).tolist()
            if _coerce_text(value)
        }
    )
    country_filter_sql = _sql_quote_literal_list(
        [candidate.lower() for candidate in country_candidates]
    )
    brand_filter_sql = ""
    if brand_candidates:
        brand_filter_sql = (
            f"AND cp.brand IN ({_sql_quote_literal_list(brand_candidates)})"
        )

    connection = None
    try:
        connection = duckdb.connect(database=":memory:")
        _load_duckdb_postgres_extension(connection)
        postgres_url = _normalize_duckdb_postgres_url(
            engine.url.render_as_string(hide_password=False)
        )
        connection.execute(
            f"ATTACH {_sql_quote_literal(postgres_url)} AS msrp_pg (TYPE POSTGRES, READ_ONLY)"
        )
        current_price_frame = connection.execute(
            f"""
            SELECT
                cp.country AS country,
                cp.brand AS brand,
                cp.jato_model AS jato_model,
                cp.jato_trim AS jato_trim,
                cp.jato_powertrain AS jato_powertrain,
                cp.official_model AS official_model,
                cp.official_trim AS official_trim,
                COALESCE(cp.official_edition, '') AS official_edition,
                COALESCE(cp.official_powertrain, '') AS official_powertrain,
                cp.current_msrp_value AS current_msrp_value,
                cp.currency AS currency,
                cp.match_confidence AS match_confidence,
                cp.source_url AS source_url,
                cp.updated_at_utc AS updated_at_utc,
                COALESCE(src.tier, 3) AS source_tier,
                COALESCE(src.source_code, '') AS source_code,
                COALESCE(src.source_type, '') AS source_type
            FROM msrp_pg.msrp.current_prices cp
            LEFT JOIN msrp_pg.msrp.observations obs
              ON obs.observation_id = cp.effective_observation_id
            LEFT JOIN msrp_pg.msrp.sources src
              ON src.source_id = obs.source_id
            WHERE lower(cp.country) IN ({country_filter_sql})
              {brand_filter_sql}
            """
        ).fetchdf()
    except Exception as exc:  # noqa: BLE001
        return pd.DataFrame(), pd.DataFrame(), {
            "mode": "parquet-only",
            "reason": f"duckdb-postgres-attach-failed: {exc}",
        }

    link_query_reason = None
    try:
        link_frame = connection.execute(
            f"""
            SELECT
                country,
                brand,
                jato_model,
                jato_trim,
                jato_powertrain,
                official_model,
                official_trim,
                official_edition,
                official_powertrain,
                confidence,
                link_source
            FROM msrp_pg.msrp.jato_msrp_links
            WHERE is_active = true
              AND lower(country) IN ({country_filter_sql})
              {brand_filter_sql.replace('cp.brand', 'brand')}
            """
        ).fetchdf()
    except Exception as exc:  # noqa: BLE001
        link_frame = pd.DataFrame()
        link_query_reason = f"link-query-failed: {exc}"
    finally:
        if connection is not None:
            connection.close()

    candidates = _build_positioning_current_price_candidates(current_price_frame)
    link_candidates = _build_positioning_jato_link_candidates(link_frame)
    meta = {
        "mode": "duckdb-postgres-attach",
        "candidateRows": int(len(candidates)),
        "linkCandidateRows": int(len(link_candidates)),
        "countryCandidates": country_candidates,
        "brandCandidates": brand_candidates,
    }
    if link_query_reason:
        meta["linkReason"] = link_query_reason
    if candidates.empty:
        meta["reason"] = "no-current-prices"
        return pd.DataFrame(), link_candidates, meta
    return candidates, link_candidates, meta


def _apply_positioning_current_price_overlay(
    frame: pd.DataFrame,
    current_price_candidates: pd.DataFrame,
    jato_link_candidates: pd.DataFrame | None = None,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    if frame.empty:
        return frame, {"mode": "parquet-only", "reason": "no-positioning-rows"}
    if current_price_candidates.empty:
        return frame, {"mode": "parquet-only", "reason": "no-current-price-candidates"}
    if duckdb is None:
        return frame, {"mode": "parquet-only", "reason": "duckdb-unavailable"}

    working = frame.copy()
    working["__row_id"] = range(len(working))
    if "__trim" in working.columns:
        working["__trim"] = working["__trim"].fillna("").astype(str).str.strip()
    else:
        working["__trim"] = ""
    working["__brand_norm"] = working["__brand"].map(_normalize_overlay_key)
    working["__model_norm"] = working["__model"].map(_normalize_overlay_key)
    working["__trim_norm"] = working["__trim"].map(_normalize_overlay_key)
    working["__powertrain_norm"] = working["__powertrain"].map(_normalize_overlay_key)
    link_candidates = (
        jato_link_candidates.copy()
        if jato_link_candidates is not None
        else pd.DataFrame(
            columns=[
                "brand_norm",
                "jato_model_norm",
                "jato_trim_norm",
                "jato_powertrain_norm",
                "official_model_norm",
                "official_trim_norm",
                "official_powertrain_norm",
                "confidence",
                "link_source",
            ]
        )
    )

    connection = None
    try:
        connection = duckdb.connect(database=":memory:")
        connection.register("parquet_rows", working)
        connection.register("current_price_rows", current_price_candidates)
        connection.register("link_rows", link_candidates)
        overlay = connection.execute(
            """
            WITH link_matched AS (
                SELECT
                    parquet_rows.__row_id AS row_id,
                    current_price_rows.current_msrp_value,
                    current_price_rows.currency,
                    current_price_rows.source_url,
                    current_price_rows.match_confidence,
                    current_price_rows.updated_at_utc,
                    current_price_rows.match_variant,
                    current_price_rows.source_tier,
                    current_price_rows.source_code,
                    current_price_rows.source_type,
                    COALESCE(link_rows.confidence, 0) AS link_confidence,
                    COALESCE(link_rows.link_source, '') AS link_source,
                    'link' AS overlay_strategy,
                    CASE
                        WHEN parquet_rows.__trim_norm <> ''
                             AND current_price_rows.trim_norm <> ''
                             AND parquet_rows.__trim_norm = current_price_rows.trim_norm
                            THEN 0
                        WHEN parquet_rows.__trim_norm <> ''
                             AND current_price_rows.trim_norm <> ''
                             AND (
                                strpos(parquet_rows.__trim_norm, current_price_rows.trim_norm) > 0
                                OR strpos(current_price_rows.trim_norm, parquet_rows.__trim_norm) > 0
                             )
                            THEN 1
                        WHEN parquet_rows.__trim_norm = '' OR current_price_rows.trim_norm = ''
                            THEN 2
                        ELSE 3
                    END AS trim_rank,
                    CASE
                        WHEN parquet_rows.__powertrain_norm <> ''
                             AND parquet_rows.__powertrain_norm = current_price_rows.powertrain_norm
                            THEN 0
                        WHEN parquet_rows.__powertrain_norm = '' OR current_price_rows.powertrain_norm = ''
                            THEN 1
                        ELSE 2
                    END AS powertrain_rank,
                    0 AS match_variant_rank
                FROM parquet_rows
                JOIN link_rows
                  ON parquet_rows.__brand_norm = link_rows.brand_norm
                 AND parquet_rows.__model_norm = link_rows.jato_model_norm
                 AND (
                    parquet_rows.__powertrain_norm = ''
                    OR link_rows.jato_powertrain_norm = ''
                    OR parquet_rows.__powertrain_norm = link_rows.jato_powertrain_norm
                 )
                 AND (
                    parquet_rows.__trim_norm = ''
                    OR link_rows.jato_trim_norm = ''
                    OR parquet_rows.__trim_norm = link_rows.jato_trim_norm
                    OR strpos(parquet_rows.__trim_norm, link_rows.jato_trim_norm) > 0
                    OR strpos(link_rows.jato_trim_norm, parquet_rows.__trim_norm) > 0
                 )
                JOIN current_price_rows
                  ON current_price_rows.match_variant = 'official'
                 AND parquet_rows.__brand_norm = current_price_rows.brand_norm
                 AND current_price_rows.model_norm = link_rows.official_model_norm
                 AND (
                    link_rows.official_powertrain_norm = ''
                    OR current_price_rows.powertrain_norm = ''
                    OR link_rows.official_powertrain_norm = current_price_rows.powertrain_norm
                 )
                 AND (
                    link_rows.official_trim_norm = ''
                    OR current_price_rows.trim_norm = ''
                    OR link_rows.official_trim_norm = current_price_rows.trim_norm
                    OR strpos(link_rows.official_trim_norm, current_price_rows.trim_norm) > 0
                    OR strpos(current_price_rows.trim_norm, link_rows.official_trim_norm) > 0
                 )
            ),
            direct_matched AS (
                SELECT
                    parquet_rows.__row_id AS row_id,
                    current_price_rows.current_msrp_value,
                    current_price_rows.currency,
                    current_price_rows.source_url,
                    current_price_rows.match_confidence,
                    current_price_rows.updated_at_utc,
                    current_price_rows.match_variant,
                    current_price_rows.source_tier,
                    current_price_rows.source_code,
                    current_price_rows.source_type,
                    0.0 AS link_confidence,
                    '' AS link_source,
                    'direct' AS overlay_strategy,
                    CASE
                        WHEN parquet_rows.__trim_norm <> ''
                             AND current_price_rows.trim_norm <> ''
                             AND parquet_rows.__trim_norm = current_price_rows.trim_norm
                            THEN 0
                        WHEN parquet_rows.__trim_norm <> ''
                             AND current_price_rows.trim_norm <> ''
                             AND (
                                strpos(parquet_rows.__trim_norm, current_price_rows.trim_norm) > 0
                                OR strpos(current_price_rows.trim_norm, parquet_rows.__trim_norm) > 0
                             )
                            THEN 1
                        WHEN parquet_rows.__trim_norm = '' OR current_price_rows.trim_norm = ''
                            THEN 2
                        ELSE 3
                    END AS trim_rank,
                    CASE
                        WHEN parquet_rows.__powertrain_norm <> ''
                             AND parquet_rows.__powertrain_norm = current_price_rows.powertrain_norm
                            THEN 0
                        WHEN parquet_rows.__powertrain_norm = '' OR current_price_rows.powertrain_norm = ''
                            THEN 1
                        ELSE 2
                    END AS powertrain_rank,
                    CASE
                        WHEN current_price_rows.match_variant = 'jato' THEN 0
                        ELSE 1
                    END AS match_variant_rank
                FROM parquet_rows
                JOIN current_price_rows
                  ON parquet_rows.__brand_norm = current_price_rows.brand_norm
                 AND parquet_rows.__model_norm = current_price_rows.model_norm
                 AND (
                    parquet_rows.__powertrain_norm = ''
                    OR current_price_rows.powertrain_norm = ''
                    OR parquet_rows.__powertrain_norm = current_price_rows.powertrain_norm
                 )
                 AND (
                    parquet_rows.__trim_norm = ''
                    OR current_price_rows.trim_norm = ''
                    OR parquet_rows.__trim_norm = current_price_rows.trim_norm
                    OR strpos(parquet_rows.__trim_norm, current_price_rows.trim_norm) > 0
                    OR strpos(current_price_rows.trim_norm, parquet_rows.__trim_norm) > 0
                 )
            ),
            matched AS (
                SELECT * FROM link_matched
                UNION ALL
                SELECT * FROM direct_matched
            ),
            ranked AS (
                SELECT
                    *,
                    ROW_NUMBER() OVER (
                        PARTITION BY row_id
                        ORDER BY
                            CASE overlay_strategy
                                WHEN 'link' THEN 0
                                ELSE 1
                            END,
                            trim_rank,
                            powertrain_rank,
                            match_variant_rank,
                            COALESCE(source_tier, 3) ASC,
                            COALESCE(link_confidence, 0) DESC,
                            COALESCE(match_confidence, 0) DESC,
                            updated_at_utc DESC,
                            current_msrp_value DESC
                    ) AS match_rank
                FROM matched
            )
            SELECT
                row_id,
                current_msrp_value,
                currency,
                source_url,
                match_confidence,
                updated_at_utc,
                match_variant
                ,source_tier,
                source_code,
                source_type,
                link_confidence,
                link_source,
                overlay_strategy
            FROM ranked
            WHERE match_rank = 1
            """
        ).fetchdf()
    except Exception as exc:  # noqa: BLE001
        return frame, {"mode": "parquet-only", "reason": f"duckdb-overlay-failed: {exc}"}
    finally:
        if connection is not None:
            connection.close()

    if overlay.empty:
        return frame, {"mode": "parquet-only", "reason": "no-overlay-matches"}

    merged = working.merge(
        overlay,
        how="left",
        left_on="__row_id",
        right_on="row_id",
    )
    merged["__msrp_parquet"] = merged["__msrp"]
    overlay_mask = pd.to_numeric(
        merged["current_msrp_value"],
        errors="coerce",
    ).fillna(0.0) > 0
    merged.loc[overlay_mask, "__msrp"] = pd.to_numeric(
        merged.loc[overlay_mask, "current_msrp_value"],
        errors="coerce",
    ).fillna(0.0)
    merged["__msrp_source"] = "parquet"
    merged.loc[overlay_mask, "__msrp_source"] = "current_prices"
    merged["__msrp_source_url"] = merged["source_url"].fillna("")
    merged["__msrp_match_variant"] = merged["match_variant"].fillna("")
    merged["__msrp_overlay_strategy"] = merged["overlay_strategy"].fillna("")
    merged["__msrp_match_confidence"] = pd.to_numeric(
        merged["match_confidence"],
        errors="coerce",
    ).fillna(0.0)
    merged["__msrp_source_tier"] = pd.to_numeric(
        merged["source_tier"],
        errors="coerce",
    ).fillna(0).astype(int)
    merged["__msrp_source_code"] = merged["source_code"].fillna("")
    merged["__msrp_source_type"] = merged["source_type"].fillna("")
    merged["__msrp_link_confidence"] = pd.to_numeric(
        merged["link_confidence"],
        errors="coerce",
    ).fillna(0.0)
    merged["__msrp_link_source"] = merged["link_source"].fillna("")
    merged = merged.drop(
        columns=[
            "row_id",
            "current_msrp_value",
            "currency",
            "source_url",
            "match_confidence",
            "updated_at_utc",
            "match_variant",
            "source_tier",
            "source_code",
            "source_type",
            "link_confidence",
            "link_source",
            "overlay_strategy",
        ],
        errors="ignore",
    )
    link_matches = 0
    direct_matches = 0
    if not overlay.empty and "overlay_strategy" in overlay.columns:
        strategies = overlay["overlay_strategy"].fillna("")
        link_matches = int((strategies == "link").sum())
        direct_matches = int((strategies == "direct").sum())
    return merged, {
        "mode": "duckdb-overlay",
        "matchedRows": int(overlay_mask.sum()),
        "matchedModels": int(merged.loc[overlay_mask, "__model"].nunique()),
        "linkMatches": link_matches,
        "directMatches": direct_matches,
    }


def _normalize_powertrain(value: object) -> str:
    text = _coerce_text(value).upper()
    if not text or text == "?":
        return "OTHER"
    if text == "COMBUSTION":
        return "ICE"
    if text == "EREV":
        return "REEV"
    if text == "FCEV":
        return "FCV"
    return text


def _normalize_origin(value: object) -> str:
    text = _coerce_text(value)
    if not text or text == "?":
        return "其他"
    if text == "中系2":
        return "中系"
    if text in PRIMARY_ORIGINS:
        return text
    return text or "其他"


def _normalize_segment_lookup(value: str) -> str:
    return value.replace("-", "").replace(" ", "").upper()


def _resolve_body_type_list(requested: list[str], available: list[str]) -> list[str]:
    """Resolve requested body type names to those actually available in the data."""
    if not available:
        return []
    if not requested:
        return []
    available_set = {bt.strip() for bt in available}
    return [bt for bt in requested if bt.strip() in available_set]


def _resolve_segment_value(requested_segment: str | None, available_segments: list[str], fallback: str) -> str:
    if not available_segments:
        return fallback
    normalized_lookup = {_normalize_segment_lookup(segment): segment for segment in available_segments}
    if requested_segment:
        hit = normalized_lookup.get(_normalize_segment_lookup(requested_segment))
        if hit:
            return hit
    fallback_hit = normalized_lookup.get(_normalize_segment_lookup(fallback))
    if fallback_hit:
        return fallback_hit
    return available_segments[0]


def _resolve_segment_list(requested: list[str], available_segments: list[str], fallbacks: list[str]) -> list[str]:
    """Resolve a list of requested segment names to those actually available."""
    if not available_segments:
        return fallbacks
    normalized_lookup = {_normalize_segment_lookup(segment): segment for segment in available_segments}
    resolved = []
    for seg in requested:
        hit = normalized_lookup.get(_normalize_segment_lookup(seg))
        if hit and hit not in resolved:
            resolved.append(hit)
    if not resolved:
        for fb in fallbacks:
            hit = normalized_lookup.get(_normalize_segment_lookup(fb))
            if hit:
                resolved.append(hit)
                break
        if not resolved:
            resolved.append(available_segments[0])
    return resolved


def _segment_display_label(segment: str) -> str:
    return segment.replace(" ", "-").replace("及以上", "+")


def _segment_matrix_bucket(segment: object) -> str | None:
    text = _coerce_text(segment)
    if not text:
        return None
    if text.startswith("SUV A00"):
        return "SUV-A00"
    if text.startswith("SUV A0"):
        return "SUV-A0"
    if text == "SUV A":
        return "SUV-A"
    if text.startswith("SUV B") or text.startswith("SUV C") or text.startswith("SUV D"):
        return "≥SUV-B"
    if text.startswith("Car A00"):
        return "SD-A00"
    if text.startswith("Car A0"):
        return "SD-A0"
    if text == "Car A":
        return "SD-A"
    if text.startswith("Car B"):
        return "SD-B"
    if text.startswith("Car C") or text.startswith("Car D") or text.startswith("Car E"):
        return "SD-C"
    return None


def _delta_payload(current_value: float, base_value: float) -> dict[str, Any]:
    current = float(current_value or 0.0)
    base = float(base_value or 0.0)
    if base == 0:
        if current == 0:
            return {"value": None, "display": "-", "tone": "neutral"}
        return {"value": None, "display": "New", "tone": "new"}
    delta = current / base - 1.0
    if delta > 0:
        tone = "positive"
    elif delta < 0:
        tone = "negative"
    else:
        tone = "neutral"
    return {
        "value": float(delta),
        "display": f"{delta * 100:.1f}%",
        "tone": tone,
    }


def _metric_cell(value: float, kind: str) -> dict[str, Any]:
    numeric_value = float(value or 0.0)
    if kind == "volume":
        return {"value": numeric_value, "display": f"{numeric_value:,.0f}", "tone": "neutral"}
    if kind == "share":
        return {"value": numeric_value, "display": f"{numeric_value * 100:.1f}%", "tone": "neutral"}
    if kind == "percent":
        return {"value": numeric_value, "display": f"{numeric_value * 100:.1f}%", "tone": "neutral"}
    raise ValueError(f"Unsupported metric cell kind: {kind}")


def _safe_share(numerator: float, denominator: float) -> float:
    if not denominator:
        return 0.0
    return float(numerator / denominator)


def _ensure_numeric_columns(frame: pd.DataFrame, columns: list[str]) -> pd.DataFrame:
    for column in columns:
        if column in frame.columns:
            frame[column] = pd.to_numeric(frame[column], errors="coerce").fillna(0.0)
    return frame


@lru_cache(maxsize=8)
def _country_options(dataset_token: str) -> list[dict[str, str]]:
    columns = _resolve_columns(dataset_token)
    selected_columns = [columns.country_value]
    if columns.country_label and columns.country_label != columns.country_value:
        selected_columns.append(columns.country_label)
    table = repo._open_dataset().to_table(columns=selected_columns)
    frame = table.to_pandas().fillna("")
    if columns.country_label and columns.country_label in frame.columns:
        pairs = (
            frame[[columns.country_value, columns.country_label]]
            .drop_duplicates()
            .sort_values([columns.country_label, columns.country_value])
        )
    else:
        pairs = (
            frame[[columns.country_value]]
            .drop_duplicates()
            .assign(**{columns.country_value: lambda df: df[columns.country_value].astype(str)})
            .sort_values(columns.country_value)
        )
        pairs["__label"] = pairs[columns.country_value]
        return [
            {"value": str(row[columns.country_value]).strip(), "label": str(row["__label"]).strip()}
            for _, row in pairs.iterrows()
            if str(row[columns.country_value]).strip()
        ]
    return [
        {
            "value": str(row[columns.country_value]).strip(),
            "label": str(row[columns.country_label]).strip() or str(row[columns.country_value]).strip(),
        }
        for _, row in pairs.iterrows()
        if str(row[columns.country_value]).strip()
    ]


def _available_periods(columns: ColumnMap) -> list[str]:
    return [_month_column_to_period(column) for column in columns.month_columns]


def _window_periods(available_periods: list[str], resolved_period: str, size: int) -> list[str]:
    if resolved_period not in available_periods:
        return available_periods[-size:]
    end_index = available_periods.index(resolved_period) + 1
    start_index = max(0, end_index - max(1, int(size)))
    return available_periods[start_index:end_index]


def _window_periods_if_present(
    available_periods: list[str],
    target_period: str | None,
    size: int,
) -> list[str]:
    if not target_period or target_period not in available_periods:
        return []
    end_index = available_periods.index(target_period) + 1
    start_index = max(0, end_index - max(1, int(size)))
    return available_periods[start_index:end_index]


def _ytd_periods(available_periods: list[str], target_period: str) -> list[str]:
    target = pd.Period(target_period, freq="M")
    return [
        period
        for period in available_periods
        if pd.Period(period, freq="M").year == target.year
        and pd.Period(period, freq="M").month <= target.month
    ]


def _normalize_period_range(
    available_periods: list[str],
    time_range: dict[str, str] | None,
    resolved_period: str,
) -> list[str] | None:
    return _resolve_period_range_detail(
        available_periods,
        time_range,
        resolved_period,
    )["periods"]


def _resolve_period_range_detail(
    available_periods: list[str],
    time_range: dict[str, str] | None,
    resolved_period: str,
) -> dict[str, Any]:
    if not time_range:
        return {
            "periods": None,
            "requestedTimeRange": None,
            "resolvedTimeRange": None,
            "timeRangeFallbackApplied": False,
            "rangeReordered": False,
        }
    start = str(time_range.get("start") or "").strip()
    end = str(time_range.get("end") or "").strip() or resolved_period
    if not start and not end:
        return {
            "periods": None,
            "requestedTimeRange": None,
            "resolvedTimeRange": None,
            "timeRangeFallbackApplied": False,
            "rangeReordered": False,
        }
    normalized_start = _normalize_period_text(start)
    normalized_end = _normalize_period_text(end)
    start_period = (
        normalized_start
        if normalized_start in available_periods
        else available_periods[0]
    )
    end_period = (
        normalized_end
        if normalized_end in available_periods
        else resolved_period
    )
    start_index = available_periods.index(start_period)
    end_index = available_periods.index(end_period)
    range_reordered = start_index > end_index
    if start_index > end_index:
        start_index, end_index = end_index, start_index
    periods = available_periods[start_index:end_index + 1]
    active_periods = periods if len(periods) > 1 else None
    requested_range = {"start": start, "end": end}
    resolved_range = (
        {"start": periods[0], "end": periods[-1]}
        if periods
        else None
    )
    fallback_applied = (
        (normalized_start != start_period)
        or (normalized_end != end_period)
        or range_reordered
    )
    return {
        "periods": active_periods,
        "requestedTimeRange": requested_range,
        "resolvedTimeRange": resolved_range,
        "timeRangeFallbackApplied": fallback_applied,
        "rangeReordered": range_reordered,
    }


def _country_request_matches(
    requested_country: str | None,
    selected_country: dict[str, str],
) -> bool:
    requested = str(requested_country or "").strip().lower()
    if not requested:
        return True
    return requested in {
        selected_country["value"].strip().lower(),
        selected_country["label"].strip().lower(),
    }


def _build_market_scan_data_quality(
    *,
    requested_country: str | None,
    selected_country: dict[str, str],
    requested_period: str | None,
    resolved_period: str,
    range_detail: dict[str, Any],
    requested_fuels: list[str],
    available_fuels: list[str],
    selected_fuels: list[str],
    source_row_count: int,
    filtered_row_count: int,
) -> dict[str, Any]:
    normalized_requested_period = _normalize_period_text(requested_period)
    period_fallback_applied = bool(str(requested_period or "").strip()) and (
        normalized_requested_period != resolved_period
    )
    country_fallback_applied = not _country_request_matches(requested_country, selected_country)
    normalized_requested_fuels = [
        str(value).strip().upper()
        for value in requested_fuels
        if str(value).strip()
    ]
    unavailable_fuels = [
        fuel for fuel in normalized_requested_fuels
        if fuel not in available_fuels
    ]
    requested_available_fuels = [
        fuel for fuel in available_fuels
        if fuel in normalized_requested_fuels
    ]
    fuel_fallback_applied = bool(normalized_requested_fuels) and not requested_available_fuels
    excluded_fuel_rows = max(0, int(source_row_count) - int(filtered_row_count))

    warnings: list[str] = []
    if country_fallback_applied:
        warnings.append(
            f"Requested country {requested_country} is unavailable. Showing {selected_country['label']}."
        )
    if period_fallback_applied:
        warnings.append(
            f"Requested period {requested_period} is unavailable. Showing {resolved_period}."
        )
    if range_detail.get("timeRangeFallbackApplied"):
        resolved_range = range_detail.get("resolvedTimeRange")
        if isinstance(resolved_range, dict):
            warnings.append(
                "Requested custom range was normalized to "
                f"{resolved_range.get('start')} - {resolved_range.get('end')}."
            )
    if unavailable_fuels:
        warnings.append(
            "Requested fuel filters are unavailable in this country: "
            + ", ".join(unavailable_fuels)
            + "."
        )
    if excluded_fuel_rows:
        warnings.append(
            f"MarketScan fuel scope excludes {excluded_fuel_rows} source rows outside the selected fuel set; dashboard all-market totals can differ."
        )

    return {
        "requestedCountry": requested_country,
        "resolvedCountry": selected_country["value"],
        "resolvedCountryLabel": selected_country["label"],
        "countryFallbackApplied": country_fallback_applied,
        "requestedPeriod": requested_period,
        "normalizedRequestedPeriod": normalized_requested_period,
        "resolvedPeriod": resolved_period,
        "periodFallbackApplied": period_fallback_applied,
        "requestedTimeRange": range_detail.get("requestedTimeRange"),
        "resolvedTimeRange": range_detail.get("resolvedTimeRange"),
        "timeRangeFallbackApplied": bool(range_detail.get("timeRangeFallbackApplied")),
        "requestedFuelTypes": normalized_requested_fuels,
        "resolvedFuelTypes": selected_fuels,
        "unavailableFuelTypes": unavailable_fuels,
        "fuelFallbackApplied": fuel_fallback_applied,
        "fuelRowsExcluded": excluded_fuel_rows,
        "totalSourceRows": int(source_row_count),
        "filteredSourceRows": int(filtered_row_count),
        "warnings": warnings,
    }


def _shifted_periods_if_present(
    periods: list[str],
    available_periods: list[str],
    delta_months: int,
) -> list[str]:
    shifted: list[str] = []
    for period in periods:
        candidate = _shift_period(period, delta_months)
        if candidate in available_periods:
            shifted.append(candidate)
    return shifted


def _normalize_positioning_sales_mode(value: str | None) -> str:
    normalized = str(value or "").strip().lower()
    return normalized if normalized in POSITIONING_SALES_MODES else "month"


def _resolve_positioning_sales_window(
    available_periods: list[str],
    resolved_period: str,
    sales_mode: str,
    custom_periods: list[str] | None = None,
) -> tuple[list[str], str, str]:
    if custom_periods:
        return custom_periods, "Custom period", "Custom Range Sales"
    normalized_mode = _normalize_positioning_sales_mode(sales_mode)
    if normalized_mode == "ytd":
        periods = _ytd_periods(available_periods, resolved_period)
        return periods, "YTD", "YTD Sales"
    if normalized_mode == "rolling12":
        periods = _window_periods(available_periods, resolved_period, 12)
        return periods, "Rolling 12M", "Rolling 12M Sales"
    return [resolved_period], "Month", "Current Month Sales"


def _series_sum(frame: pd.DataFrame, columns: list[str]) -> pd.Series:
    present_columns = [column for column in columns if column in frame.columns]
    if not present_columns:
        return pd.Series(0.0, index=frame.index)
    return frame[present_columns].sum(axis=1)


def _ranked_index(series: pd.Series) -> list[tuple[str, float]]:
    cleaned = series.fillna(0.0)
    cleaned = cleaned[cleaned > 0].sort_values(ascending=False)
    return [(str(index), float(value)) for index, value in cleaned.items()]


def _volume_by_group(frame: pd.DataFrame, group_column: str, period_columns: list[str]) -> pd.DataFrame:
    present_columns = [column for column in period_columns if column in frame.columns]
    if frame.empty or not present_columns:
        return pd.DataFrame(columns=present_columns)
    grouped = frame.groupby(group_column, dropna=False)[present_columns].sum(numeric_only=True)
    return grouped.fillna(0.0)


def _total_volume(frame: pd.DataFrame, period_columns: list[str]) -> float:
    present_columns = [column for column in period_columns if column in frame.columns]
    if not present_columns or frame.empty:
        return 0.0
    return float(frame[present_columns].sum(axis=1).sum())


def _build_brand_ranking_items(
    frame: pd.DataFrame,
    current_columns: list[str],
    prior_columns: list[str],
    prior_month_columns: list[str],
    ranking_limit: int,
    *,
    include_model_breakdown: bool = False,
) -> list[dict[str, Any]]:
    current_series = _series_sum(frame, current_columns)
    prior_series = _series_sum(frame, prior_columns)
    prior_month_series = _series_sum(frame, prior_month_columns)
    summary_data: dict[str, Any] = {
        "brand": frame["__brand"],
        "current": current_series,
        "prior": prior_series,
        "prior_month": prior_month_series,
    }
    if include_model_breakdown and "__model" in frame.columns:
        summary_data["model"] = frame["__model"]
    if include_model_breakdown and "__powertrain" in frame.columns:
        summary_data["powertrain"] = frame["__powertrain"]
    summary = pd.DataFrame(summary_data)
    grouped = summary.groupby("brand", dropna=False)[["current", "prior", "prior_month"]].sum(numeric_only=True)
    grouped = grouped[grouped["current"] > 0].sort_values("current", ascending=False)
    total_current = float(grouped["current"].sum()) or 0.0
    grouped = grouped.head(max(1, int(ranking_limit)))
    model_grouped = (
        summary.groupby(["brand", "model", "powertrain"], dropna=False)[["current"]].sum(numeric_only=True)
        if include_model_breakdown and "model" in summary.columns and "powertrain" in summary.columns else
        None
    )
    items: list[dict[str, Any]] = []
    for rank, (brand, row) in enumerate(grouped.iterrows(), start=1):
        current_value = float(row["current"])
        prior_value = float(row["prior"])
        prior_month_value = float(row["prior_month"])
        item = {
            "rank": rank,
            "brand": str(brand),
            "volume": current_value,
            "sharePct": _safe_share(current_value, total_current),
            "shareDisplay": f"{_safe_share(current_value, total_current) * 100:.1f}%",
            "priorVolume": prior_value,
            "priorMonthVolume": prior_month_value,
            "mom": _delta_payload(current_value, prior_month_value),
            "yoy": _delta_payload(current_value, prior_value),
            "barPct": _safe_share(current_value, float(grouped["current"].max()) or 1.0),
        }
        if include_model_breakdown and model_grouped is not None:
            item["modelBreakdown"] = _build_brand_model_breakdown(
                model_grouped,
                brand=str(brand),
                brand_total=current_value,
                limit=MONTHLY_BRAND_MODEL_STACK_LIMIT,
            )
        items.append(item)
    return items


def _build_brand_model_breakdown(
    model_grouped: pd.DataFrame,
    *,
    brand: str,
    brand_total: float,
    limit: int,
) -> list[dict[str, Any]]:
    if brand_total <= 0 or model_grouped.empty:
        return []

    try:
        brand_rows = model_grouped.xs(brand, level="brand")
    except KeyError:
        return []

    if "current" not in brand_rows:
        return []

    model_series = brand_rows.groupby(level="model")["current"].sum()
    ranked_models = _ranked_index(model_series)
    if not ranked_models:
        return []

    items: list[dict[str, Any]] = []
    remaining_volume = 0.0
    for index, (model_name, volume) in enumerate(ranked_models):
        if index >= limit:
            remaining_volume += float(volume)
            continue
        normalized_model = str(model_name).strip() or "Unknown"
        current_value = float(volume)
        model_rows = brand_rows.xs(model_name, level="model")
        if isinstance(model_rows, pd.Series):
            powertrain_series = model_rows
        else:
            powertrain_series = model_rows["current"]
        ranked_powertrains = _ranked_index(powertrain_series)
        dominant_powertrain = (
            str(ranked_powertrains[0][0]).strip().upper()
            if ranked_powertrains else
            "OTHER"
        )
        items.append(
            {
                "model": normalized_model,
                "volume": current_value,
                "sharePct": _safe_share(current_value, brand_total),
                "powertrain": dominant_powertrain,
            }
        )

    if remaining_volume > 0:
        items.append(
            {
                "model": "Other",
                "volume": remaining_volume,
                "sharePct": _safe_share(remaining_volume, brand_total),
                "powertrain": "OTHER",
            }
        )
    return items


def _top_n_fuels(
    frame: pd.DataFrame,
    segment_value: str,
    available_periods: list[str],
    resolved_period: str,
    n: int = 2,
) -> tuple[str, ...]:
    """Return the top *n* powertrain types by YTD volume for *segment_value*."""
    seg = frame[frame["__segment_raw"] == segment_value]
    if seg.empty:
        return FALLBACK_DRILLDOWN_FUELS[:n]
    ytd_cols = [_period_to_month_column(p) for p in _ytd_periods(available_periods, resolved_period)]
    present = [c for c in ytd_cols if c in seg.columns]
    if not present:
        return FALLBACK_DRILLDOWN_FUELS[:n]
    totals = (
        seg.groupby("__powertrain")[present]
        .sum()
        .sum(axis=1)
        .sort_values(ascending=False)
    )
    totals = totals[totals.index != "OTHER"]
    top = tuple(str(idx) for idx in totals.head(n).index)
    return top if len(top) >= n else FALLBACK_DRILLDOWN_FUELS[:n]


def _available_fuel_types(frame: pd.DataFrame) -> list[str]:
    if frame.empty:
        return list(DEFAULT_FUEL_TYPES)
    discovered = sorted({str(value).strip() for value in frame["__powertrain"].dropna().unique() if str(value).strip() and str(value).strip() != "OTHER"})
    ordered = [fuel for fuel in DEFAULT_FUEL_TYPES if fuel in discovered]
    extras = [fuel for fuel in discovered if fuel not in ordered]
    return ordered + extras


def _normalize_selected_fuels(requested_fuels: list[str], available_fuels: list[str]) -> list[str]:
    normalized = [str(value).strip().upper() for value in requested_fuels if str(value).strip()]
    if normalized:
        selected = [fuel for fuel in available_fuels if fuel in normalized]
        if selected:
            return selected
    fallback = [fuel for fuel in DEFAULT_FUEL_TYPES if fuel in available_fuels]
    return fallback or available_fuels[:]


def _available_body_types(frame: pd.DataFrame) -> list[str]:
    if frame.empty or "__body_type" not in frame.columns:
        return []
    discovered = sorted({
        str(v).strip() for v in frame["__body_type"].dropna().unique()
        if str(v).strip()
    })
    return discovered


def _available_drive_types(frame: pd.DataFrame) -> list[str]:
    if frame.empty or "__drive_type" not in frame.columns:
        return []
    discovered = sorted({
        str(v).strip() for v in frame["__drive_type"].dropna().unique()
        if str(v).strip()
    })
    return discovered


def _build_model_option_list(
    frame: pd.DataFrame,
    column: str,
    sales_column: str,
) -> list[dict[str, str]]:
    if frame.empty or column not in frame.columns or sales_column not in frame.columns:
        return []
    grouped = (
        frame.groupby(column, dropna=False)[sales_column]
        .sum()
        .sort_values(ascending=False)
    )
    return [
        {"value": str(key), "label": str(key)}
        for key in grouped.index
        if str(key).strip()
    ]


def _resolve_positioning_price_band_size(series: pd.Series) -> int:
    cleaned = pd.to_numeric(series, errors="coerce").dropna()
    cleaned = cleaned[cleaned > 0]
    if cleaned.empty:
        return 5000
    span = float(cleaned.max() - cleaned.min())
    if span <= 25_000:
        return 2_500
    if span <= 60_000:
        return 5_000
    if span <= 120_000:
        return 10_000
    if span <= 250_000:
        return 20_000
    if span <= 600_000:
        return 50_000
    return 100_000


def _format_price_band_label(start: float, end: float) -> str:
    return f"{start:,.0f}-{end:,.0f}"


def _resolve_positioning_price_window(
    series: pd.Series,
    *,
    requested_min: float | None,
    requested_max: float | None,
    band_size: int,
) -> tuple[float, float]:
    cleaned = pd.to_numeric(series, errors="coerce").dropna()
    cleaned = cleaned[cleaned > 0]
    if cleaned.empty:
        fallback_min = float(requested_min or 0.0)
        fallback_max = float(requested_max or fallback_min + band_size)
        return fallback_min, max(fallback_min + band_size, fallback_max)

    auto_min = float(cleaned.min())
    auto_max = float(cleaned.max())
    resolved_min = float(requested_min) if requested_min is not None else float(band_size * int(auto_min // band_size))
    resolved_max = float(requested_max) if requested_max is not None else float(band_size * int(auto_max // band_size) + band_size)
    if resolved_max <= resolved_min:
        resolved_max = resolved_min + band_size
    return resolved_min, resolved_max


def _resolve_positioning_length_window(
    series: pd.Series,
    *,
    requested_min: float | None,
    requested_max: float | None,
) -> tuple[float, float]:
    cleaned = pd.to_numeric(series, errors="coerce").dropna()
    cleaned = cleaned[cleaned > 0]
    fallback_min = float(requested_min or 0.0)
    fallback_max = float(requested_max) if requested_max is not None else fallback_min + 1.0
    if cleaned.empty:
        return fallback_min, max(fallback_min + 1.0, fallback_max)

    resolved_min = float(requested_min) if requested_min is not None else float(cleaned.min())
    resolved_max = float(requested_max) if requested_max is not None else float(cleaned.max())
    if resolved_max <= resolved_min:
        resolved_max = resolved_min + 1.0
    return resolved_min, resolved_max


def _filter_positioning_length_window(
    frame: pd.DataFrame,
    *,
    length_min: float | None,
    length_max: float | None,
) -> tuple[pd.DataFrame, dict[str, float]]:
    if "__length" not in frame.columns:
        resolved_min, resolved_max = _resolve_positioning_length_window(
            pd.Series(dtype=float),
            requested_min=length_min,
            requested_max=length_max,
        )
        return frame.copy(), {"min": resolved_min, "max": resolved_max}

    resolved_min, resolved_max = _resolve_positioning_length_window(
        frame["__length"],
        requested_min=length_min,
        requested_max=length_max,
    )
    if frame.empty:
        return frame.copy(), {"min": resolved_min, "max": resolved_max}
    filtered = frame[
        (frame["__length"] >= resolved_min)
        & (frame["__length"] <= resolved_max)
    ].copy()
    return filtered, {"min": resolved_min, "max": resolved_max}


def _positioning_page_rows(
    frame: pd.DataFrame,
    page_key: str,
) -> pd.DataFrame:
    if page_key == "overview":
        return frame.copy()
    if page_key == "suvAll":
        return frame[frame["__segment_raw"].str.startswith("SUV", na=False)].copy()
    if page_key == "suvA0":
        return frame[frame["__segment_raw"] == "SUV A0"].copy()
    if page_key == "suvA":
        return frame[frame["__segment_raw"] == "SUV A"].copy()
    return frame[
        frame["__segment_raw"].str.startswith(("SUV B", "SUV C", "SUV D"), na=False)
    ].copy()


def _resolve_version_comparison_segment(
    frame: pd.DataFrame,
    requested_segment: str | None,
    *,
    sales_column: str,
) -> tuple[str, list[dict[str, str]]]:
    if frame.empty or sales_column not in frame.columns:
        return "", []
    grouped = (
        frame.groupby("__segment_raw", dropna=False)[sales_column]
        .sum()
        .sort_values(ascending=False)
    )
    options = [
        {"value": str(segment), "label": str(segment)}
        for segment in grouped.index
        if str(segment).strip()
    ]
    if not options:
        return "", []
    available = {option["value"] for option in options}
    if requested_segment and requested_segment in available:
        return requested_segment, options
    preferred = next((option["value"] for option in options if option["value"] == "SUV B"), None)
    return preferred or options[0]["value"], options


def _build_all_model_options(
    frame: pd.DataFrame,
    sales_column: str,
) -> list[dict[str, Any]]:
    if frame.empty or sales_column not in frame.columns:
        return []
    group_keys = ["__model_key", "__model", "__brand"] if "__model_key" in frame.columns else ["__model"]
    grouped = (
        frame.groupby(group_keys, dropna=False)[sales_column]
        .sum()
        .sort_values(ascending=False)
    )
    options: list[dict[str, Any]] = []
    for raw_key, _sales in grouped.items():
        if isinstance(raw_key, tuple):
            model_key = str(raw_key[0])
            model = str(raw_key[1])
            brand = str(raw_key[2])
        else:
            model = str(raw_key)
            brand = ""
            model_key = model
        if model_key.strip() and model.strip():
            options.append({"value": model_key, "label": model, "brand": brand})
    return options


def _resolve_version_comparison_models(
    frame: pd.DataFrame,
    requested_models: list[str],
    *,
    sales_column: str,
    refill_models: bool = False,
) -> tuple[list[str], list[dict[str, Any]]]:
    if frame.empty or sales_column not in frame.columns:
        return [], []
    options = _build_all_model_options(frame, sales_column)
    if not options:
        return [], []
    if refill_models:
        return [option["value"] for option in options[:3]], options
    available = {option["value"] for option in options}
    legacy_lookup: dict[str, str] = {}
    for option in options:
        label = str(option.get("label", "")).strip()
        if label and label not in legacy_lookup:
            legacy_lookup[label] = str(option["value"])
    selected: list[str] = []
    seen: set[str] = set()
    for model in requested_models:
        normalized = str(model).strip()
        resolved = normalized if normalized in available else legacy_lookup.get(normalized, "")
        if not resolved or resolved in seen:
            continue
        selected.append(resolved)
        seen.add(resolved)
        if len(selected) >= VERSION_COMPARISON_MODEL_LIMIT:
            break
    if selected:
        return selected, options
    return [option["value"] for option in options[:3]], options


def _build_version_comparison_focus_range(
    bubble_items: list[dict[str, Any]],
    *,
    fallback_msrp_min: float,
    fallback_msrp_max: float,
    price_step: int,
) -> dict[str, float] | None:
    if not bubble_items:
        return None

    lengths = [float(item["length"]) for item in bubble_items if float(item.get("length") or 0) > 0]
    msrps = [float(item["msrp"]) for item in bubble_items if float(item.get("msrp") or 0) > 0]
    if not lengths or not msrps:
        return None

    length_min_raw = min(lengths)
    length_max_raw = max(lengths)
    length_span = length_max_raw - length_min_raw
    length_padding = max(length_span * 0.08, 80.0)
    length_min = max(0.0, float(math.floor((length_min_raw - length_padding) / 50.0) * 50.0))
    length_max = float(math.ceil((length_max_raw + length_padding) / 50.0) * 50.0)
    if length_max <= length_min:
        length_max = length_min + 100.0

    msrp_min_raw = min(msrps)
    msrp_max_raw = max(msrps)
    msrp_span = msrp_max_raw - msrp_min_raw
    resolved_price_step = max(float(price_step or 1000), 1.0)
    msrp_padding = max(msrp_span * 0.1, resolved_price_step)
    msrp_min = max(0.0, float(math.floor((msrp_min_raw - msrp_padding) / resolved_price_step) * resolved_price_step))
    msrp_max = float(math.ceil((msrp_max_raw + msrp_padding) / resolved_price_step) * resolved_price_step)
    if msrp_max <= msrp_min:
        msrp_max = msrp_min + resolved_price_step

    if fallback_msrp_max > fallback_msrp_min:
        msrp_min = max(0.0, msrp_min)
        msrp_max = max(msrp_max, msrp_min + resolved_price_step)

    return {
        "lengthMin": length_min,
        "lengthMax": length_max,
        "msrpMin": msrp_min,
        "msrpMax": msrp_max,
    }


def _build_version_comparison_bubble_items(
    frame: pd.DataFrame,
    *,
    sales_column: str,
    msrp_min: float | None = None,
    msrp_max: float | None = None,
) -> list[dict[str, Any]]:
    if frame.empty or sales_column not in frame.columns:
        return []
    working = frame.copy()
    if "__brand" not in working.columns:
        working["__brand"] = ""
    if "__model_key" not in working.columns:
        brand_text = working["__brand"].where(working["__brand"].notna(), "").astype(str).str.strip()
        model_text = working["__model"].where(working["__model"].notna(), "").astype(str).str.strip()
        working["__model_key"] = brand_text + "::" + model_text
    working["__sales"] = pd.to_numeric(working[sales_column], errors="coerce").fillna(0.0)
    working = working[working["__sales"] > 0]
    if working.empty:
        return []
    grouped = working.groupby(
        ["__model_key", "__brand", "__model", "__version", "__trim", "__powertrain"],
        dropna=False,
    )
    aggregated = grouped.agg(
        Length=("__length", "median"),
        MSRP=("__msrp", "median"),
        MsrpMin=("__msrp", "min"),
        MsrpMax=("__msrp", "max"),
        Sales=("__sales", "sum"),
        VariantCount=("__version", "size"),
    ).reset_index()
    aggregated = aggregated[
        (aggregated["Length"] > 0)
        & (aggregated["MSRP"] > 0)
        & (aggregated["Sales"] > 0)
    ].copy()
    if aggregated.empty:
        return []
    if msrp_min is not None:
        aggregated = aggregated[aggregated["MSRP"] >= float(msrp_min)]
    if msrp_max is not None:
        aggregated = aggregated[aggregated["MSRP"] <= float(msrp_max)]
    if aggregated.empty:
        return []
    aggregated = aggregated.sort_values(["Sales", "MSRP"], ascending=[False, True])
    return [
        {
            "modelKey": str(row["__model_key"]),
            "brand": str(row["__brand"]),
            "model": str(row["__model"]),
            "version": str(row["__version"]),
            "trim": str(row["__trim"]),
            "powertrain": str(row["__powertrain"]),
            "length": float(row["Length"]),
            "msrp": float(row["MSRP"]),
            "msrpMin": float(row["MsrpMin"]),
            "msrpMax": float(row["MsrpMax"]),
            "sales": float(row["Sales"]),
            "variantCount": int(row["VariantCount"]),
        }
        for _, row in aggregated.iterrows()
    ]


def _build_version_comparison_page_payload(
    frame: pd.DataFrame,
    *,
    title: str,
    subtitle: str,
    sales_column: str,
    sales_metric_label: str,
    sales_metric_detail: str,
    selected_fuels: list[str],
    msrp_min: float | None,
    msrp_max: float | None,
    price_band_size: int | None,
) -> dict[str, Any]:
    price_bands = _build_positioning_price_bands(
        frame,
        sales_column=sales_column,
        selected_fuels=selected_fuels,
        msrp_min=msrp_min,
        msrp_max=msrp_max,
        band_size=price_band_size,
    )
    range_min = price_bands["range"]["min"]
    range_max = price_bands["range"]["max"]
    range_frame = frame[
        (frame["__msrp"] >= range_min)
        & (frame["__msrp"] <= range_max)
    ].copy()
    bubble_items = _build_version_comparison_bubble_items(
        range_frame,
        sales_column=sales_column,
        msrp_min=range_min,
        msrp_max=range_max,
    )
    focus_range = _build_version_comparison_focus_range(
        bubble_items,
        fallback_msrp_min=range_min,
        fallback_msrp_max=range_max,
        price_step=price_bands["bandSize"],
    )
    total_sales = float(pd.to_numeric(range_frame[sales_column], errors="coerce").fillna(0.0).sum()) if sales_column in range_frame.columns else 0.0
    model_count = int(range_frame["__model_key"].nunique()) if "__model_key" in range_frame.columns else int(range_frame["__model"].nunique()) if "__model" in range_frame.columns else 0
    version_count = len(bubble_items)
    lead_version = bubble_items[0]["version"] if bubble_items else "-"
    return {
        "title": title,
        "subtitle": subtitle,
        "summaryText": (
            f"{subtitle} · {total_sales:,.0f} units across {model_count} models and {version_count} versions."
        ) if total_sales > 0 else f"{subtitle} · No data for these filters.",
        "metrics": [
            {"label": sales_metric_label, "value": total_sales, "detail": sales_metric_detail},
            {"label": "Compared Models", "value": model_count, "detail": "Models in comparison"},
            {"label": "Visible Versions", "value": version_count, "detail": "Version bubbles"},
            {"label": "Lead Version", "value": lead_version, "detail": "Best-selling version"},
        ],
        "priceBands": price_bands,
        "bubbleChart": {
            "items": bubble_items,
        },
        "focusRange": focus_range,
    }


def _build_positioning_price_bands(
    frame: pd.DataFrame,
    *,
    sales_column: str,
    selected_fuels: list[str],
    msrp_min: float | None = None,
    msrp_max: float | None = None,
    band_size: int | None = None,
) -> dict[str, Any]:
    if frame.empty or sales_column not in frame.columns:
        return {"bandSize": int(band_size or 5000), "range": {"min": float(msrp_min or 0.0), "max": float(msrp_max or 0.0)}, "items": []}

    working = frame.copy()
    working["__sales"] = pd.to_numeric(working[sales_column], errors="coerce").fillna(0.0)
    working = working[working["__sales"] > 0]
    if working.empty:
        resolved_band_size = int(band_size or 5000)
        resolved_min, resolved_max = _resolve_positioning_price_window(
            frame["__msrp"],
            requested_min=msrp_min,
            requested_max=msrp_max,
            band_size=resolved_band_size,
        )
        return {"bandSize": resolved_band_size, "range": {"min": resolved_min, "max": resolved_max}, "items": []}

    resolved_band_size = int(band_size or _resolve_positioning_price_band_size(working["__msrp"]))
    resolved_min, resolved_max = _resolve_positioning_price_window(
        working["__msrp"],
        requested_min=msrp_min,
        requested_max=msrp_max,
        band_size=resolved_band_size,
    )
    working = working[
        (working["__msrp"] >= resolved_min)
        & (working["__msrp"] <= resolved_max)
    ].copy()
    if working.empty:
        return {"bandSize": resolved_band_size, "range": {"min": resolved_min, "max": resolved_max}, "items": []}

    working["__band_index"] = ((working["__msrp"] - resolved_min) // resolved_band_size).astype(int)
    working["__band_start"] = resolved_min + working["__band_index"] * resolved_band_size

    grouped = (
        working.groupby(["__band_start", "__powertrain"], dropna=False)["__sales"]
        .sum()
        .reset_index()
    )
    band_starts: list[float] = []
    cursor = resolved_min
    while cursor < resolved_max:
        band_starts.append(float(cursor))
        cursor += resolved_band_size
    if not band_starts:
        band_starts = [resolved_min]
    items: list[dict[str, Any]] = []
    for band_start in band_starts:
        bucket = grouped[grouped["__band_start"] == band_start]
        fuel_mix = {
            fuel: float(
                bucket.loc[bucket["__powertrain"] == fuel, "__sales"].sum()
            )
            for fuel in selected_fuels
        }
        total_sales = float(sum(fuel_mix.values()))
        band_end = min(float(band_start + resolved_band_size), resolved_max)
        items.append(
            {
                "bandStart": float(band_start),
                "bandEnd": band_end,
                "label": _format_price_band_label(band_start, band_end),
                "bandMid": float((band_start + band_end) / 2),
                "bandWidth": float(max(band_end - band_start, resolved_band_size)),
                "sales": total_sales,
                "fuelMix": fuel_mix,
            }
        )
    return {"bandSize": resolved_band_size, "range": {"min": resolved_min, "max": resolved_max}, "items": items}


def _build_positioning_bubble_items(
    frame: pd.DataFrame,
    *,
    sales_column: str,
    bubble_limit: int = POSITIONING_BUBBLE_LIMIT,
    msrp_min: float | None = None,
    msrp_max: float | None = None,
    length_min: float | None = None,
    length_max: float | None = None,
) -> list[dict[str, Any]]:
    if frame.empty or sales_column not in frame.columns:
        return []

    working = frame.copy()
    if "__model_key" not in working.columns:
        brand_text = working["__brand"].where(working["__brand"].notna(), "").astype(str).str.strip()
        model_text = working["__model"].where(working["__model"].notna(), "").astype(str).str.strip()
        working["__model_key"] = brand_text + "::" + model_text
    working["__sales"] = pd.to_numeric(working[sales_column], errors="coerce").fillna(0.0)
    working = working[working["__sales"] > 0]
    if working.empty:
        return []

    grouped = working.groupby(
        ["__model_key", "__brand", "__model", "__powertrain", "__segment_raw"],
        dropna=False,
    )
    aggregated = grouped.agg(
        Length=("__length", "median"),
        MSRP=("__msrp", "median"),
        MsrpMin=("__msrp", "min"),
        MsrpMax=("__msrp", "max"),
        Sales=("__sales", "sum"),
        VariantCount=("__model", "size"),
    ).reset_index()
    aggregated = aggregated[
        (aggregated["Length"] > 0)
        & (aggregated["MsrpMin"] > 0)
        & (aggregated["Sales"] > 0)
    ].copy()
    if aggregated.empty:
        return []
    if msrp_min is not None:
        aggregated = aggregated[aggregated["MsrpMin"] >= float(msrp_min)]
    if msrp_max is not None:
        aggregated = aggregated[aggregated["MsrpMin"] <= float(msrp_max)]
    if length_min is not None:
        aggregated = aggregated[aggregated["Length"] >= float(length_min)]
    if length_max is not None:
        aggregated = aggregated[aggregated["Length"] <= float(length_max)]
    if aggregated.empty:
        return []
    aggregated = aggregated.sort_values(["Sales", "MsrpMin"], ascending=[False, True]).head(max(1, int(bubble_limit)))
    return [
        {
            "modelKey": str(row["__model_key"]),
            "brand": str(row["__brand"]),
            "model": str(row["__model"]),
            "powertrain": str(row["__powertrain"]),
            "segment": str(row["__segment_raw"]),
            "length": float(row["Length"]),
            "msrp": float(row["MSRP"]),
            "msrpMin": float(row["MsrpMin"]),
            "msrpMax": float(row["MsrpMax"]),
            "sales": float(row["Sales"]),
            "variantCount": int(row["VariantCount"]),
        }
        for _, row in aggregated.iterrows()
    ]


def _build_positioning_page_payload(
    frame: pd.DataFrame,
    *,
    page_key: str,
    title: str,
    subtitle: str,
    sales_column: str,
    sales_metric_label: str,
    sales_metric_detail: str,
    selected_fuels: list[str],
    top_n: int,
    msrp_min: float | None,
    msrp_max: float | None,
    price_band_size: int | None,
    length_min: float | None = None,
    length_max: float | None = None,
) -> dict[str, Any]:
    page_frame, length_range = _filter_positioning_length_window(
        _positioning_page_rows(frame, page_key),
        length_min=length_min,
        length_max=length_max,
    )
    price_bands = _build_positioning_price_bands(
        page_frame,
        sales_column=sales_column,
        selected_fuels=selected_fuels,
        msrp_min=msrp_min,
        msrp_max=msrp_max,
        band_size=price_band_size,
    )
    range_min = price_bands["range"]["min"]
    range_max = price_bands["range"]["max"]
    range_frame = page_frame[
        (page_frame["__msrp"] >= range_min)
        & (page_frame["__msrp"] <= range_max)
    ].copy()
    bubble_items = _build_positioning_bubble_items(
        range_frame,
        sales_column=sales_column,
        bubble_limit=top_n,
        msrp_min=range_min,
        msrp_max=range_max,
        length_min=length_range["min"],
        length_max=length_range["max"],
    )
    total_sales = float(pd.to_numeric(range_frame[sales_column], errors="coerce").fillna(0.0).sum()) if sales_column in range_frame.columns else 0.0
    model_count = int(range_frame["__model_key"].nunique()) if "__model_key" in range_frame.columns else int(range_frame["__model"].nunique()) if "__model" in range_frame.columns else 0
    min_msrp = float(range_frame["__msrp"].min()) if not range_frame.empty else range_min
    max_msrp = float(range_frame["__msrp"].max()) if not range_frame.empty else range_max
    min_length = float(range_frame["__length"].min()) if not range_frame.empty else length_range["min"]
    max_length = float(range_frame["__length"].max()) if not range_frame.empty else length_range["max"]
    top_fuel = "-"
    if not range_frame.empty:
        fuel_totals = (
            range_frame.groupby("__powertrain", dropna=False)[sales_column]
            .sum()
            .sort_values(ascending=False)
        )
        if not fuel_totals.empty:
            top_fuel = str(fuel_totals.index[0])
    lead_model = bubble_items[0]["model"] if bubble_items else "-"
    return {
        "key": page_key,
        "title": title,
        "subtitle": subtitle,
        "summaryText": (
            f"{subtitle} · {total_sales:,.0f} units. Leading powertrain: {top_fuel}. "
            f"Length: {min_length:,.0f}–{max_length:,.0f} mm. "
            f"Starting MSRP: {min_msrp:,.0f}–{max_msrp:,.0f}."
        ) if total_sales > 0 else f"{subtitle} · No data for these filters.",
        "metrics": [
            {"label": sales_metric_label, "value": total_sales, "detail": sales_metric_detail},
            {"label": "Tracked Models", "value": model_count, "detail": "Models shown"},
            {"label": "Lowest MSRP", "value": min_msrp, "detail": "Lowest price in view"},
            {"label": "Lead Model", "value": lead_model, "detail": "Best-selling model"},
        ],
        "lengthRange": length_range,
        "priceBands": price_bands,
        "bubbleChart": {
            "items": bubble_items,
            "bubbleLimit": int(top_n),
        },
    }


def _build_period_column_mappings(
    available_periods: list[str],
    resolved_period: str,
    prior_period: str | None,
    same_month_last_year_period: str | None,
    custom_range_periods: list[str] | None,
) -> dict[str, Any]:
    """Build all standard period-to-month-column mappings once."""
    current_period_columns = [_period_to_month_column(resolved_period)]
    prior_period_columns = [_period_to_month_column(prior_period)] if prior_period else []
    same_month_columns = [_period_to_month_column(same_month_last_year_period)] if same_month_last_year_period else []
    current_ytd_columns = [_period_to_month_column(p) for p in _ytd_periods(available_periods, resolved_period)]
    prior_ytd_columns = [
        _period_to_month_column(p) for p in _ytd_periods(available_periods, _shift_period(resolved_period, -12))
    ]
    current_rolling12_periods = _window_periods_if_present(available_periods, resolved_period, 12)
    current_rolling12_columns = [_period_to_month_column(p) for p in current_rolling12_periods]
    prior_rolling12_periods = _shifted_periods_if_present(current_rolling12_periods, available_periods, -12)
    prior_rolling12_columns = [_period_to_month_column(p) for p in prior_rolling12_periods]
    custom_range_columns = [_period_to_month_column(p) for p in (custom_range_periods or [])]
    prior_custom_range_periods = (
        _shifted_periods_if_present(custom_range_periods, available_periods, -12)
        if custom_range_periods else []
    )
    prior_custom_range_columns = [_period_to_month_column(p) for p in prior_custom_range_periods]
    return {
        "current_period_columns": current_period_columns,
        "prior_period_columns": prior_period_columns,
        "same_month_columns": same_month_columns,
        "current_ytd_columns": current_ytd_columns,
        "prior_ytd_columns": prior_ytd_columns,
        "current_rolling12_columns": current_rolling12_columns,
        "prior_rolling12_columns": prior_rolling12_columns,
        "custom_range_columns": custom_range_columns,
        "prior_custom_range_columns": prior_custom_range_columns,
        "prior_custom_range_periods": prior_custom_range_periods,
    }


def _build_overview_payload(
    frame: pd.DataFrame,
    selected_fuels: list[str],
    available_periods: list[str],
    resolved_period: str,
    prior_period: str | None,
    same_month_last_year_period: str | None,
    ranking_limit: int,
    custom_range_periods: list[str] | None = None,
) -> dict[str, Any]:
    trend_periods = _window_periods(available_periods, resolved_period, 24)
    trend_columns = [_period_to_month_column(period) for period in trend_periods]
    grouped = _volume_by_group(frame, "__powertrain", trend_columns)
    grouped = grouped.reindex(selected_fuels, fill_value=0.0)
    suv_frame = (
        frame[frame["__segment_raw"].str.startswith("SUV", na=False)].copy()
        if "__segment_raw" in frame.columns
        else frame.iloc[0:0].copy()
    )
    suv_grouped = _volume_by_group(suv_frame, "__powertrain", trend_columns)
    suv_grouped = suv_grouped.reindex(selected_fuels, fill_value=0.0)

    total_by_column = {column: float(grouped[column].sum()) for column in trend_columns if column in grouped.columns}
    suv_total_by_column = {
        column: float(suv_grouped[column].sum()) for column in trend_columns if column in suv_grouped.columns
    }
    trend_items: list[dict[str, Any]] = []
    for period in trend_periods:
        column = _period_to_month_column(period)
        current_total = total_by_column.get(column, 0.0)
        suv_total = suv_total_by_column.get(column, 0.0)
        prior_total = total_by_column.get(_period_to_month_column(prior_period), 0.0) if prior_period else 0.0
        same_month_total = total_by_column.get(_period_to_month_column(same_month_last_year_period), 0.0) if same_month_last_year_period else 0.0
        if period != resolved_period:
            period_prior = _shift_period(period, -1)
            period_same_month = _shift_period(period, -12)
            prior_total = total_by_column.get(_period_to_month_column(period_prior), 0.0) if period_prior in available_periods else 0.0
            same_month_total = total_by_column.get(_period_to_month_column(period_same_month), 0.0) if period_same_month in available_periods else 0.0
        trend_items.append(
            {
                "period": period,
                "label": _short_period_label(period),
                "totalVolume": current_total,
                "fuelMix": {
                    fuel: float(grouped.at[fuel, column]) if fuel in grouped.index and column in grouped.columns else 0.0
                    for fuel in selected_fuels
                },
                "suvTotalVolume": suv_total,
                "suvFuelMix": {
                    fuel: float(suv_grouped.at[fuel, column]) if fuel in suv_grouped.index and column in suv_grouped.columns else 0.0
                    for fuel in selected_fuels
                },
                "mom": _delta_payload(current_total, prior_total),
                "yoy": _delta_payload(current_total, same_month_total),
            }
        )

    _pcm = _build_period_column_mappings(
        available_periods, resolved_period, prior_period,
        same_month_last_year_period, custom_range_periods,
    )
    current_period_columns = _pcm["current_period_columns"]
    prior_period_columns = _pcm["prior_period_columns"]
    same_month_columns = _pcm["same_month_columns"]
    current_ytd_columns = _pcm["current_ytd_columns"]
    prior_ytd_columns = _pcm["prior_ytd_columns"]
    current_rolling12_columns = _pcm["current_rolling12_columns"]
    prior_rolling12_columns = _pcm["prior_rolling12_columns"]
    custom_range_columns = _pcm["custom_range_columns"]
    prior_custom_range_periods = _pcm["prior_custom_range_periods"]
    prior_custom_range_columns = _pcm["prior_custom_range_columns"]

    # Precompute all volume totals in one pass
    _total_sets = {
        "current_month": current_period_columns,
        "same_month": same_month_columns,
        "current_ytd": current_ytd_columns,
        "prior_ytd": prior_ytd_columns,
        "current_rolling12": current_rolling12_columns,
        "prior_rolling12": prior_rolling12_columns,
        "custom_range": custom_range_columns,
        "prior_custom_range": prior_custom_range_columns,
    }
    _totals: dict[str, float] = {}
    for _key, _cols in _total_sets.items():
        _totals[_key] = _total_volume(frame, _cols)

    current_month_total = _totals["current_month"]
    same_month_total = _totals["same_month"]
    current_ytd_total = _totals["current_ytd"]
    prior_ytd_total = _totals["prior_ytd"]
    current_rolling12_total = _totals["current_rolling12"]
    prior_rolling12_total = _totals["prior_rolling12"]
    custom_range_total = _totals["custom_range"]
    prior_custom_range_total = _totals["prior_custom_range"]

    year_text, month_text = resolved_period.split("-", 1)
    month_number = int(month_text)

    payload = {
        "summary": {
            "headline": f"{_short_period_label(resolved_period)} · {current_month_total:,.0f} units, YoY { _delta_payload(current_month_total, same_month_total)['display'] }",
            "subheadline": f"Rolling 12M: {current_rolling12_total:,.0f} units, YoY { _delta_payload(current_rolling12_total, prior_rolling12_total)['display'] }",
            "currentMonthVolume": current_month_total,
            "currentMonthYoY": _delta_payload(current_month_total, same_month_total),
            "rolling12Volume": current_rolling12_total,
            "rolling12YoY": _delta_payload(current_rolling12_total, prior_rolling12_total),
            "ytdVolume": current_ytd_total,
            "ytdYoY": _delta_payload(current_ytd_total, prior_ytd_total),
        },
        "trend": {
            "periods": trend_periods,
            "items": trend_items,
        },
        "ytdBrandRanking": {
            "title": "YTD Brand Ranking",
            "currentLabel": f"{year_text[2:4]}YTD",
            "priorLabel": f"{str(int(year_text) - 1)[2:4]}YTD",
            "items": _build_brand_ranking_items(
                frame,
                current_columns=current_ytd_columns,
                prior_columns=prior_ytd_columns,
                prior_month_columns=same_month_columns,
                ranking_limit=ranking_limit,
                include_model_breakdown=True,
            ),
        },
        "rolling12BrandRanking": {
            "title": "Rolling 12M Brand Ranking",
            "currentLabel": f"L12M {_short_period_label(resolved_period)}",
            "priorLabel": f"L12M {_short_period_label(_shift_period(resolved_period, -12))}",
            "items": _build_brand_ranking_items(
                frame,
                current_columns=current_rolling12_columns,
                prior_columns=prior_rolling12_columns,
                prior_month_columns=[],
                ranking_limit=ranking_limit,
                include_model_breakdown=True,
            ),
        },
        "monthlyBrandRanking": {
            "title": "Monthly Brand Ranking",
            "currentLabel": _short_period_label(resolved_period),
            "priorLabel": _short_period_label(same_month_last_year_period) if same_month_last_year_period else "-",
            "previousMonthLabel": _short_period_label(prior_period) if prior_period else "-",
            "items": _build_brand_ranking_items(
                frame,
                current_columns=current_period_columns,
                prior_columns=same_month_columns,
                prior_month_columns=prior_period_columns,
                ranking_limit=ranking_limit,
                include_model_breakdown=True,
            ),
        },
    }
    if custom_range_periods:
        range_start = custom_range_periods[0]
        range_end = custom_range_periods[-1]
        payload["summary"]["customRangeVolume"] = custom_range_total
        payload["summary"]["customRangeYoY"] = _delta_payload(custom_range_total, prior_custom_range_total)
        payload["summary"]["customRangeLabel"] = (
            _short_period_label(range_start)
            if range_start == range_end
            else f"{_short_period_label(range_start)} - {_short_period_label(range_end)}"
        )
        payload["customRangeBrandRanking"] = {
            "title": "Custom Range Brand Ranking",
            "currentLabel": payload["summary"]["customRangeLabel"],
            "priorLabel": (
                _short_period_label(prior_custom_range_periods[0])
                if len(prior_custom_range_periods) == 1
                else (
                    f"{_short_period_label(prior_custom_range_periods[0])} - {_short_period_label(prior_custom_range_periods[-1])}"
                    if prior_custom_range_periods
                    else "-"
                )
            ),
            "items": _build_brand_ranking_items(
                frame,
                current_columns=custom_range_columns,
                prior_columns=prior_custom_range_columns,
                prior_month_columns=[],
                ranking_limit=ranking_limit,
                include_model_breakdown=True,
            ),
        }
    return payload


def _build_origin_payload(
    frame: pd.DataFrame,
    available_periods: list[str],
    resolved_period: str,
    prior_period: str | None,
    same_month_last_year_period: str | None,
    origin_window_months: int,
    custom_range_periods: list[str] | None = None,
) -> dict[str, Any]:
    trend_periods = _window_periods(available_periods, resolved_period, origin_window_months)
    trend_columns = [_period_to_month_column(period) for period in trend_periods]
    grouped = _volume_by_group(frame, "__origin", trend_columns)
    ordered_origins = [origin for origin in PRIMARY_ORIGINS if origin in grouped.index]
    ordered_origins.extend([origin for origin in grouped.index if origin not in ordered_origins])

    series: list[dict[str, Any]] = []
    for origin in ordered_origins:
        points: list[dict[str, Any]] = []
        for period in trend_periods:
            column = _period_to_month_column(period)
            month_total = float(grouped[column].sum()) if column in grouped.columns else 0.0
            origin_value = float(grouped.at[origin, column]) if origin in grouped.index and column in grouped.columns else 0.0
            points.append(
                {
                    "period": period,
                    "label": _short_period_label(period),
                    "volume": origin_value,
                    "sharePct": _safe_share(origin_value, month_total),
                }
            )
        series.append({"origin": origin, "points": points})

    _pcm = _build_period_column_mappings(
        available_periods, resolved_period, prior_period,
        same_month_last_year_period, custom_range_periods,
    )
    current_column = _pcm["current_period_columns"][0] if _pcm["current_period_columns"] else None
    prior_column = _pcm["prior_period_columns"][0] if _pcm["prior_period_columns"] else None
    same_month_column = _pcm["same_month_columns"][0] if _pcm["same_month_columns"] else None
    current_ytd_columns = _pcm["current_ytd_columns"]
    prior_ytd_columns = _pcm["prior_ytd_columns"]
    current_rolling12_columns = _pcm["current_rolling12_columns"]
    prior_rolling12_columns = _pcm["prior_rolling12_columns"]
    custom_range_columns = _pcm["custom_range_columns"]
    prior_custom_range_periods = _pcm["prior_custom_range_periods"]
    prior_custom_range_columns = _pcm["prior_custom_range_columns"]

    current_total = float(grouped[current_column].sum()) if current_column in grouped.columns else 0.0
    prior_total = float(grouped[prior_column].sum()) if prior_column and prior_column in grouped.columns else 0.0
    same_month_total = float(grouped[same_month_column].sum()) if same_month_column and same_month_column in grouped.columns else 0.0

    brand_trend_groups: list[dict[str, Any]] = []
    for origin in ordered_origins:
        origin_frame = frame[frame["__origin"] == origin].copy()
        brand_grouped = _volume_by_group(origin_frame, "__brand", trend_columns)
        if brand_grouped.empty:
            continue
        ranked_brands = _ranked_index(brand_grouped[current_column]) if current_column in brand_grouped.columns else []
        selected_brands = [brand for brand, _ in ranked_brands[:ORIGIN_BRAND_TREND_LIMIT]]
        if not selected_brands:
            continue
        brand_series: list[dict[str, Any]] = []
        for brand in selected_brands:
            points: list[dict[str, Any]] = []
            for period in trend_periods:
                column = _period_to_month_column(period)
                month_total = float(brand_grouped[column].sum()) if column in brand_grouped.columns else 0.0
                brand_value = float(brand_grouped.at[brand, column]) if brand in brand_grouped.index and column in brand_grouped.columns else 0.0
                points.append(
                    {
                        "period": period,
                        "label": _short_period_label(period),
                        "volume": brand_value,
                        "sharePct": _safe_share(brand_value, month_total),
                    }
                )
            brand_series.append({"brand": brand, "points": points})
        brand_trend_groups.append({"origin": origin, "series": brand_series})

    summary_frame = pd.DataFrame(index=ordered_origins)
    summary_frame["current"] = grouped[current_column] if current_column in grouped.columns else 0.0
    summary_frame["prior"] = grouped[prior_column] if prior_column and prior_column in grouped.columns else 0.0
    summary_frame["same_month"] = grouped[same_month_column] if same_month_column and same_month_column in grouped.columns else 0.0

    # Consolidate 6 origin-level groupbys into one pass
    _origin_all_cols: list[str] = []
    for _cols in (
        current_ytd_columns, prior_ytd_columns,
        current_rolling12_columns, prior_rolling12_columns,
        custom_range_columns, prior_custom_range_columns,
    ):
        for _c in _cols:
            if _c not in _origin_all_cols:
                _origin_all_cols.append(_c)
    _origin_grouped_all = _volume_by_group(frame, "__origin", _origin_all_cols) if _origin_all_cols else pd.DataFrame()

    current_ytd_grouped = _origin_grouped_all[[c for c in current_ytd_columns if c in _origin_grouped_all.columns]]
    prior_ytd_grouped = _origin_grouped_all[[c for c in prior_ytd_columns if c in _origin_grouped_all.columns]]
    current_rolling12_grouped = _origin_grouped_all[[c for c in current_rolling12_columns if c in _origin_grouped_all.columns]]
    prior_rolling12_grouped = _origin_grouped_all[[c for c in prior_rolling12_columns if c in _origin_grouped_all.columns]]
    current_custom_range_grouped = _origin_grouped_all[[c for c in custom_range_columns if c in _origin_grouped_all.columns]]
    prior_custom_range_grouped = _origin_grouped_all[[c for c in prior_custom_range_columns if c in _origin_grouped_all.columns]]

    summary_frame["ytd"] = current_ytd_grouped.sum(axis=1) if not current_ytd_grouped.empty else 0.0
    summary_frame["prior_ytd"] = prior_ytd_grouped.sum(axis=1) if not prior_ytd_grouped.empty else 0.0
    summary_frame["rolling12"] = current_rolling12_grouped.sum(axis=1) if not current_rolling12_grouped.empty else 0.0
    summary_frame["prior_rolling12"] = prior_rolling12_grouped.sum(axis=1) if not prior_rolling12_grouped.empty else 0.0
    summary_frame["custom_range"] = current_custom_range_grouped.sum(axis=1) if not current_custom_range_grouped.empty else 0.0
    summary_frame["prior_custom_range"] = prior_custom_range_grouped.sum(axis=1) if not prior_custom_range_grouped.empty else 0.0
    summary_frame = summary_frame.fillna(0.0)

    matrix_rows = []
    for metric_key, label, kind in [
        ("current_volume", "Monthly sales", "volume"),
        ("mom", "MoM", "delta"),
        ("yoy", "YoY", "delta"),
        ("rolling12", "Rolling 12M", "volume"),
        ("rolling12_yoy", "Rolling 12M YoY", "delta"),
        ("ytd", "YTD", "volume"),
        ("ytd_yoy", "YTD YoY", "delta"),
    ]:
        cells = []
        for origin in ordered_origins:
            row = summary_frame.loc[origin]
            if metric_key == "current_volume":
                payload = _metric_cell(float(row["current"]), kind)
            elif metric_key == "mom":
                payload = _delta_payload(float(row["current"]), float(row["prior"]))
            elif metric_key == "yoy":
                payload = _delta_payload(float(row["current"]), float(row["same_month"]))
            elif metric_key == "rolling12":
                payload = _metric_cell(float(row["rolling12"]), kind)
            elif metric_key == "rolling12_yoy":
                payload = _delta_payload(float(row["rolling12"]), float(row["prior_rolling12"]))
            elif metric_key == "ytd":
                payload = _metric_cell(float(row["ytd"]), kind)
            else:
                payload = _delta_payload(float(row["ytd"]), float(row["prior_ytd"]))
            cells.append({"key": origin, **payload})
        matrix_rows.append({"metricKey": metric_key, "label": label, "cells": cells})

    top_origin = summary_frame.sort_values("current", ascending=False).index[0] if not summary_frame.empty else "Market"
    top_origin_share = _safe_share(float(summary_frame.loc[top_origin, "current"]) if top_origin in summary_frame.index else 0.0, current_total)
    origin_label = {
        "欧系": "European", "日系": "Japanese", "韩系": "Korean",
        "美系": "American", "中系": "Chinese", "其他": "Other",
    }.get(top_origin, top_origin)
    summary_text = (
        f"{origin_label} share: {top_origin_share * 100:.1f}%, "
        f"MoM { _delta_payload(current_total, prior_total)['display'] }, "
        f"YoY { _delta_payload(current_total, same_month_total)['display'] }."
    )

    return {
        "summaryText": summary_text,
        "trend": {"series": series},
        "brandTrend": {"groups": brand_trend_groups},
        "matrix": {"columns": ordered_origins, "rows": matrix_rows},
        "customRangeMatrixRow": {
            "metricKey": "custom_range",
            "label": "Custom period",
            "cells": [
                {"key": origin, **_metric_cell(float(summary_frame.loc[origin, "custom_range"]), "volume")}
                for origin in ordered_origins
            ],
        } if custom_range_periods else None,
        "customRangeYoYMatrixRow": {
            "metricKey": "custom_range_yoy",
            "label": "Custom period YoY",
            "cells": [
                {"key": origin, **_delta_payload(float(summary_frame.loc[origin, "custom_range"]), float(summary_frame.loc[origin, "prior_custom_range"]))}
                for origin in ordered_origins
            ],
        } if custom_range_periods else None,
    }


def _build_segment_payload(
    frame: pd.DataFrame,
    available_periods: list[str],
    resolved_period: str,
    prior_period: str | None,
    same_month_last_year_period: str | None,
    body_window_months: int,
    custom_range_periods: list[str] | None = None,
) -> dict[str, Any]:
    working = frame.copy()
    working["__segment_bucket"] = working["__segment_raw"].map(_segment_matrix_bucket)
    working = working[working["__segment_bucket"].notna()].copy()
    if working.empty:
        return {
            "summaryText": "No segment data for these filters.",
            "matrix": {"columns": list(SEGMENT_MATRIX_ORDER), "rows": []},
            "bodyShareTrend": {"items": []},
            "suvSegmentShareTrend": {"items": []},
            "channelMix": {
                "options": CHANNEL_MIX_OPTIONS,
                "month": {"title": "Monthly Channel Mix", "items": []},
                "ytd": {"title": "YTD Channel Mix", "items": []},
                "rolling12": {"title": "Rolling 12M Channel Mix", "items": []},
                "customRange": None,
            },
        }

    _pcm = _build_period_column_mappings(
        available_periods, resolved_period, prior_period,
        same_month_last_year_period, custom_range_periods,
    )
    current_column = _pcm["current_period_columns"][0] if _pcm["current_period_columns"] else None
    prior_column = _pcm["prior_period_columns"][0] if _pcm["prior_period_columns"] else None
    same_month_column = _pcm["same_month_columns"][0] if _pcm["same_month_columns"] else None
    current_ytd_columns = _pcm["current_ytd_columns"]
    prior_ytd_columns = _pcm["prior_ytd_columns"]
    current_rolling12_columns = _pcm["current_rolling12_columns"]
    prior_rolling12_columns = _pcm["prior_rolling12_columns"]
    custom_range_columns = _pcm["custom_range_columns"]
    prior_custom_range_periods = _pcm["prior_custom_range_periods"]
    prior_custom_range_columns = _pcm["prior_custom_range_columns"]

    # Consolidate all 9 groupby calls into a single pass over all needed columns
    _seg_all_cols: list[str] = []
    for _cols in (
        [current_column] if current_column else [],
        [prior_column] if prior_column else [],
        [same_month_column] if same_month_column else [],
        current_ytd_columns, prior_ytd_columns,
        current_rolling12_columns, prior_rolling12_columns,
        custom_range_columns, prior_custom_range_columns,
    ):
        for _c in _cols:
            if _c not in _seg_all_cols:
                _seg_all_cols.append(_c)
    _grouped_all = _volume_by_group(working, "__segment_bucket", _seg_all_cols) if _seg_all_cols else pd.DataFrame()

    grouped_current = _grouped_all[[current_column]] if current_column and current_column in _grouped_all.columns else pd.DataFrame()
    grouped_prior = _grouped_all[[prior_column]] if prior_column and prior_column in _grouped_all.columns else pd.DataFrame()
    grouped_same_month = _grouped_all[[same_month_column]] if same_month_column and same_month_column in _grouped_all.columns else pd.DataFrame()
    grouped_ytd = _grouped_all[[c for c in current_ytd_columns if c in _grouped_all.columns]]
    grouped_prior_ytd = _grouped_all[[c for c in prior_ytd_columns if c in _grouped_all.columns]]
    grouped_rolling12 = _grouped_all[[c for c in current_rolling12_columns if c in _grouped_all.columns]]
    grouped_prior_rolling12 = _grouped_all[[c for c in prior_rolling12_columns if c in _grouped_all.columns]]
    grouped_custom_range = _grouped_all[[c for c in custom_range_columns if c in _grouped_all.columns]]
    grouped_prior_custom_range = _grouped_all[[c for c in prior_custom_range_columns if c in _grouped_all.columns]]

    matrix_rows = []
    for metric_key, label in [
        ("current_volume", "Monthly sales"),
        ("mom", "MoM"),
        ("yoy", "YoY"),
        ("rolling12", "Rolling 12M"),
        ("rolling12_yoy", "Rolling 12M YoY"),
        ("ytd", "YTD"),
        ("ytd_yoy", "YTD YoY"),
    ]:
        cells = []
        for bucket in SEGMENT_MATRIX_ORDER:
            current_value = float(grouped_current.at[bucket, current_column]) if bucket in grouped_current.index and current_column in grouped_current.columns else 0.0
            prior_value = float(grouped_prior.at[bucket, prior_column]) if prior_column and bucket in grouped_prior.index and prior_column in grouped_prior.columns else 0.0
            same_month_value = float(grouped_same_month.at[bucket, same_month_column]) if same_month_column and bucket in grouped_same_month.index and same_month_column in grouped_same_month.columns else 0.0
            ytd_value = float(grouped_ytd.loc[bucket].sum()) if bucket in grouped_ytd.index else 0.0
            prior_ytd_value = float(grouped_prior_ytd.loc[bucket].sum()) if bucket in grouped_prior_ytd.index else 0.0
            rolling12_value = float(grouped_rolling12.loc[bucket].sum()) if bucket in grouped_rolling12.index else 0.0
            prior_rolling12_value = float(grouped_prior_rolling12.loc[bucket].sum()) if bucket in grouped_prior_rolling12.index else 0.0
            custom_range_value = float(grouped_custom_range.loc[bucket].sum()) if bucket in grouped_custom_range.index else 0.0
            prior_custom_range_value = float(grouped_prior_custom_range.loc[bucket].sum()) if bucket in grouped_prior_custom_range.index else 0.0
            if metric_key == "current_volume":
                payload = _metric_cell(current_value, "volume")
            elif metric_key == "mom":
                payload = _delta_payload(current_value, prior_value)
            elif metric_key == "yoy":
                payload = _delta_payload(current_value, same_month_value)
            elif metric_key == "rolling12":
                payload = _metric_cell(rolling12_value, "volume")
            elif metric_key == "rolling12_yoy":
                payload = _delta_payload(rolling12_value, prior_rolling12_value)
            elif metric_key == "ytd":
                payload = _metric_cell(ytd_value, "volume")
            else:
                payload = _delta_payload(ytd_value, prior_ytd_value)
            cells.append({"key": bucket, **payload})
        matrix_rows.append({"metricKey": metric_key, "label": label, "cells": cells})

    if custom_range_periods:
        matrix_rows.extend([
            {
                "metricKey": "custom_range",
                "label": "Custom period",
                "cells": [
                    {
                        "key": bucket,
                        **_metric_cell(
                            float(grouped_custom_range.loc[bucket].sum()) if bucket in grouped_custom_range.index else 0.0,
                            "volume",
                        ),
                    }
                    for bucket in SEGMENT_MATRIX_ORDER
                ],
            },
            {
                "metricKey": "custom_range_yoy",
                "label": "Custom period YoY",
                "cells": [
                    {
                        "key": bucket,
                        **_delta_payload(
                            float(grouped_custom_range.loc[bucket].sum()) if bucket in grouped_custom_range.index else 0.0,
                            float(grouped_prior_custom_range.loc[bucket].sum()) if bucket in grouped_prior_custom_range.index else 0.0,
                        ),
                    }
                    for bucket in SEGMENT_MATRIX_ORDER
                ],
            },
        ])

    trend_periods = _window_periods(available_periods, resolved_period, body_window_months)
    trend_items = []
    suv_segment_trend_items = []
    for period in trend_periods:
        column = _period_to_month_column(period)
        suv_volume = (
            float(working.loc[working["__segment_bucket"].isin(SUV_SEGMENT_SHARE_ORDER), column].sum())
            if column in working.columns
            else 0.0
        )
        sedan_volume = (
            float(working.loc[working["__segment_bucket"].isin(SEDAN_SEGMENT_SHARE_ORDER), column].sum())
            if column in working.columns
            else 0.0
        )
        total_volume = float(working[column].sum()) if column in working.columns else 0.0
        trend_items.append(
            {
                "period": period,
                "label": _short_period_label(period),
                "suvSharePct": _safe_share(suv_volume, total_volume),
                "sedanSharePct": _safe_share(sedan_volume, total_volume),
                "totalVolume": total_volume,
            }
        )
        suv_segment_trend_items.append(
            {
                "period": period,
                "label": _short_period_label(period),
                "totalVolume": total_volume,
                "segmentSharePct": {
                    bucket: _safe_share(
                        float(working.loc[working["__segment_bucket"] == bucket, column].sum()) if column in working.columns else 0.0,
                        total_volume,
                    )
                    for bucket in SUV_SEGMENT_SHARE_ORDER
                },
            }
        )

    latest = trend_items[-1] if trend_items else {"suvSharePct": 0.0, "sedanSharePct": 0.0, "totalVolume": 0.0}
    leading_body = "SUV" if latest["suvSharePct"] >= latest["sedanSharePct"] else "Sedan"
    leading_share = latest["suvSharePct"] if leading_body == "SUV" else latest["sedanSharePct"]
    fastest_segment = "-"
    fastest_delta = {"display": "-"}
    yoy_row = next((row for row in matrix_rows if row["metricKey"] == "yoy"), None)
    if yoy_row and yoy_row["cells"]:
        ranked = sorted(
            yoy_row["cells"],
            key=lambda cell: cell["value"] if cell.get("value") is not None else float("-inf"),
            reverse=True,
        )
        if ranked:
            fastest_segment = ranked[0]["key"]
            fastest_delta = ranked[0]

    return {
        "summaryText": f"{leading_body} share: {leading_share * 100:.1f}% of {latest['totalVolume']:,.0f} units. {fastest_segment} YoY: {fastest_delta['display']}.",
        "matrix": {"columns": list(SEGMENT_MATRIX_ORDER), "rows": matrix_rows},
        "bodyShareTrend": {"items": trend_items},
        "suvSegmentShareTrend": {"items": suv_segment_trend_items},
        "channelMix": {
            "options": CHANNEL_MIX_OPTIONS,
            "month": _build_channel_mix_window(
                working,
                [current_column],
                title=f"{_short_period_label(resolved_period)} Overall Channel Mix",
            ),
            "ytd": _build_channel_mix_window(
                working,
                current_ytd_columns,
                title=f"YTD {_short_period_label(resolved_period)} Overall Channel Mix",
            ),
            "rolling12": _build_channel_mix_window(
                working,
                current_rolling12_columns,
                title=f"L12M {_short_period_label(resolved_period)} Overall Channel Mix",
            ),
            "customRange": _build_channel_mix_window(
                working,
                custom_range_columns,
                title="Custom Range Overall Channel Mix",
            ) if custom_range_periods else None,
        },
    }


def _build_total_ranking_items(
    frame: pd.DataFrame,
    current_columns: list[str],
    prior_columns: list[str],
    fuel_order: list[str],
    ranking_limit: int,
) -> list[dict[str, Any]]:
    current_total = _total_volume(frame, current_columns)
    grouped = frame.groupby("__model", dropna=False)
    items = []
    for model, group in grouped:
        current_volume = float(_series_sum(group, current_columns).sum())
        if current_volume <= 0:
            continue
        prior_volume = float(_series_sum(group, prior_columns).sum())
        fuel_mix = {
            fuel: float(_series_sum(group[group["__powertrain"] == fuel], current_columns).sum())
            for fuel in fuel_order
        }
        drive_mix = {
            drive_type: float(_series_sum(group[group["__drive_type"] == drive_type], current_columns).sum())
            for drive_type in ("2WD", "4WD", "OTHER")
        }
        registration_mix = _registration_mix_payload(group, current_columns)
        drive_share_pct = _safe_share(drive_mix["4WD"], current_volume)
        items.append(
            {
                "model": str(model),
                "volume": current_volume,
                "sharePct": _safe_share(current_volume, current_total),
                "shareDisplay": f"{_safe_share(current_volume, current_total) * 100:.1f}%",
                "yoy": _delta_payload(current_volume, prior_volume),
                "fuelMix": fuel_mix,
                "driveMix": drive_mix,
                "registrationMix": registration_mix,
                "driveSharePct": drive_share_pct,
                "driveShareDisplay": f"{drive_share_pct * 100:.1f}%",
            }
        )
    items.sort(
        key=lambda item: (-item["sharePct"], -item["volume"], item["model"]),
    )
    if not items:
        return []
    max_share = items[0]["sharePct"] or 1.0
    for rank, item in enumerate(items[: max(1, int(ranking_limit))], start=1):
        item["rank"] = rank
        item["barPct"] = _safe_share(item["sharePct"], max_share)
    return items[: max(1, int(ranking_limit))]


def _build_single_fuel_ranking_items(  # noqa: keep volume-based sort
    frame: pd.DataFrame,
    fuel_type: str,
    current_columns: list[str],
    prior_columns: list[str],
    segment_total: float,
    ranking_limit: int,
) -> list[dict[str, Any]]:
    filtered = frame[frame["__powertrain"] == fuel_type].copy()
    if filtered.empty:
        return []
    grouped = filtered.groupby("__model", dropna=False)
    items = []
    for model, group in grouped:
        current_volume = float(_series_sum(group, current_columns).sum())
        if current_volume <= 0:
            continue
        prior_volume = float(_series_sum(group, prior_columns).sum())
        
        current_4wd_volume = float(_series_sum(group[group["__drive_type"] == "4WD"], current_columns).sum())
        current_2wd_volume = float(_series_sum(group[group["__drive_type"] == "2WD"], current_columns).sum())
        current_other_volume = float(_series_sum(group[group["__drive_type"] == "OTHER"], current_columns).sum())
        registration_mix = _registration_mix_payload(group, current_columns)
        
        drive_share_pct = float(current_4wd_volume / current_volume) if current_volume > 0 else 0.0
        
        items.append(
            {
                "model": str(model),
                "volume": current_volume,
                "sharePct": _safe_share(current_volume, segment_total),
                "shareDisplay": f"{_safe_share(current_volume, segment_total) * 100:.1f}%",
                "yoy": _delta_payload(current_volume, prior_volume),
                "driveSharePct": drive_share_pct,
                "driveMix": {
                    "4WD": current_4wd_volume,
                    "2WD": current_2wd_volume,
                    "OTHER": current_other_volume,
                },
                "registrationMix": registration_mix,
            }
        )
    items.sort(key=lambda item: item["volume"], reverse=True)
    if not items:
        return []
    max_volume = items[0]["volume"] or 1.0
    for rank, item in enumerate(items[: max(1, int(ranking_limit))], start=1):
        item["rank"] = rank
        item["barPct"] = _safe_share(item["volume"], max_volume)
    return items[: max(1, int(ranking_limit))]


def _precompute_single_fuel_panel_rankings(
    frame: pd.DataFrame,
    windows: dict[str, tuple[list[str], list[str]]],
    ranking_limit: int,
) -> dict[tuple[str, str, str], list[dict[str, Any]]]:
    if frame.empty:
        return {}

    limit = max(1, int(ranking_limit))
    result: dict[tuple[str, str, str], list[dict[str, Any]]] = {}
    base_data = {
        "__segment_raw": frame["__segment_raw"].astype(str).str.strip(),
        "__powertrain": frame["__powertrain"].astype(str).str.strip(),
        "__model": frame["__model"].astype(str).str.strip(),
        "__drive_type": (
            frame["__drive_type"].astype(str).str.strip()
            if "__drive_type" in frame.columns
            else "OTHER"
        ),
        "__registration_type": (
            frame["__registration_type"].astype(str).str.strip()
            if "__registration_type" in frame.columns
            else "Other"
        ),
    }
    group_keys = ["__segment_raw", "__powertrain", "__model"]

    def _mix_payload(
        grouped: dict[tuple[str, ...], float],
        key: tuple[str, str, str],
        categories: tuple[str, ...],
    ) -> dict[str, float]:
        return {
            category: float(grouped.get((*key, category), 0.0))
            for category in categories
        }

    for window_key, (current_columns, prior_columns) in windows.items():
        current = _series_sum(frame, current_columns)
        if not bool((current > 0).any()):
            continue

        working = pd.DataFrame(
            {
                **base_data,
                "__current": current,
                "__prior": _series_sum(frame, prior_columns),
            }
        )
        # Compute prior from ALL rows before current>0 filter drops rows that
        # had prior volume but zero current (would undercount prior → fake "New").
        prior_by_model = working.groupby(
            group_keys, dropna=False, sort=False
        )["__prior"].sum()

        working = working[working["__current"] > 0]
        if working.empty:
            continue

        segment_totals = working.groupby(
            "__segment_raw",
            dropna=False,
            sort=False,
        )["__current"].sum()
        model_grouped = working.groupby(
            group_keys,
            dropna=False,
            sort=False,
        )[["__current"]].sum()
        # Attach prior from unfiltered aggregation so YoY is not undercounted
        model_grouped["__prior"] = prior_by_model.reindex(model_grouped.index, fill_value=0.0)
        drive_grouped = working.groupby(
            [*group_keys, "__drive_type"],
            dropna=False,
            sort=False,
        )["__current"].sum().to_dict()
        registration_grouped = working.groupby(
            [*group_keys, "__registration_type"],
            dropna=False,
            sort=False,
        )["__current"].sum().to_dict()

        for (segment, fuel_type), rows in model_grouped.groupby(
            level=["__segment_raw", "__powertrain"],
            sort=False,
        ):
            segment_text = str(segment)
            fuel_text = str(fuel_type)
            segment_total = float(segment_totals.get(segment_text, 0.0))
            ranked_rows: list[tuple[str, float, float]] = []
            for (_, _, model), row in rows.iterrows():
                current_value = float(row["__current"])
                if current_value <= 0:
                    continue
                ranked_rows.append(
                    (
                        str(model),
                        current_value,
                        float(row["__prior"]),
                    )
                )
            ranked_rows.sort(key=lambda item: (-item[1], item[0]))
            if not ranked_rows:
                continue

            max_volume = ranked_rows[0][1] or 1.0
            items: list[dict[str, Any]] = []
            for rank, (model, current_value, prior_value) in enumerate(
                ranked_rows[:limit],
                start=1,
            ):
                mix_key = (segment_text, fuel_text, model)
                drive_mix = _mix_payload(
                    drive_grouped,
                    mix_key,
                    ("2WD", "4WD", "OTHER"),
                )
                registration_mix = _mix_payload(
                    registration_grouped,
                    mix_key,
                    ("Business", "Private", "Other"),
                )
                drive_share_pct = _safe_share(
                    drive_mix.get("4WD", 0.0),
                    current_value,
                )
                items.append(
                    {
                        "model": model,
                        "volume": current_value,
                        "sharePct": _safe_share(current_value, segment_total),
                        "shareDisplay": (
                            f"{_safe_share(current_value, segment_total) * 100:.1f}%"
                        ),
                        "yoy": _delta_payload(current_value, prior_value),
                        "driveSharePct": drive_share_pct,
                        "driveMix": drive_mix,
                        "registrationMix": registration_mix,
                        "rank": rank,
                        "barPct": _safe_share(current_value, max_volume),
                    }
                )
            result[(segment_text, fuel_text, window_key)] = items

    return result


def _build_cross_tab_pct(
    frame: pd.DataFrame,
    *,
    index_col: str,
    column_col: str,
    index_values: list[str] | None = None,
    column_values: list[str] | None = None,
    top_n: int = 10,
) -> list[dict[str, Any]]:
    if frame.empty or index_col not in frame.columns or column_col not in frame.columns:
        return []
    if "__sales" not in frame.columns:
        return []
    working = frame[frame["__sales"] > 0].copy()
    if working.empty:
        return []
    if index_values is None:
        index_totals = working.groupby(index_col)["__sales"].sum().sort_values(ascending=False)
        index_values = [str(v) for v in index_totals.head(top_n).index.tolist()]
    if column_values is None:
        col_totals = working.groupby(column_col)["__sales"].sum().sort_values(ascending=False)
        column_values = [str(v) for v in col_totals.head(top_n).index.tolist()]
    grouped = (
        working.groupby([index_col, column_col], dropna=False)["__sales"]
        .sum()
        .reset_index()
    )
    result: list[dict[str, Any]] = []
    for idx_val in index_values:
        idx_group = grouped[grouped[index_col].astype(str).str.strip() == str(idx_val).strip()]
        if idx_group.empty:
            continue
        total = float(idx_group["__sales"].sum())
        if total <= 0:
            continue
        row: dict[str, Any] = {"_index": str(idx_val).strip(), "_total": int(round(total))}
        for col_val in column_values:
            col_label = str(col_val).strip()
            col_sales = float(
                idx_group[idx_group[column_col].astype(str).str.strip() == col_label][
                    "__sales"
                ].sum()
            )
            row[col_label + "_pct"] = round(col_sales / total * 100, 1)
        result.append(row)
    result.sort(key=lambda r: r["_total"], reverse=True)
    return result[:top_n]


def build_causal_cross_tabs(
    country: str,
    target_period: str | None = None,
    fuel_types: list[str] | None = None,
) -> dict[str, Any]:
    columns = _get_columns()
    available_periods = _available_periods(columns)
    resolved_period = _resolve_period(target_period, available_periods)
    if fuel_types is None:
        fuel_types = list(DEFAULT_FUEL_TYPES)
    sales_column = _period_to_month_column(resolved_period)
    if sales_column not in columns.month_columns:
        return {"availableDimensions": [], "_note": "Sales period unavailable"}
    country_options = _country_options(repo.current_dataset_token())
    selected_country = _normalize_country_lookup(country, country_options)
    selected_columns = [
        columns.country_value,
        columns.segment,
        columns.powertrain,
    ]
    for extra_col in (columns.drive_type, columns.registration_type, columns.origin):
        if extra_col and extra_col not in selected_columns:
            selected_columns.append(extra_col)
    selected_columns.append(sales_column)
    dataset = repo._open_dataset()
    table = dataset.to_table(
        columns=selected_columns,
        filter=repo._build_filter_expression(
            {columns.country_value: [selected_country["value"]]}
        )
    )
    frame = table.to_pandas()
    frame["__powertrain"] = frame[columns.powertrain].map(_normalize_powertrain)
    frame["__segment_raw"] = frame[columns.segment].astype(str).str.strip()
    frame["__sales"] = pd.to_numeric(frame[sales_column], errors="coerce").fillna(0.0)
    frame = frame[frame["__sales"] > 0]
    frame = frame[frame["__powertrain"].isin(fuel_types)].copy()
    available_dimensions: list[str] = []
    result: dict[str, Any] = {"availableDimensions": available_dimensions}

    has_drive = bool(columns.drive_type and columns.drive_type in frame.columns)
    has_reg = bool(columns.registration_type and columns.registration_type in frame.columns)
    has_origin = bool(columns.origin and columns.origin in frame.columns)

    if has_drive:
        frame["__drive_type"] = frame[columns.drive_type].map(_normalize_drive_type)
        available_dimensions.append("drive_type")
        result["driveByFuel"] = _build_cross_tab_pct(
            frame,
            index_col="__powertrain",
            column_col="__drive_type",
            column_values=["4WD", "2WD", "OTHER"],
            top_n=8,
        )
        result["driveBySegment"] = _build_cross_tab_pct(
            frame,
            index_col="__segment_raw",
            column_col="__drive_type",
            column_values=["4WD", "2WD", "OTHER"],
            top_n=10,
        )

    if has_reg:
        frame["__registration_type"] = frame[columns.registration_type].map(
            _normalize_registration_type
        )
        available_dimensions.append("registration_type")
        result["registrationByFuel"] = _build_cross_tab_pct(
            frame,
            index_col="__powertrain",
            column_col="__registration_type",
            column_values=["Business", "Private", "Other"],
            top_n=8,
        )
        result["registrationBySegment"] = _build_cross_tab_pct(
            frame,
            index_col="__segment_raw",
            column_col="__registration_type",
            column_values=["Business", "Private", "Other"],
            top_n=10,
        )

    result["segmentByFuel"] = _build_cross_tab_pct(
        frame,
        index_col="__segment_raw",
        column_col="__powertrain",
        top_n=10,
    )

    result["fuelBySegment"] = _build_cross_tab_pct(
        frame,
        index_col="__powertrain",
        column_col="__segment_raw",
        top_n=8,
    )

    if has_origin and has_drive:
        frame["__origin"] = frame[columns.origin].map(_normalize_origin)
        result["driveByOrigin"] = _build_cross_tab_pct(
            frame,
            index_col="__origin",
            column_col="__drive_type",
            column_values=["4WD", "2WD", "OTHER"],
            top_n=6,
        )

    if has_origin and has_reg:
        result["registrationByOrigin"] = _build_cross_tab_pct(
            frame,
            index_col="__origin",
            column_col="__registration_type",
            column_values=["Business", "Private", "Other"],
            top_n=6,
        )

    return result


def _safe_build_cross_tabs(
    frame: pd.DataFrame,
    *,
    columns: ColumnMap,
    selected_fuels: list[str],
    sales_column: str,
) -> dict[str, Any]:
    try:
        return _build_cross_tabs_from_frame(
            frame,
            columns=columns,
            selected_fuels=selected_fuels,
            sales_column=sales_column,
        )
    except Exception:
        import logging
        logging.getLogger(__name__).warning(
            "Cross-tab builder failed, returning empty", exc_info=True,
        )
        return {"availableDimensions": []}


def _build_cross_tabs_from_frame(
    frame: pd.DataFrame,
    *,
    columns: ColumnMap,
    selected_fuels: list[str],
    sales_column: str,
) -> dict[str, Any]:
    working = frame.copy()
    working["__sales"] = pd.to_numeric(working[sales_column], errors="coerce").fillna(0.0)
    working = working[working["__sales"] > 0]
    available_dimensions: list[str] = []
    result: dict[str, Any] = {"availableDimensions": available_dimensions}

    has_drive = bool(columns.drive_type and columns.drive_type in working.columns)
    has_reg = bool(columns.registration_type and columns.registration_type in working.columns)
    has_origin = bool(columns.origin and columns.origin in working.columns)

    if has_drive:
        available_dimensions.append("drive_type")
        result["driveByFuel"] = _build_cross_tab_pct(
            working, index_col="__powertrain", column_col="__drive_type",
            column_values=["4WD", "2WD", "OTHER"], top_n=8,
        )
        result["driveBySegment"] = _build_cross_tab_pct(
            working, index_col="__segment_raw", column_col="__drive_type",
            column_values=["4WD", "2WD", "OTHER"], top_n=10,
        )

    if has_reg:
        available_dimensions.append("registration_type")
        result["registrationByFuel"] = _build_cross_tab_pct(
            working, index_col="__powertrain", column_col="__registration_type",
            column_values=["Business", "Private", "Other"], top_n=8,
        )
        result["registrationBySegment"] = _build_cross_tab_pct(
            working, index_col="__segment_raw", column_col="__registration_type",
            column_values=["Business", "Private", "Other"], top_n=10,
        )

    result["segmentByFuel"] = _build_cross_tab_pct(
        working, index_col="__segment_raw", column_col="__powertrain", top_n=10,
    )
    result["fuelBySegment"] = _build_cross_tab_pct(
        working, index_col="__powertrain", column_col="__segment_raw", top_n=8,
    )

    if has_origin and has_drive:
        result["driveByOrigin"] = _build_cross_tab_pct(
            working, index_col="__origin", column_col="__drive_type",
            column_values=["4WD", "2WD", "OTHER"], top_n=6,
        )
    if has_origin and has_reg:
        result["registrationByOrigin"] = _build_cross_tab_pct(
            working, index_col="__origin", column_col="__registration_type",
            column_values=["Business", "Private", "Other"], top_n=6,
        )

    return result


def _build_ytd_fuel_trend(
    frame: pd.DataFrame,
    fuel_order: list[str],
    resolved_period: str,
    available_periods: list[str],
) -> dict[str, Any]:
    target = pd.Period(resolved_period, freq="M")
    years = [target.year - 2, target.year - 1, target.year]
    items = []
    for year in years:
        ytd_periods = [
            period
            for period in available_periods
            if pd.Period(period, freq="M").year == year
            and pd.Period(period, freq="M").month <= target.month
        ]
        period_columns = [_period_to_month_column(period) for period in ytd_periods]
        total = _total_volume(frame, period_columns)
        label = f"{str(year)[2:4]},1-{target.month:02d}"
        fuel_mix = {
            fuel: float(_total_volume(frame[frame["__powertrain"] == fuel], period_columns))
            for fuel in fuel_order
        }
        items.append({"label": label, "totalVolume": total, "fuelMix": fuel_mix})
    return {"items": items}


def _build_rolling12_fuel_trend(
    frame: pd.DataFrame,
    fuel_order: list[str],
    resolved_period: str,
    available_periods: list[str],
) -> dict[str, Any]:
    target = pd.Period(resolved_period, freq="M")
    years = [target.year - 2, target.year - 1, target.year]
    items = []
    for year in years:
        end_period = f"{year}-{target.month:02d}"
        rolling_periods = _window_periods_if_present(available_periods, end_period, 12)
        period_columns = [_period_to_month_column(period) for period in rolling_periods]
        # Count how many of the 12 expected months actually exist in the frame
        present_columns = [c for c in period_columns if c in frame.columns]
        month_count = len(present_columns)
        total = float(frame[present_columns].sum(axis=1).sum()) if present_columns else 0.0
        label = f"L12M {str(year)[2:4]}.{target.month:02d}"
        fuel_mix = {
            fuel: float(_total_volume(frame[frame["__powertrain"] == fuel], present_columns))
            for fuel in fuel_order
        }
        items.append({
            "label": label,
            "totalVolume": total,
            "fuelMix": fuel_mix,
            "monthCount": month_count,
            "coverageRatio": month_count / 12 if month_count > 0 else 0.0,
        })
    return {"items": items}


def _build_month_fuel_trend(
    frame: pd.DataFrame,
    fuel_order: list[str],
    resolved_period: str,
    available_periods: list[str],
) -> dict[str, Any]:
    target = pd.Period(resolved_period, freq="M")
    years = [target.year - 2, target.year - 1, target.year]
    items = []
    for year in years:
        period = f"{year}-{target.month:02d}"
        period_columns = [_period_to_month_column(period)] if period in available_periods else []
        total = _total_volume(frame, period_columns)
        label = f"{str(year)[2:4]}.{target.month:02d}"
        fuel_mix = {
            fuel: float(_total_volume(frame[frame["__powertrain"] == fuel], period_columns))
            for fuel in fuel_order
        }
        items.append({"label": label, "totalVolume": total, "fuelMix": fuel_mix})
    return {"items": items}


def _build_custom_range_fuel_trend(
    frame: pd.DataFrame,
    fuel_order: list[str],
    custom_range_periods: list[str],
) -> dict[str, Any]:
    items = []
    for period in custom_range_periods:
        period_columns = [_period_to_month_column(period)]
        total = _total_volume(frame, period_columns)
        fuel_mix = {
            fuel: float(_total_volume(frame[frame["__powertrain"] == fuel], period_columns))
            for fuel in fuel_order
        }
        items.append(
            {
                "label": _short_period_label(period),
                "totalVolume": total,
                "fuelMix": fuel_mix,
            }
        )
    return {"items": items}


def _empty_drilldown_payload(segment_value: str) -> dict[str, Any]:
    return {
        "segment": segment_value,
        "segmentLabel": _segment_display_label(segment_value),
        "title": f"{_segment_display_label(segment_value)} models",
        "summaryText": "No data for this segment and selection.",
        "monthTotalRanking": {"title": "Monthly Total Model Ranking", "items": []},
        "rolling12TotalRanking": {"title": "Rolling 12M Total Model Ranking", "items": []},
        "totalRanking": {"title": "YTD Total Model Ranking", "items": []},
        "monthFuelTrend": {"items": []},
        "rolling12FuelTrend": {"items": []},
        "ytdFuelTrend": {"items": []},
        "fuelPanels": [],
    }


def precompute_model_rankings(
    frame: pd.DataFrame,
    current_month_columns: list[str],
    same_month_columns: list[str],
    current_ytd_columns: list[str],
    prior_ytd_columns: list[str],
    current_rolling12_columns: list[str],
    prior_rolling12_columns: list[str],
    custom_range_columns: list[str],
    prior_custom_range_columns: list[str],
    fuel_order: list[str],
) -> list[dict[str, Any]]:
    """Group by [segment, model] once and compute all window volumes + per-window mixes.

    Optimized: pre-group by [segment, model, powertrain], [segment, model, drive_type],
    and [segment, model, registration_type] to avoid per-group filter operations.
    """
    all_vol_cols: list[str] = list(dict.fromkeys(
        current_month_columns + same_month_columns +
        current_ytd_columns + prior_ytd_columns +
        current_rolling12_columns + prior_rolling12_columns +
        custom_range_columns + prior_custom_range_columns
    ))

    # Reuse grouped numeric records across windows instead of slicing a MultiIndex
    # once per model × category × window.
    def _row_sum(row: dict[str, float], cols: list[str]) -> float:
        return float(sum(row[c] for c in cols))

    def _grouped(extra: str | None = None) -> dict[tuple[str, ...], dict[str, float]]:
        keys = ["__segment_raw", "__model"]
        if extra:
            keys.append(extra)
        return frame.groupby(keys, dropna=False, sort=False)[all_vol_cols].sum().to_dict(orient="index")

    model_vols = _grouped()
    have_powertrain = "__powertrain" in frame.columns
    if have_powertrain:
        fuel_grouped = _grouped("__powertrain")

    have_drive = "__drive_type" in frame.columns
    if have_drive:
        drive_grouped = _grouped("__drive_type")

    have_reg = "__registration_type" in frame.columns
    if have_reg:
        reg_grouped = _grouped("__registration_type")

    def _colsum(grouped, idx, cols):
        row = grouped.get(idx)
        return _row_sum(row, cols) if row else 0.0

    stats: list[dict[str, Any]] = []
    for (segment, model), row in model_vols.items():
        month_vol = _row_sum(row, current_month_columns)
        ytd_vol = _row_sum(row, current_ytd_columns)
        rolling_vol = _row_sum(row, current_rolling12_columns)
        custom_vol = _row_sum(row, custom_range_columns) if custom_range_columns else 0
        if ytd_vol <= 0 and month_vol <= 0 and rolling_vol <= 0 and custom_vol <= 0:
            continue

        seg_str = str(segment).strip()
        mod_str = str(model).strip()
        base_key = (segment, model)

        entry: dict[str, Any] = {
            "segment": seg_str, "model": mod_str,
            "monthVolume": month_vol, "monthPrior": _row_sum(row, same_month_columns),
            "ytdVolume": ytd_vol, "ytdPrior": _row_sum(row, prior_ytd_columns),
            "rollingVolume": rolling_vol, "rollingPrior": _row_sum(row, prior_rolling12_columns),
            "customVolume": custom_vol,
            "customPrior": _row_sum(row, prior_custom_range_columns) if prior_custom_range_columns else 0,
        }

        if have_powertrain:
            entry["fuelMixMonth"] = {fuel: _colsum(fuel_grouped, base_key + (fuel,), current_month_columns) for fuel in fuel_order}
            entry["fuelMixYtd"] = {fuel: _colsum(fuel_grouped, base_key + (fuel,), current_ytd_columns) for fuel in fuel_order}
            entry["fuelMixRolling"] = {fuel: _colsum(fuel_grouped, base_key + (fuel,), current_rolling12_columns) for fuel in fuel_order}
            if custom_range_columns:
                entry["fuelMixCustom"] = {fuel: _colsum(fuel_grouped, base_key + (fuel,), custom_range_columns) for fuel in fuel_order}
            else:
                entry["fuelMixCustom"] = {}
        else:
            for k in ("fuelMixMonth", "fuelMixYtd", "fuelMixRolling", "fuelMixCustom"):
                entry[k] = {}

        if have_drive:
            entry["driveMixMonth"] = {dt: _colsum(drive_grouped, base_key + (dt,), current_month_columns) for dt in ("2WD", "4WD", "OTHER")}
            entry["driveMixYtd"] = {dt: _colsum(drive_grouped, base_key + (dt,), current_ytd_columns) for dt in ("2WD", "4WD", "OTHER")}
            entry["driveMixRolling"] = {dt: _colsum(drive_grouped, base_key + (dt,), current_rolling12_columns) for dt in ("2WD", "4WD", "OTHER")}
            if custom_range_columns:
                entry["driveMixCustom"] = {dt: _colsum(drive_grouped, base_key + (dt,), custom_range_columns) for dt in ("2WD", "4WD", "OTHER")}
            else:
                entry["driveMixCustom"] = {}
        else:
            for k in ("driveMixMonth", "driveMixYtd", "driveMixRolling", "driveMixCustom"):
                entry[k] = {}

        if have_reg:
            entry["registrationMixMonth"] = {rt: _colsum(reg_grouped, base_key + (rt,), current_month_columns) for rt in ("Business", "Private", "Other")}
            entry["registrationMixYtd"] = {rt: _colsum(reg_grouped, base_key + (rt,), current_ytd_columns) for rt in ("Business", "Private", "Other")}
            entry["registrationMixRolling"] = {rt: _colsum(reg_grouped, base_key + (rt,), current_rolling12_columns) for rt in ("Business", "Private", "Other")}
            if custom_range_columns:
                entry["registrationMixCustom"] = {rt: _colsum(reg_grouped, base_key + (rt,), custom_range_columns) for rt in ("Business", "Private", "Other")}
            else:
                entry["registrationMixCustom"] = {"Business": 0.0, "Private": 0.0, "Other": 0.0}
        else:
            default_reg = {"Business": 0.0, "Private": 0.0, "Other": 0.0}
            for k in ("registrationMixMonth", "registrationMixYtd", "registrationMixRolling", "registrationMixCustom"):
                entry[k] = dict(default_reg)

        stats.append(entry)
    return stats

def model_stats_to_ranking(
    stats: list[dict[str, Any]],
    segment: str,
    vol_key: str,
    prior_key: str,
    fuel_order: list[str],
    ranking_limit: int,
) -> list[dict[str, Any]]:
    """Convert pre-computed model stats into ranked items for a single segment.

    Selects the correct per-window fuel/drive/registration mixes based on *vol_key*,
    so that monthly rankings use monthly mixes, YTD uses YTD, etc.
    """
    _SUFFIX: dict[str, str] = {
        "monthVolume": "Month", "monthPrior": "Month",
        "ytdVolume": "Ytd", "ytdPrior": "Ytd",
        "rollingVolume": "Rolling", "rollingPrior": "Rolling",
        "customVolume": "Custom", "customPrior": "Custom",
    }
    suffix = _SUFFIX.get(vol_key, "Ytd")

    items = [s for s in stats if s["segment"] == segment]
    if not items:
        return []
    total = sum(s[vol_key] for s in items)
    if total <= 0:
        return []
    # Compute shares locally — avoid mutating shared stats dicts
    with_share = [(s, s[vol_key] / total) for s in items]
    with_share.sort(key=lambda x: (-x[1], -x[0][vol_key], x[0]["model"]))
    max_share = with_share[0][1] or 1.0
    result = []
    for rank, (s, share) in enumerate(with_share[:max(1, int(ranking_limit))], start=1):
        drive_mix = s.get(f"driveMix{suffix}", s.get("driveMixYtd", {}))
        reg_mix = s.get(f"registrationMix{suffix}", s.get("registrationMixYtd", {"Business": 0.0, "Private": 0.0, "Other": 0.0}))
        result.append({
            "model": s["model"],
            "volume": s[vol_key],
            "sharePct": share,
            "shareDisplay": f"{share * 100:.1f}%",
            "yoy": _delta_payload(s[vol_key], s[prior_key]),
            "fuelMix": s.get(f"fuelMix{suffix}", s.get("fuelMixYtd", {})),
            "driveMix": drive_mix,
            "registrationMix": reg_mix,
            "driveSharePct": _safe_share(drive_mix.get("4WD", 0), s[vol_key]),
            "driveShareDisplay": f"{_safe_share(drive_mix.get('4WD', 0), s[vol_key]) * 100:.1f}%",
            "rank": rank,
            "barPct": _safe_share(share, max_share),
        })
    return result


def _build_fuel_panel_items(
    seg: str,
    fuel_panels: tuple[str, ...],
    precomputed: dict[tuple[str, str, str], list[dict[str, Any]]],
    month_number: int,
    resolved_period: str,
    custom_range_periods: list[str] | None = None,
) -> list[dict[str, Any]]:
    """Build ordinary or origin-filtered panels from the same window rankings."""
    items: list[dict[str, Any]] = []
    for fuel_type in fuel_panels:
        item = {
            "fuelType": fuel_type,
            "ytdTitle": f"{fuel_type} YTD through month {month_number}",
            "rolling12Title": f"{fuel_type} Rolling 12M to {_short_period_label(resolved_period)}",
            "monthTitle": f"{fuel_type} {_short_period_label(resolved_period)}",
            "ytdRanking": precomputed.get((seg, fuel_type, "ytd"), []),
            "rolling12Ranking": precomputed.get((seg, fuel_type, "rolling12"), []),
            "monthRanking": precomputed.get((seg, fuel_type, "month"), []),
        }
        if custom_range_periods:
            item["customRangeTitle"] = (
                f"{fuel_type} Custom period · {_short_period_label(custom_range_periods[0])}"
                f"–{_short_period_label(custom_range_periods[-1])}"
            )
            item["customRangeRanking"] = precomputed.get((seg, fuel_type, "customRange"), [])
        items.append(item)
    return items


def _build_all_drilldowns(
    frame: pd.DataFrame,
    available_periods: list[str],
    resolved_period: str,
    same_month_last_year_period: str | None,
    segment_values: list[str],
    fuel_panels: tuple[str, ...],
    ranking_limit: int,
    custom_range_periods: list[str] | None = None,
) -> dict[str, dict[str, Any]]:
    """Compute drilldown payloads for multiple segments in a single model-level groupby pass."""
    year_text, month_text = resolved_period.split("-", 1)
    month_number = int(month_text)

    _pcm = _build_period_column_mappings(
        available_periods, resolved_period, None,
        same_month_last_year_period, custom_range_periods,
    )
    current_month_columns = _pcm["current_period_columns"]
    same_month_columns = _pcm["same_month_columns"]
    current_ytd_columns = _pcm["current_ytd_columns"]
    prior_ytd_columns = _pcm["prior_ytd_columns"]
    current_rolling12_columns = _pcm["current_rolling12_columns"]
    prior_rolling12_columns = _pcm["prior_rolling12_columns"]
    custom_range_columns = _pcm["custom_range_columns"]
    prior_custom_range_periods = _pcm["prior_custom_range_periods"]
    prior_custom_range_columns = _pcm["prior_custom_range_columns"]

    target_segments = set(segment_values)
    ranking_frame = frame[frame["__segment_raw"].isin(target_segments)]
    available_fuels = _available_fuel_types(ranking_frame)

    t_dd_start = time.monotonic()
    # ONE groupby pass over only the segments needed by this deck.
    all_stats = precompute_model_rankings(
        ranking_frame,
        current_month_columns, same_month_columns,
        current_ytd_columns, prior_ytd_columns,
        current_rolling12_columns, prior_rolling12_columns,
        custom_range_columns, prior_custom_range_columns,
        fuel_order=available_fuels,
    )

    t_precomp = time.monotonic()
    logger.info("MarketScan [%s] drilldown precompute_model_rankings: %.3fs  (%d stats)",
                resolved_period, t_precomp - t_dd_start, len(all_stats))
    fuel_windows = {
        "month": (current_month_columns, same_month_columns),
        "ytd": (current_ytd_columns, prior_ytd_columns),
        "rolling12": (current_rolling12_columns, prior_rolling12_columns),
    }
    if custom_range_periods:
        fuel_windows["customRange"] = (custom_range_columns, prior_custom_range_columns)
    fuel_panel_rankings = _precompute_single_fuel_panel_rankings(
        ranking_frame, fuel_windows,
        ranking_limit=ranking_limit,
    )

    # China-origin fuel panels (same ranking format, filtered to __origin == "中系")
    china_fuel_rankings: dict[tuple[str, str, str], list[dict[str, Any]]] = {}
    if "__origin" in ranking_frame.columns:
        china_frame = ranking_frame[ranking_frame["__origin"] == "中系"]
        if not china_frame.empty:
            china_fuel_rankings = _precompute_single_fuel_panel_rankings(
                china_frame, fuel_windows,
                ranking_limit=ranking_limit,
            )

    result: dict[str, dict[str, Any]] = {}
    for seg in segment_values:
        seg_frame = frame[frame["__segment_raw"] == seg]
        if seg_frame.empty or not any(s["segment"] == seg for s in all_stats):
            result[seg] = _empty_drilldown_payload(seg)
            continue

        seg_stats = [s for s in all_stats if s["segment"] == seg]
        seg_fuels = _available_fuel_types(seg_frame)

        # Fuel panels reuse the precomputed per-segment/fuel/model rankings.
        fuel_panel_items = _build_fuel_panel_items(
            seg, fuel_panels, fuel_panel_rankings, month_number, resolved_period,
            custom_range_periods,
        )

        rolling12_total = model_stats_to_ranking(all_stats, seg, "rollingVolume", "rollingPrior", seg_fuels, ranking_limit)
        headline_model = rolling12_total[0]["model"] if rolling12_total else "Market"
        headline_yoy = rolling12_total[0]["yoy"]["display"] if rolling12_total else "-"

        result[seg] = {
            "segment": seg,
            "segmentLabel": _segment_display_label(seg),
            "title": f"{_segment_display_label(seg)} models · YTD to {year_text}-{month_number:02d}",
            "summaryText": f"{headline_model} leads {_segment_display_label(seg)}. Rolling 12M YoY: {headline_yoy}.",
            "monthTotalRanking": {
                "title": "Monthly Total Model Ranking",
                "items": model_stats_to_ranking(all_stats, seg, "monthVolume", "monthPrior", seg_fuels, ranking_limit),
            },
            "rolling12TotalRanking": {
                "title": "Rolling 12M Total Model Ranking",
                "items": rolling12_total,
            },
            "customRangeTotalRanking": {
                "title": "Custom Range Total Model Ranking",
                "items": model_stats_to_ranking(all_stats, seg, "customVolume", "customPrior", seg_fuels, ranking_limit),
            } if custom_range_periods else None,
            "totalRanking": {
                "title": "YTD Total Model Ranking",
                "items": model_stats_to_ranking(all_stats, seg, "ytdVolume", "ytdPrior", seg_fuels, ranking_limit),
            },
            "monthFuelTrend": _build_month_fuel_trend(seg_frame, seg_fuels, resolved_period, available_periods),
            "rolling12FuelTrend": _build_rolling12_fuel_trend(seg_frame, seg_fuels, resolved_period, available_periods),
            "ytdFuelTrend": _build_ytd_fuel_trend(seg_frame, seg_fuels, resolved_period, available_periods),
            "customRangeFuelTrend": {
                **_build_custom_range_fuel_trend(seg_frame, seg_fuels, custom_range_periods),
            } if custom_range_periods else None,
            "fuelPanels": fuel_panel_items,
            "originFuelPanels": [
                {
                    "origin": "China",
                    "originLabel": "中系",
                    "fuelPanels": _build_fuel_panel_items(
                        seg, fuel_panels, china_fuel_rankings, month_number, resolved_period,
                        custom_range_periods,
                    ),
                }
            ],
        }
    return result


def query_ranking_trend(
    *,
    country: str,
    brand: str = "",
    model: str | None = None,
    segment: str | None = None,
    body_type: str | None = None,
    origin: str | None = None,
    panel_fuel: str | None = None,
    target_period: str | None = None,
    source_table: str = "monthly_brand_ranking",
    fuel_types: list[str] | None = None,
    msrp_min: float | None = None,
    msrp_max: float | None = None,
    length_min: float | None = None,
    length_max: float | None = None,
    sort_by: str = "sales",
    peers: list[str] | None = None,
) -> dict[str, Any]:
    """Return monthly trend data for a brand, brand+model or ranked model.

    *sort_by*: ``"sales"`` (total across all months, default) or ``"growth"``
    (latest-month YoY % change).
    """
    columns = _get_columns()
    country_options = _country_options(repo.current_dataset_token())
    selected_country = _normalize_country_lookup(country, country_options)

    month_cols = [
        col for col in columns.month_columns
        if not target_period or _month_column_to_period(col) <= target_period
    ]
    selected_columns = [
        columns.country_value, columns.make, columns.model,
        columns.segment, columns.powertrain, columns.length, columns.msrp,
        *month_cols,
    ]
    if body_type and columns.body_type:
        selected_columns.append(columns.body_type)
    if origin and columns.origin:
        selected_columns.append(columns.origin)

    dataset = repo._open_dataset()
    filter_expression = repo._build_filter_expression({columns.country_value: [selected_country["value"]]})
    table = dataset.to_table(columns=selected_columns, filter=filter_expression)
    frame = table.to_pandas()
    # Preserve unreported months for the comparison chart (not a zero sale).
    frame[month_cols] = frame[month_cols].apply(pd.to_numeric, errors="coerce")
    frame["__brand"] = frame[columns.make].astype(str).str.strip()
    frame["__model"] = frame[columns.model].astype(str).str.strip()
    frame["__segment_raw"] = frame[columns.segment].astype(str).str.strip()
    frame["__powertrain"] = frame[columns.powertrain].map(_normalize_powertrain)
    frame["__length"] = pd.to_numeric(frame[columns.length], errors="coerce").fillna(0.0)
    frame["__msrp"] = pd.to_numeric(frame[columns.msrp], errors="coerce").fillna(0.0)

    # Apply filters
    if segment == ALL_SUV_DRILLDOWN_KEY:
        frame = frame[frame["__segment_raw"].str.startswith("SUV", na=False)]
    elif segment:
        frame = frame[frame["__segment_raw"].isin(segment.split(", "))]
    if body_type:
        frame = frame[frame[columns.body_type].astype(str).str.strip().isin(body_type.split(", "))] if columns.body_type else frame.iloc[:0]
    if origin:
        frame = frame[frame[columns.origin].map(_normalize_origin) == origin] if columns.origin else frame.iloc[:0]
    if fuel_types:
        resolved: list[str] = []
        for f in fuel_types:
            for part in str(f).split(","):
                part = part.strip().upper()
                if part:
                    resolved.append(part)
        if resolved:
            frame = frame[frame["__powertrain"].isin(resolved)]
    if msrp_min is not None:
        frame = frame[frame["__msrp"] >= float(msrp_min)]
    if msrp_max is not None:
        frame = frame[frame["__msrp"] <= float(msrp_max)]
    if length_min is not None:
        frame = frame[frame["__length"] >= float(length_min)]
    if length_max is not None:
        frame = frame[frame["__length"] <= float(length_max)]
    # Fuel cards show a single powertrain's share of the whole selected segment.
    market_frame = frame
    if panel_fuel:
        frame = frame[frame["__powertrain"] == panel_fuel]
    comparison_frame = frame
    if brand:
        frame = frame[frame["__brand"].str.lower() == brand.strip().lower()]
        if model:
            comparison_frame = frame
            frame = frame[frame["__model"].str.lower() == model.strip().lower()]
    else:
        # Drilldowns group by the exact model label, not by a parsed brand prefix.
        frame = frame[frame["__model"] == model]
    entity_type = "model" if model else "brand"

    if frame.empty:
        return {
            "entityType": entity_type, "brand": brand, "model": model,
            "context": {"country": selected_country["label"], "segment": segment,
                        "sourceTable": source_table, "filtersApplied": True},
            "summary": {"currentMonthSales": 0, "ytdSales": 0, "marketShare": 0, "rankChange": 0},
            "trend": [],
            "models": [],
        }

    period_to_column = {_month_column_to_period(c): c for c in month_cols}
    monthly_sales = frame[month_cols].sum()
    msrp = frame["__msrp"].agg(["min", "max", "mean"])
    month_records = []
    for mc in month_cols:
        total = float(monthly_sales[mc])
        period = _month_column_to_period(mc)
        if total <= 0 and period != target_period:
            continue
        month_records.append({
            "month": period,
            "_sourceColumn": mc,
            "sales": total,
            "msrpMin": float(msrp["min"]),
            "msrpMax": float(msrp["max"]),
            "msrpAvg": float(msrp["mean"]),
        })

    if not month_records:
        return {
            "entityType": entity_type, "brand": brand, "model": model,
            "context": {"country": selected_country["label"], "segment": segment,
                        "sourceTable": source_table, "filtersApplied": True},
            "summary": {"currentMonthSales": 0, "ytdSales": 0, "marketShare": 0, "rankChange": 0},
            "trend": [],
            "models": [],
        }

    month_records.sort(key=lambda r: r["month"])
    for i, rec in enumerate(month_records):
        year = rec["month"][:4]
        rec["ytdSales"] = sum(
            r["sales"] for r in month_records[:i + 1]
            if r["month"][:4] == year
        )

    market_month_totals = market_frame[month_cols].sum()
    for rec in month_records:
        total_market = float(market_month_totals[rec["_sourceColumn"]])
        rec["marketShare"] = rec["sales"] / total_market if total_market > 0 else 0

    # Summary
    latest = month_records[-1] if month_records else {}
    prev = month_records[-2] if len(month_records) >= 2 else {}
    ytd_total = latest.get("ytdSales", 0)

    # All models with per-model metrics (only when brand-level)
    all_models: list[dict[str, Any]] = []
    if entity_type == "brand":
        # Latest month and same-month-last-year columns for growth calc
        latest_period = month_records[-1]["month"] if month_records else None
        latest_month_col = period_to_column.get(latest_period) if latest_period else None
        prev_year_period = _shift_period(latest_period, -12) if latest_period else None
        prev_year_col = period_to_column.get(prev_year_period) if prev_year_period else None

        model_agg = frame.groupby("__model")[month_cols].sum()
        model_sales: list[dict[str, Any]] = []
        for m_name, monthly in model_agg.iterrows():
            total_sales = float(monthly.sum())
            if total_sales <= 0:
                continue
            latest_sales = float(monthly.get(latest_month_col, 0))
            prev_year_sales = float(monthly.get(prev_year_col, 0))
            growth = round((latest_sales / prev_year_sales - 1) * 100, 1) if prev_year_sales > 0 else 0.0
            model_sales.append({
                "model": str(m_name).strip(),
                "sales": total_sales,
                "latestSales": latest_sales,
                "growth": growth,
            })

        total_brand = sum(m["sales"] for m in model_sales)
        for m in model_sales:
            m["shareWithinBrand"] = round(m["sales"] / total_brand, 4) if total_brand > 0 else 0

        # Sort
        if sort_by == "growth":
            model_sales.sort(key=lambda x: (-x["growth"], -x["sales"]))
        else:
            model_sales.sort(key=lambda x: -x["sales"])

        all_models = [
            {
                "model": m["model"],
                "sales": m["sales"],
                "shareWithinBrand": m["shareWithinBrand"],
                "growth": m["growth"],
            }
            for m in model_sales
        ]

    trend_records = [
        {key: value for key, value in record.items() if not key.startswith("_")}
        for record in month_records
    ]

    result = {
        "entityType": entity_type,
        "brand": brand,
        "model": model,
        "context": {
            "country": selected_country["label"],
            "segment": segment,
            "sourceTable": source_table,
            "filtersApplied": bool(segment or body_type or origin or panel_fuel or target_period or fuel_types
                                   or msrp_min or msrp_max or length_min or length_max),
        },
        "summary": {
            "currentMonthSales": latest.get("sales", 0),
            "ytdSales": ytd_total,
            "marketShare": latest.get("marketShare", 0),
            "rankChange": (
                round((latest.get("sales", 0) / prev["sales"] - 1) * 100, 1)
                if prev and prev.get("sales", 0) > 0 else 0
            ),
        },
        "trend": trend_records,
        "topModels": all_models,
        "models": all_models,
    }
    if peers:
        key = "__model" if model else "__brand"
        names = list(dict.fromkeys([model or brand, *peers]))
        ranked = comparison_frame[comparison_frame[key].isin(names)]
        totals = ranked.groupby(key, sort=False)[month_cols].sum(min_count=1)
        totals = totals.rename(columns=_month_column_to_period)
        months = pd.period_range(min(period_to_column), max(period_to_column), freq="M").astype(str).tolist()
        totals = totals.reindex(columns=months)
        result["comparison"] = {
            "months": months,
            "series": [
                {"name": name, "sales": [float(v) if pd.notna(v) else None for v in totals.loc[name]]}
                for name in names if name in totals.index
            ],
        }
    return result


def _resolve_deck_period(
    country: str | None,
    target_period: str | None,
    time_range: dict[str, str] | None,
    available_periods: list[str],
) -> str:
    # Explicit selections take precedence; freshness only chooses the default.
    requested_period = target_period
    if not requested_period and time_range:
        range_detail = _resolve_period_range_detail(
            available_periods, time_range, _resolve_period(None, available_periods),
        )
        requested_period = (range_detail["resolvedTimeRange"] or {}).get("end")
    if requested_period:
        return _resolve_period(requested_period, available_periods)
    selected_country = _normalize_country_lookup(country, _country_options(repo.current_dataset_token()))
    for item in repo.country_data_freshness():
        if str(item["country"]).strip().lower() == selected_country["value"].strip().lower():
            return _resolve_period(_month_column_to_period(str(item["latestMonth"])), available_periods)
    return _resolve_period(None, available_periods)


def query_market_scan_deck(
    country: str | None,
    target_period: str | None,
    time_range: dict[str, str] | None,
    fuel_types: list[str],
    trend_window_months: int,
    origin_window_months: int,
    body_window_months: int,
    ranking_limit: int,
    drilldown_segments: list[str],
    body_types: list[str],
    view: str | None = None,
) -> dict[str, Any]:
    ranking_limit = max(MIN_MARKET_SCAN_RANKING_LIMIT, int(ranking_limit))
    dataset_token = repo.current_dataset_token()

    # --- in-process cache (fast path) ---
    time_range_key = ""
    if time_range:
        time_range_key = f"{time_range.get('start', '')}:{time_range.get('end', '')}"
    view_key = view or "all"
    ds_key = ",".join(sorted(drilldown_segments)) if drilldown_segments else "_"
    bt_key = ",".join(sorted(body_types)) if body_types else "_"
    local_key = f"{country}|{target_period}|{time_range_key}|{','.join(sorted(fuel_types))}|{trend_window_months}|{origin_window_months}|{body_window_months}|{ranking_limit}|{ds_key}|{bt_key}|{view_key}"
    now = time.monotonic()
    local_cached = _deck_cache.get(local_key)
    if local_cached is not None:
        local_cached_at, local_cached_token, local_cached_result = local_cached
        if local_cached_token == dataset_token and (now - local_cached_at) < _DECK_CACHE_TTL_SECONDS:
            logger.info("MarketScan [%s] local-cache HIT", target_period or "latest")
            return local_cached_result

    # --- Redis cache (shared across workers) ---
    redis_client = get_redis_client()
    acquired_cache_lock_key: str | None = None
    if redis_client is not None:
        try:
            columns = _get_columns()
            available_periods = _available_periods(columns)
            resolved_period = _resolve_deck_period(country, target_period, time_range, available_periods)
            cache_key = build_deck_cache_key(
                country or "", resolved_period, time_range,
                fuel_types, ranking_limit, dataset_token,
                trend_window_months=trend_window_months,
                origin_window_months=origin_window_months,
                body_window_months=body_window_months,
                drilldown_segments=drilldown_segments,
                body_types=body_types,
                view=view,
            )
            t_cache_start = time.monotonic()
            cached = get_cached_deck(redis_client, cache_key)
            t_cache_read = time.monotonic()
            if cached is not None:
                logger.info("MarketScan [%s] redis HIT (%.3fs read)", resolved_period, t_cache_read - t_cache_start)
                with _deck_cache_lock:
                    _deck_cache[local_key] = (now, dataset_token, cached)
                return cached
            logger.info("MarketScan [%s] redis MISS", resolved_period)
            if acquire_compute_lock(redis_client, cache_key):
                acquired_cache_lock_key = cache_key
            else:
                waited = wait_for_cache(redis_client, cache_key)
                if waited is not None:
                    logger.info("MarketScan [%s] redis waiter GOT cache from peer", resolved_period)
                    with _deck_cache_lock:
                        _deck_cache[local_key] = (now, dataset_token, waited)
                    return waited
        except Exception:
            pass

    # --- Compute ---
    t_compute_start = time.monotonic()
    try:
        result = _query_market_scan_deck_impl(
            country, target_period, time_range, fuel_types,
            trend_window_months, origin_window_months, body_window_months,
            ranking_limit, drilldown_segments, body_types, view=view,
        )
    except Exception:
        if redis_client is not None and acquired_cache_lock_key is not None:
            release_compute_lock(redis_client, acquired_cache_lock_key)
        raise
    t_compute_end = time.monotonic()
    _resolved_label = result.get("metadata", {}).get("resolvedPeriod", target_period or "?")
    logger.info("MarketScan [%s] compute: %.3fs", _resolved_label, t_compute_end - t_compute_start)

    # --- Store ---
    with _deck_cache_lock:
        _deck_cache[local_key] = (now, dataset_token, result)
        if len(_deck_cache) > 32:
            oldest_key = min(_deck_cache, key=lambda k: _deck_cache[k][0])
            _deck_cache.pop(oldest_key, None)

    if redis_client is not None:
        try:
            resolved_p = result.get("metadata", {}).get("resolvedPeriod", target_period or "latest")
            cache_key = build_deck_cache_key(
                country or "", resolved_p, time_range,
                fuel_types, ranking_limit, dataset_token,
                trend_window_months=trend_window_months,
                origin_window_months=origin_window_months,
                body_window_months=body_window_months,
                drilldown_segments=drilldown_segments,
                body_types=body_types,
                view=view,
            )
            set_cached_deck(redis_client, cache_key, result)
        except Exception:
            pass
        finally:
            if acquired_cache_lock_key is not None:
                release_compute_lock(redis_client, acquired_cache_lock_key)

    return result

def query_positioning_pricing_deck(
    *,
    country: str | None,
    target_period: str | None,
    time_range: dict[str, str] | None,
    fuel_types: list[str],
    sales_mode: str,
    top_n: int,
    msrp_min: float | None,
    msrp_max: float | None,
    length_min: float | None,
    length_max: float | None,
    price_band_size: int | None,
) -> dict[str, Any]:
    return _query_positioning_pricing_deck_impl(
        country=country,
        target_period=target_period,
        time_range=time_range,
        fuel_types=fuel_types,
        sales_mode=sales_mode,
        top_n=top_n,
        msrp_min=msrp_min,
        msrp_max=msrp_max,
        length_min=length_min,
        length_max=length_max,
        price_band_size=price_band_size,
    )


def _query_positioning_pricing_deck_impl(
    *,
    country: str | None,
    target_period: str | None,
    time_range: dict[str, str] | None,
    fuel_types: list[str],
    sales_mode: str,
    top_n: int,
    msrp_min: float | None,
    msrp_max: float | None,
    length_min: float | None,
    length_max: float | None,
    price_band_size: int | None,
) -> dict[str, Any]:
    columns = _get_columns()
    if not columns.length or not columns.msrp:
        raise RuntimeError("Positioning pricing columns are incomplete")

    available_periods = _available_periods(columns)
    resolved_period = _resolve_deck_period(country, target_period, time_range, available_periods)
    custom_periods = _normalize_period_range(available_periods, time_range, resolved_period)
    selected_sales_mode = _normalize_positioning_sales_mode(sales_mode)
    sales_periods, sales_mode_label, sales_metric_label = _resolve_positioning_sales_window(
        available_periods,
        resolved_period,
        selected_sales_mode,
        custom_periods,
    )
    sales_columns = [_period_to_month_column(period) for period in sales_periods]
    sales_column = "__positioning_sales"

    country_options = _country_options(repo.current_dataset_token())
    selected_country = _normalize_country_lookup(country, country_options)

    selected_columns = [
        columns.country_value,
        columns.make,
        columns.model,
        columns.segment,
        columns.powertrain,
        columns.length,
        columns.msrp,
        *sales_columns,
    ]
    if columns.trim and columns.trim not in selected_columns:
        selected_columns.append(columns.trim)
    if columns.country_label and columns.country_label not in selected_columns:
        selected_columns.append(columns.country_label)

    dataset = repo._open_dataset()
    filter_expression = repo._build_filter_expression({columns.country_value: [selected_country["value"]]})
    table = dataset.to_table(columns=selected_columns, filter=filter_expression)
    frame = table.to_pandas()
    frame = _ensure_numeric_columns(frame, [*sales_columns, columns.length, columns.msrp])
    frame["__brand"] = frame[columns.make].astype(str).str.strip()
    frame["__model"] = frame[columns.model].astype(str).str.strip()
    frame["__model_key"] = frame["__brand"] + "::" + frame["__model"]
    frame["__segment_raw"] = frame[columns.segment].astype(str).str.strip()
    frame["__powertrain"] = frame[columns.powertrain].map(_normalize_powertrain)
    frame["__trim"] = (
        frame[columns.trim].astype(str).str.strip()
        if columns.trim and columns.trim in frame.columns
        else ""
    )
    frame["__length"] = pd.to_numeric(frame[columns.length], errors="coerce").fillna(0.0)
    frame["__msrp"] = pd.to_numeric(frame[columns.msrp], errors="coerce").fillna(0.0)
    frame[sales_column] = _series_sum(frame, sales_columns)
    frame = frame[
        (frame["__brand"] != "")
        & (frame["__model"] != "")
        & (frame["__model_key"] != "::")
        & (frame["__segment_raw"] != "")
        & (frame["__powertrain"] != "OTHER")
        & (frame["__length"] > 0)
        & (frame["__msrp"] > 0)
    ].copy()

    current_price_candidates, jato_link_candidates, price_overlay_meta = _load_positioning_overlay_candidates(
        selected_country,
        frame,
    )
    frame, overlay_result_meta = _apply_positioning_current_price_overlay(
        frame,
        current_price_candidates,
        jato_link_candidates,
    )
    price_overlay_meta = {
        "sourceMode": price_overlay_meta.get("mode"),
        **price_overlay_meta,
        **overlay_result_meta,
    }

    available_fuels = [
        fuel for fuel in POSITIONING_FUEL_ORDER
        if fuel in _available_fuel_types(frame)
    ]
    selected_fuels = _normalize_selected_fuels(fuel_types, available_fuels)
    selected_fuels = [fuel for fuel in POSITIONING_FUEL_ORDER if fuel in selected_fuels]
    filtered_frame = frame[frame["__powertrain"].isin(selected_fuels)].copy()

    if selected_sales_mode == "rolling12":
        page_title = f"{selected_country['label']} · Price positioning · Rolling 12M to {resolved_period}"
        sales_metric_detail = "Rolling 12M sales"
    elif selected_sales_mode == "ytd":
        page_title = f"{selected_country['label']} · Price positioning · YTD to {resolved_period}"
        sales_metric_detail = "YTD sales"
    else:
        page_title = f"{selected_country['label']} · Price positioning · {resolved_period}"
        sales_metric_detail = "Monthly sales"
    if custom_periods:
        page_title = f"{selected_country['label']} {custom_periods[0]} ~ {custom_periods[-1]} · Price positioning"
        sales_metric_detail = "Custom period sales"
    metadata = {
        "protocolVersion": "positioning-pricing/v1",
        "requestedPeriod": target_period,
        "resolvedPeriod": resolved_period,
        "latestPeriod": available_periods[-1],
        "selectedCountry": selected_country["value"],
        "selectedCountryLabel": selected_country["label"],
        "selectedFuelTypes": selected_fuels,
            "selectedSalesMode": selected_sales_mode,
            "selectedTimeRange": {
                "start": custom_periods[0],
                "end": custom_periods[-1],
            } if custom_periods else None,
            "customRangeActive": bool(custom_periods),
            "selectedTopN": int(top_n),
        "availableSalesModes": [
            {"value": "month", "label": "Month"},
            {"value": "ytd", "label": "YTD"},
            {"value": "rolling12", "label": "Rolling 12M"},
        ],
        "availableCountries": country_options,
        "availablePeriods": [{"value": period, "label": _short_period_label(period)} for period in available_periods],
        "availableFuelTypes": available_fuels,
        "priceOverlay": price_overlay_meta,
        "labels": {
            "pageTitle": page_title,
            "currentMonthShort": _short_period_label(resolved_period),
            "salesModeLabel": sales_mode_label,
        },
    }

    return {
        "metadata": metadata,
        "pages": {
            "overview": _build_positioning_page_payload(
                filtered_frame,
                page_key="overview",
                title="Market overview",
                subtitle="Price bands and powertrains across all segments",
                sales_column=sales_column,
                sales_metric_label=sales_metric_label,
                sales_metric_detail=sales_metric_detail,
                selected_fuels=selected_fuels,
                top_n=top_n,
                msrp_min=msrp_min,
                msrp_max=msrp_max,
                price_band_size=price_band_size,
                length_min=length_min,
                length_max=length_max,
            ),
            "suvAll": _build_positioning_page_payload(
                filtered_frame,
                page_key="suvAll",
                title="All SUVs",
                subtitle="SUV price bands and powertrains",
                sales_column=sales_column,
                sales_metric_label=sales_metric_label,
                sales_metric_detail=sales_metric_detail,
                selected_fuels=selected_fuels,
                top_n=top_n,
                msrp_min=msrp_min,
                msrp_max=msrp_max,
                price_band_size=price_band_size,
                length_min=length_min,
                length_max=length_max,
            ),
            "suvA0": _build_positioning_page_payload(
                filtered_frame,
                page_key="suvA0",
                title="SUV-A0",
                subtitle="SUV A0 price bands and powertrains",
                sales_column=sales_column,
                sales_metric_label=sales_metric_label,
                sales_metric_detail=sales_metric_detail,
                selected_fuels=selected_fuels,
                top_n=top_n,
                msrp_min=msrp_min,
                msrp_max=msrp_max,
                price_band_size=price_band_size,
                length_min=length_min,
                length_max=length_max,
            ),
            "suvA": _build_positioning_page_payload(
                filtered_frame,
                page_key="suvA",
                title="SUV-A",
                subtitle="SUV A price bands and powertrains",
                sales_column=sales_column,
                sales_metric_label=sales_metric_label,
                sales_metric_detail=sales_metric_detail,
                selected_fuels=selected_fuels,
                top_n=top_n,
                msrp_min=msrp_min,
                msrp_max=msrp_max,
                price_band_size=price_band_size,
                length_min=length_min,
                length_max=length_max,
            ),
            "suvBPlus": _build_positioning_page_payload(
                filtered_frame,
                page_key="suvBPlus",
                title="SUV-B+",
                subtitle="SUV B+ price bands and powertrains",
                sales_column=sales_column,
                sales_metric_label=sales_metric_label,
                sales_metric_detail=sales_metric_detail,
                selected_fuels=selected_fuels,
                top_n=top_n,
                msrp_min=msrp_min,
                msrp_max=msrp_max,
                price_band_size=price_band_size,
                length_min=length_min,
                length_max=length_max,
            ),
        },
    }


def query_version_comparison_deck(
    *,
    country: str | None,
    target_period: str | None,
    time_range: dict[str, str] | None,
    fuel_types: list[str],
    sales_mode: str,
    comparison_mode: str = "same_segment",
    segment: str | None,
    models: list[str],
    refill_models: bool = False,
    msrp_min: float | None,
    msrp_max: float | None,
    price_band_size: int | None,
    body_type: str | None = None,
    drive_types: list[str] | None = None,
    segments: list[str] | None = None,
    length_min: float | None = None,
    length_max: float | None = None,
) -> dict[str, Any]:
    dataset_token = repo.current_dataset_token()
    request_key = _version_comparison_cache_key(
        country=country,
        target_period=target_period,
        time_range=time_range,
        fuel_types=fuel_types,
        sales_mode=sales_mode,
        comparison_mode=comparison_mode,
        segment=segment,
        models=models,
        refill_models=refill_models,
        msrp_min=msrp_min,
        msrp_max=msrp_max,
        price_band_size=price_band_size,
        body_type=body_type,
        drive_types=drive_types,
        segments=segments,
        length_min=length_min,
        length_max=length_max,
    )
    local_key = f"vc|{request_key}"
    now = time.monotonic()
    local_cached = _deck_cache.get(local_key)
    if local_cached is not None:
        cached_at, cached_token, cached_payload = local_cached
        if cached_token == dataset_token and (now - cached_at) < _DECK_CACHE_TTL_SECONDS:
            logger.info("VersionComparison local-cache HIT")
            return _with_version_comparison_cache_state(cached_payload, "MEMORY")

    redis_client = get_redis_client()
    redis_cache_key = _version_comparison_redis_key(request_key, dataset_token)
    acquired_cache_lock_key: str | None = None
    if redis_client is not None:
        try:
            cached = get_cached_deck(redis_client, redis_cache_key)
            if cached is not None:
                logger.info("VersionComparison redis HIT")
                _store_version_comparison_local_cache(local_key, dataset_token, cached, now)
                return _with_version_comparison_cache_state(cached, "REDIS")
        except Exception:
            pass

    disk_cached = _read_version_comparison_persistent_cache(request_key, dataset_token)
    if disk_cached is not None:
        logger.info("VersionComparison persistent-cache HIT")
        _store_version_comparison_local_cache(local_key, dataset_token, disk_cached, now)
        return _with_version_comparison_cache_state(disk_cached, "DISK")

    if redis_client is not None:
        try:
            if acquire_compute_lock(redis_client, redis_cache_key):
                acquired_cache_lock_key = redis_cache_key
            else:
                waited = wait_for_cache(redis_client, redis_cache_key)
                if waited is not None:
                    logger.info("VersionComparison redis waiter GOT cache from peer")
                    _store_version_comparison_local_cache(local_key, dataset_token, waited, now)
                    return _with_version_comparison_cache_state(waited, "REDIS")
        except Exception:
            acquired_cache_lock_key = None

    try:
        t_compute_start = time.monotonic()
        result = _query_version_comparison_deck_impl(
            country=country,
            target_period=target_period,
            time_range=time_range,
            fuel_types=fuel_types,
            sales_mode=sales_mode,
            comparison_mode=comparison_mode,
            segment=segment,
            models=models,
            refill_models=refill_models,
            msrp_min=msrp_min,
            msrp_max=msrp_max,
            price_band_size=price_band_size,
            body_type=body_type,
            drive_types=drive_types,
            segments=segments,
            length_min=length_min,
            length_max=length_max,
        )
        logger.info("VersionComparison compute: %.3fs", time.monotonic() - t_compute_start)
    except Exception:
        if redis_client is not None and acquired_cache_lock_key is not None:
            release_compute_lock(redis_client, acquired_cache_lock_key)
        raise

    _store_version_comparison_local_cache(local_key, dataset_token, result, now)
    _write_version_comparison_persistent_cache(request_key, dataset_token, result)

    if redis_client is not None:
        try:
            set_cached_deck(
                redis_client,
                redis_cache_key,
                _without_version_comparison_cache_state(result),
            )
        except Exception:
            pass
        finally:
            if acquired_cache_lock_key is not None:
                release_compute_lock(redis_client, acquired_cache_lock_key)

    return _with_version_comparison_cache_state(result, "MISS")


def _query_version_comparison_deck_impl(
    *,
    country: str | None,
    target_period: str | None,
    time_range: dict[str, str] | None,
    fuel_types: list[str],
    sales_mode: str,
    comparison_mode: str = "same_segment",
    segment: str | None,
    models: list[str],
    refill_models: bool = False,
    msrp_min: float | None,
    msrp_max: float | None,
    price_band_size: int | None,
    body_type: str | None = None,
    drive_types: list[str] | None = None,
    segments: list[str] | None = None,
    length_min: float | None = None,
    length_max: float | None = None,
) -> dict[str, Any]:
    columns = _get_columns()
    if not columns.length or not columns.msrp or not columns.version:
        raise RuntimeError("Version comparison columns are incomplete")

    available_periods = _available_periods(columns)
    resolved_period = _resolve_deck_period(country, target_period, time_range, available_periods)
    custom_periods = _normalize_period_range(available_periods, time_range, resolved_period)
    selected_sales_mode = _normalize_positioning_sales_mode(sales_mode)
    sales_periods, sales_mode_label, sales_metric_label = _resolve_positioning_sales_window(
        available_periods,
        resolved_period,
        selected_sales_mode,
        custom_periods,
    )
    sales_columns = [_period_to_month_column(period) for period in sales_periods]
    sales_column = "__comparison_sales"

    country_options = _country_options(repo.current_dataset_token())
    selected_country = _normalize_country_lookup(country, country_options)

    selected_columns = [
        columns.country_value,
        columns.make,
        columns.model,
        columns.version,
        columns.segment,
        columns.powertrain,
        columns.length,
        columns.msrp,
        *sales_columns,
    ]
    if columns.trim and columns.trim not in selected_columns:
        selected_columns.append(columns.trim)
    if columns.country_label and columns.country_label not in selected_columns:
        selected_columns.append(columns.country_label)
    if columns.drive_type and columns.drive_type not in selected_columns:
        selected_columns.append(columns.drive_type)
    if columns.body_type and columns.body_type not in selected_columns:
        selected_columns.append(columns.body_type)
    selected_columns = list(dict.fromkeys(selected_columns))

    dataset = repo._open_dataset()
    filter_expression = repo._build_filter_expression({columns.country_value: [selected_country["value"]]})
    numeric_columns = [*sales_columns, columns.length, columns.msrp]

    def _dimension_text(series: pd.Series) -> pd.Series:
        text = series.where(series.notna(), "").astype(str).str.strip()
        return text.mask(text.str.lower().isin({"<na>", "nan", "none", "nat", "null"}), "")

    def _prepare_version_comparison_frame(raw_frame: pd.DataFrame, *, discovery: bool = False) -> pd.DataFrame:
        prepared = _ensure_numeric_columns(raw_frame, numeric_columns)
        prepared["__brand"] = _dimension_text(prepared[columns.make])
        prepared["__model"] = _dimension_text(prepared[columns.model])
        prepared["__model_key"] = prepared["__brand"] + "::" + prepared["__model"]
        prepared["__version"] = version_labels(prepared[columns.version], prepared.get(columns.trim))
        prepared["__trim"] = _dimension_text(prepared[columns.trim]) if columns.trim and columns.trim in prepared.columns else prepared["__version"]
        prepared["__segment_raw"] = _dimension_text(prepared[columns.segment])
        prepared["__powertrain"] = prepared[columns.powertrain].map(_normalize_powertrain)
        prepared["__length"] = pd.to_numeric(prepared[columns.length], errors="coerce").fillna(0.0)
        prepared["__msrp"] = pd.to_numeric(prepared[columns.msrp], errors="coerce").fillna(0.0)
        prepared["__drive_type"] = _dimension_text(prepared[columns.drive_type]) if columns.drive_type and columns.drive_type in prepared.columns else ""
        prepared["__body_type"] = _dimension_text(prepared[columns.body_type]) if columns.body_type and columns.body_type in prepared.columns else ""
        prepared[sales_column] = _series_sum(prepared, sales_columns)
        return prepared[
            (prepared["__brand"] != "")
            & (prepared["__model"] != "")
            & (prepared["__model_key"] != "::")
            & (prepared["__version"] != "")
            & (prepared["__segment_raw"] != "")
            & (prepared["__powertrain"] != "OTHER")
            & (discovery | ((prepared["__length"] > 0) & (prepared["__msrp"] > 0)))
            & (prepared[sales_column] > 0)
        ].copy()

    country_frame = _prepare_version_comparison_frame(
        dataset.to_table(columns=selected_columns, filter=filter_expression).to_pandas(), discovery=True
    )
    frame = country_frame[(country_frame["__length"] > 0) & (country_frame["__msrp"] > 0)]

    available_fuels = [
        fuel for fuel in POSITIONING_FUEL_ORDER
        if fuel in _available_fuel_types(frame)
    ]
    selected_fuels = _normalize_selected_fuels(fuel_types, available_fuels)
    selected_fuels = [fuel for fuel in POSITIONING_FUEL_ORDER if fuel in selected_fuels]
    fuel_frame = frame[frame["__powertrain"].isin(selected_fuels)].copy()

    def _read_global_version_frame(filters: dict[str, list[str]]) -> pd.DataFrame:
        return _prepare_version_comparison_frame(
            dataset.to_table(
                columns=selected_columns,
                filter=repo._build_filter_expression(filters),
            ).to_pandas()
        )

    def _apply_free_candidate_filters(source: pd.DataFrame) -> pd.DataFrame:
        candidate = source.copy()
        if body_type and body_type.strip():
            candidate = candidate[candidate["__body_type"] == body_type.strip()]
        if length_min is not None:
            candidate = candidate[candidate["__length"] >= float(length_min)]
        if length_max is not None:
            candidate = candidate[candidate["__length"] <= float(length_max)]
        if msrp_min is not None:
            candidate = candidate[candidate["__msrp"] >= float(msrp_min)]
        if msrp_max is not None:
            candidate = candidate[candidate["__msrp"] <= float(msrp_max)]
        if drive_types:
            candidate = candidate[candidate["__drive_type"].isin(drive_types)]
        if segments:
            candidate = candidate[candidate["__segment_raw"].isin(segments)]
        return candidate

    # --- Comparison mode logic ---
    if comparison_mode == "same_segment":
        # Segment = hard single filter
        selected_segment, available_segments = _resolve_version_comparison_segment(
            fuel_frame, segment, sales_column=sales_column,
        )
        segment_frame = fuel_frame[fuel_frame["__segment_raw"] == selected_segment].copy() if selected_segment else fuel_frame.iloc[0:0].copy()
        selected_models, _ = _resolve_version_comparison_models(
            segment_frame, models, sales_column=sales_column, refill_models=refill_models,
        )
        comparison_frame = segment_frame[segment_frame["__model_key"].isin(selected_models)].copy() if selected_models else segment_frame.iloc[0:0].copy()
        candidate_model_options = _build_all_model_options(segment_frame, sales_column)
        if selected_segment:
            global_frame = _read_global_version_frame({columns.segment: [selected_segment]})
            global_fuel_frame = global_frame[global_frame["__powertrain"].isin(selected_fuels)].copy()
            global_candidate_frame = global_fuel_frame[global_fuel_frame["__segment_raw"] == selected_segment].copy()
        else:
            global_fuel_frame = fuel_frame.iloc[0:0].copy()
            global_candidate_frame = global_fuel_frame
        candidate_source_frame = segment_frame
    else:  # free_comparison
        # Candidate pool: optional filters (body, length, msrp, drive, segments)
        candidate_frame = _apply_free_candidate_filters(fuel_frame)
        global_filters: dict[str, list[str]] = {}
        if columns.body_type and body_type and body_type.strip():
            global_filters[columns.body_type] = [body_type.strip()]
        if columns.drive_type and drive_types:
            global_filters[columns.drive_type] = drive_types
        if segments:
            global_filters[columns.segment] = segments
        global_frame = _read_global_version_frame(global_filters)
        global_fuel_frame = global_frame[global_frame["__powertrain"].isin(selected_fuels)].copy()
        global_candidate_frame = _apply_free_candidate_filters(global_fuel_frame)
        available_segments = _build_model_option_list(fuel_frame, "__segment_raw", sales_column)
        selected_segment = ""
        # Selected basket follows the same filtered candidate pool as Add Model.
        selected_models, _ = _resolve_version_comparison_models(
            candidate_frame,
            models,
            sales_column=sales_column,
            refill_models=refill_models,
        )
        # Candidate pool = models within the filtered candidate frame
        candidate_model_options = _build_all_model_options(candidate_frame, sales_column)
        comparison_frame = candidate_frame[candidate_frame["__model_key"].isin(selected_models)].copy() if selected_models else candidate_frame.iloc[0:0].copy()
        candidate_source_frame = candidate_frame

    # Build enhanced model options with metadata
    def _build_enhanced_model_options(model_list: list[str], source_frame: pd.DataFrame) -> list[dict[str, Any]]:
        if not model_list or source_frame.empty or "__model_key" not in source_frame.columns:
            return []

        requested = {str(model_key) for model_key in model_list}
        model_rows = source_frame[source_frame["__model_key"].isin(requested)].copy()
        if model_rows.empty:
            return []

        def _first_text(values: pd.Series) -> str:
            for value in values:
                text = str(value).strip()
                if text:
                    return text
            return ""

        def _join_text(values: pd.Series) -> str:
            normalized = sorted({str(value).strip() for value in values if str(value).strip()})
            return " / ".join(normalized)

        def _positive_median(values: pd.Series) -> float:
            numeric = pd.to_numeric(values, errors="coerce")
            numeric = numeric[numeric > 0]
            return float(numeric.median()) if len(numeric) > 0 else 0.0

        grouped = model_rows.groupby("__model_key", sort=False).agg(
            brand=("__brand", _first_text),
            label=("__model", _first_text),
            segment=("__segment_raw", _first_text),
            powertrain=("__powertrain", _join_text),
            bodyType=("__body_type", _first_text),
            driveType=("__drive_type", _join_text),
            lengthMm=("__length", _positive_median),
            msrpMedian=("__msrp", _positive_median),
        )
        model_agg = {
            str(model_key): {
                "value": str(model_key),
                "modelKey": str(model_key),
                "label": str(row["label"] or model_key),
                "brand": str(row["brand"]),
                "segment": str(row["segment"]),
                "powertrain": str(row["powertrain"]),
                "bodyType": str(row["bodyType"]),
                "driveType": str(row["driveType"]),
                "lengthMm": float(row["lengthMm"]),
                "msrpMedian": float(row["msrpMedian"]),
            }
            for model_key, row in grouped.iterrows()
        }
        return [model_agg[model_key] for model_key in model_list if model_key in model_agg]

    # Enhanced availableModels with metadata
    enhanced_available_models = _build_enhanced_model_options(
        [opt["value"] for opt in candidate_model_options],
        candidate_source_frame,
    )
    global_discovery_frame = pd.concat(
        [frame, global_candidate_frame],
        ignore_index=True,
    ).drop_duplicates()
    global_available_models = _build_enhanced_model_options(
        [opt["value"] for opt in _build_all_model_options(global_discovery_frame, sales_column)],
        global_discovery_frame,
    )
    # A local model without coordinates is discoverable, never plotted at zero
    # or presented with a different market's price.
    incomplete = country_frame[~country_frame["__model_key"].isin(frame["__model_key"])]
    if not incomplete.empty:
        totals = incomplete.groupby("__model_key")[sales_column].sum()
        local_options = _build_enhanced_model_options(list(totals.index), incomplete)
        for option in local_options:
            option["unplottedSales"] = float(totals[option["value"]])
        global_available_models = local_options + [
            option for option in global_available_models if option["value"] not in totals.index
        ]
    # Detect mixed segment
    selected_model_details = _build_enhanced_model_options(selected_models, comparison_frame)
    selected_segments_set = {m["segment"] for m in selected_model_details if m["segment"]}
    is_mixed_segment = len(selected_segments_set) > 1

    # Suggested length range: segment-based in same_segment, full range in free_comparison
    if comparison_mode == "same_segment" and selected_segment:
        seg_lengths = fuel_frame[fuel_frame["__segment_raw"] == selected_segment]["__length"]
        seg_lengths = seg_lengths[(seg_lengths > 0) & (seg_lengths < 6000)]
        if len(seg_lengths) > 0:
            suggested_length_min = float(seg_lengths.quantile(0.05))
            suggested_length_max = float(seg_lengths.quantile(0.95))
        else:
            suggested_length_min, suggested_length_max = None, None
    else:
        all_lengths = fuel_frame["__length"]
        all_lengths = all_lengths[(all_lengths > 0) & (all_lengths < 6000)]
        if len(all_lengths) > 0:
            suggested_length_min = float(all_lengths.min())
            suggested_length_max = float(all_lengths.max())
        else:
            suggested_length_min, suggested_length_max = None, None

    # Round to nearest 50
    if suggested_length_min is not None:
        suggested_length_min = round(suggested_length_min / 50) * 50
    if suggested_length_max is not None:
        suggested_length_max = round(suggested_length_max / 50) * 50

    segment_label = _segment_display_label(selected_segment) if selected_segment else ""
    if comparison_mode == "free_comparison":
        page_title = f"{selected_country['label']} · Free comparison · {resolved_period}"
        sales_metric_detail = "Monthly sales"
    elif selected_sales_mode == "rolling12":
        page_title = f"{selected_country['label']} {segment_label or 'Segment'} · Versions · Rolling 12M to {resolved_period}"
        sales_metric_detail = "Rolling 12M sales"
    elif selected_sales_mode == "ytd":
        page_title = f"{selected_country['label']} {segment_label or 'Segment'} · Versions · YTD to {resolved_period}"
        sales_metric_detail = "YTD sales"
    else:
        page_title = f"{selected_country['label']} {segment_label or 'Segment'} · Versions · {resolved_period}"
        sales_metric_detail = "Monthly sales"
    if custom_periods:
        page_title = f"{selected_country['label']} {segment_label or 'Multiple segments'} {custom_periods[0]} ~ {custom_periods[-1]} · Version comparison"
        sales_metric_detail = "Custom period sales"

    return {
        "metadata": {
            "protocolVersion": "version-comparison/v2",
            "requestedPeriod": target_period,
            "resolvedPeriod": resolved_period,
            "latestPeriod": available_periods[-1],
            "selectedCountry": selected_country["value"],
            "selectedCountryLabel": selected_country["label"],
            "selectedFuelTypes": selected_fuels,
            "selectedSalesMode": selected_sales_mode,
            "selectedTimeRange": {
                "start": custom_periods[0],
                "end": custom_periods[-1],
            } if custom_periods else None,
            "customRangeActive": bool(custom_periods),
            "comparisonMode": comparison_mode,
            "selectedSegment": selected_segment,
            "selectedModels": selected_models,
            "isMixedSegment": is_mixed_segment,
            "availableSalesModes": [
                {"value": "month", "label": "Month"},
                {"value": "ytd", "label": "YTD"},
                {"value": "rolling12", "label": "Rolling 12M"},
            ],
            "availableCountries": country_options,
            "availablePeriods": [{"value": period, "label": _short_period_label(period)} for period in available_periods],
            "availableFuelTypes": available_fuels,
            "availableSegments": available_segments,
            "availableModels": enhanced_available_models,
            "globalAvailableModels": global_available_models,
            "availableBodyTypes": _available_body_types(fuel_frame) if columns.body_type else [],
            "availableDriveTypes": _available_drive_types(fuel_frame) if columns.drive_type else [],
            "suggestedLengthMin": suggested_length_min,
            "suggestedLengthMax": suggested_length_max,
            "labels": {
                "pageTitle": page_title,
                "currentMonthShort": _short_period_label(resolved_period),
                "salesModeLabel": sales_mode_label,
            },
        },
        "page": _build_version_comparison_page_payload(
            comparison_frame,
            title=segment_label or "Version comparison",
            subtitle="Model versions and price bands",
            sales_column=sales_column,
            sales_metric_label=sales_metric_label,
            sales_metric_detail=sales_metric_detail,
            selected_fuels=selected_fuels,
            msrp_min=msrp_min,
            msrp_max=msrp_max,
            price_band_size=price_band_size,
        ),
    }


def _compute_needed_periods(
    *,
    available_periods: list[str],
    resolved_period: str,
    trend_window_months: int,
    origin_window_months: int,
    body_window_months: int,
    same_month_last_year_period: str | None,
    prior_period: str | None,
    custom_periods: list[str] | None,
) -> dict[str, list[str]]:
    """Return categorized period lists that must be read from parquet.

    Each value is a list of ``YYYY-MM`` period strings.  The caller flattens
    and converts to month-column names.  Kept as a separate function so tests
    can assert on *which* logic brought a given period into the read set.
    """
    # Rolling12 fuel trend draws three 12-month bars ending at
    # (resolved_year, month), (resolved_year-1, month), (resolved_year-2, month).
    # Explicitly collect all three windows so column pruning never starves them.
    target = pd.Period(resolved_period, freq="M")
    rolling12_trend_periods: set[str] = set()
    for year_offset in (0, -12, -24):
        end = target + year_offset
        end_str = f"{end.year:04d}-{end.month:02d}"
        rolling12_trend_periods.update(
            _window_periods_if_present(available_periods, end_str, 12)
        )
    return {
        "trend": _window_periods(
            available_periods, resolved_period,
            max(trend_window_months, origin_window_months, body_window_months),
        ),
        "current_ytd": _ytd_periods(available_periods, resolved_period),
        "prior_ytd": _ytd_periods(available_periods, _shift_period(resolved_period, -12)),
        "current_r12": _window_periods_if_present(available_periods, resolved_period, 12),
        "prior_r12": _shifted_periods_if_present(
            _window_periods_if_present(available_periods, resolved_period, 12),
            available_periods, -12,
        ),
        "same_month": [same_month_last_year_period] if same_month_last_year_period else [],
        "prior_month": [prior_period] if prior_period else [],
        "custom": custom_periods or [],
        "prior_custom": (
            _shifted_periods_if_present(custom_periods, available_periods, -12)
            if custom_periods else []
        ),
        "rolling12_trend": sorted(rolling12_trend_periods),
    }


def _compute_needed_month_columns(
    *,
    available_periods: list[str],
    resolved_period: str,
    trend_window_months: int,
    origin_window_months: int,
    body_window_months: int,
    same_month_last_year_period: str | None,
    prior_period: str | None,
    custom_periods: list[str] | None,
) -> list[str]:
    """Return the set of month-column names that must be read from parquet.

    Includes current and prior windows for YTD, rolling-12, trend, custom range,
    and a safety buffer of ±2 months around the needed range.  The caller passes
    the result as ``selected_columns`` to :meth:`dataset.to_table`.
    """
    periods = _compute_needed_periods(
        available_periods=available_periods,
        resolved_period=resolved_period,
        trend_window_months=trend_window_months,
        origin_window_months=origin_window_months,
        body_window_months=body_window_months,
        same_month_last_year_period=same_month_last_year_period,
        prior_period=prior_period,
        custom_periods=custom_periods,
    )
    _needed_periods: set[str] = set()
    for _periods in periods.values():
        _needed_periods.update(_periods)
    if _needed_periods:
        _sorted_needed = sorted(_needed_periods)
        _safety_start = _shift_period(_sorted_needed[0], -2)
        _safety_end = _shift_period(_sorted_needed[-1], 2)
        for p in available_periods:
            if _safety_start <= p <= _safety_end:
                _needed_periods.add(p)
    return [_period_to_month_column(p) for p in _needed_periods if p in available_periods]


def _query_market_scan_deck_impl(
    country: str | None,
    target_period: str | None,
    time_range: dict[str, str] | None,
    fuel_types: list[str],
    trend_window_months: int,
    origin_window_months: int,
    body_window_months: int,
    ranking_limit: int,
    drilldown_segments: list[str],
    body_types: list[str],
    view: str | None = None,
) -> dict[str, Any]:
    t_start = time.monotonic()
    columns = _get_columns()
    available_periods = _available_periods(columns)
    resolved_period = _resolve_deck_period(country, target_period, time_range, available_periods)
    range_detail = _resolve_period_range_detail(available_periods, time_range, resolved_period)
    custom_periods = range_detail["periods"]
    same_month_last_year_period = _shift_period(resolved_period, -12)
    if same_month_last_year_period not in available_periods:
        same_month_last_year_period = None
    prior_period = _shift_period(resolved_period, -1)
    if prior_period not in available_periods:
        prior_period = None

    # --- Precompute needed month columns for parquet pruning ---
    needed_month_columns = _compute_needed_month_columns(
        available_periods=available_periods,
        resolved_period=resolved_period,
        trend_window_months=trend_window_months,
        origin_window_months=origin_window_months,
        body_window_months=body_window_months,
        same_month_last_year_period=same_month_last_year_period,
        prior_period=prior_period,
        custom_periods=custom_periods,
    )

    country_options = _country_options(repo.current_dataset_token())
    selected_country = _normalize_country_lookup(country, country_options)

    selected_columns = [
        columns.country_value, columns.make, columns.model,
        columns.segment, columns.powertrain,
        *needed_month_columns,
    ]
    if columns.country_label and columns.country_label not in selected_columns:
        selected_columns.append(columns.country_label)
    if columns.origin and columns.origin not in selected_columns:
        selected_columns.append(columns.origin)
    if columns.drive_type and columns.drive_type not in selected_columns:
        selected_columns.append(columns.drive_type)
    if columns.registration_type and columns.registration_type not in selected_columns:
        selected_columns.append(columns.registration_type)
    if columns.body_type and columns.body_type not in selected_columns:
        selected_columns.append(columns.body_type)

    dataset = repo._open_dataset()
    filter_expression = repo._build_filter_expression({columns.country_value: [selected_country["value"]]})
    table = dataset.to_table(columns=selected_columns, filter=filter_expression)
    frame = table.to_pandas()
    frame = _ensure_numeric_columns(frame, needed_month_columns)
    frame["__brand"] = frame[columns.make].astype(str).str.strip()
    frame["__model"] = frame[columns.model].astype(str).str.strip()
    frame["__segment_raw"] = frame[columns.segment].astype(str).str.strip()
    frame["__powertrain"] = frame[columns.powertrain].map(_normalize_powertrain)
    frame["__origin"] = frame[columns.origin].map(_normalize_origin) if columns.origin and columns.origin in frame.columns else "其他"
    frame["__drive_type"] = frame[columns.drive_type].map(_normalize_drive_type) if columns.drive_type and columns.drive_type in frame.columns else "OTHER"
    frame["__registration_type"] = (
        frame[columns.registration_type].map(_normalize_registration_type)
        if columns.registration_type and columns.registration_type in frame.columns else "Other"
    )
    frame["__body_type"] = (
        frame[columns.body_type].astype(str).str.strip()
        if columns.body_type and columns.body_type in frame.columns else ""
    )

    available_fuels = _available_fuel_types(frame)
    selected_fuels = _normalize_selected_fuels(fuel_types, available_fuels)
    filtered_frame = frame[frame["__powertrain"].isin(selected_fuels)].copy()
    data_quality = _build_market_scan_data_quality(
        requested_country=country,
        selected_country=selected_country,
        requested_period=target_period,
        resolved_period=resolved_period,
        range_detail=range_detail,
        requested_fuels=fuel_types,
        available_fuels=available_fuels,
        selected_fuels=selected_fuels,
        source_row_count=len(frame),
        filtered_row_count=len(filtered_frame),
    )

    t_setup = time.monotonic()
    logger.info("MarketScan [%s] setup+parquet: %.3fs  (loaded %d month columns of %d available)",
                resolved_period, t_setup - t_start, len(needed_month_columns), len(columns.month_columns))

    available_segments = sorted(
        {segment for segment in filtered_frame["__segment_raw"].dropna().tolist() if str(segment).strip()},
        key=lambda segment: _segment_display_label(str(segment)),
    )

    # Resolve requested drilldown segments (filter to those actually available)
    resolved_drilldown_segments = _resolve_segment_list(
        drilldown_segments, available_segments, [DEFAULT_DRILLDOWN_SEGMENT],
    )
    # For backward compat: first segment used where single-segment resolution was needed
    resolved_drilldown_segment = resolved_drilldown_segments[0] if resolved_drilldown_segments else DEFAULT_DRILLDOWN_SEGMENT
    suv_a_segment = _resolve_segment_value("SUV A", available_segments, "SUV A")
    suv_b_segment = _resolve_segment_value("SUV B", available_segments, "SUV B")

    # Body type resolution
    available_body_types = sorted({bt for bt in filtered_frame["__body_type"].unique() if bt})
    resolved_body_types = _resolve_body_type_list(body_types, available_body_types)
    # When no body types selected, default to all available
    if not resolved_body_types and available_body_types:
        resolved_body_types = available_body_types

    year_text, month_text = resolved_period.split("-", 1)
    previous_year_text = str(int(year_text) - 1)
    month_number = int(month_text)
    metadata = {
        "protocolVersion": "market-scan/v1",
        "requestedPeriod": target_period, "resolvedPeriod": resolved_period,
        "selectedTimeRange": {"start": custom_periods[0], "end": custom_periods[-1]} if custom_periods else None,
        "customRangeActive": bool(custom_periods), "latestPeriod": available_periods[-1],
        "priorPeriod": prior_period, "sameMonthLastYearPeriod": same_month_last_year_period,
        "selectedCountry": selected_country["value"], "selectedCountryLabel": selected_country["label"],
        "selectedFuelTypes": selected_fuels, "selectedDrilldownSegments": resolved_drilldown_segments,
        "selectedBodyTypes": resolved_body_types,
        "dataQuality": data_quality,
        "availableCountries": country_options,
        "availablePeriods": [{"value": period, "label": _short_period_label(period)} for period in available_periods],
        "availableFuelTypes": available_fuels,
        "availableSegments": [{"value": segment, "label": _segment_display_label(segment)} for segment in available_segments],
        "availableBodyTypes": [{"value": bt, "label": bt} for bt in available_body_types],
        "labels": {
            "pageTitle": f"{selected_country['label']} · Market Scan · {resolved_period}",
            "currentMonthShort": _short_period_label(resolved_period),
            "previousMonthShort": _short_period_label(prior_period) if prior_period else "-",
            "sameMonthLastYearShort": _short_period_label(same_month_last_year_period) if same_month_last_year_period else "-",
            "currentYtd": f"{year_text[2:4]}YTD", "priorYtd": f"{previous_year_text[2:4]}YTD",
            "ytdWindow": f"YTD to month {month_number}",
        },
    }

    t_meta = time.monotonic()
    logger.info("MarketScan [%s] metadata: %.3fs", resolved_period, t_meta - t_setup)

    results: dict[str, Any] = {}
    # Fill all keys with empty payloads so the response shape is always consistent
    first_dd = resolved_drilldown_segments[0] if resolved_drilldown_segments else resolved_drilldown_segment
    empty_dd = _empty_drilldown_payload(first_dd)
    empty_suv_a = _empty_drilldown_payload(suv_a_segment)
    empty_suv_b = _empty_drilldown_payload(suv_b_segment)
    empty_suv_all = _empty_drilldown_payload(ALL_SUV_DRILLDOWN_KEY)

    def _build_one_drilldown(seg: str) -> dict[str, Any]:
        segs = [seg] if seg in available_segments else []
        if not segs:
            return _empty_drilldown_payload(seg)
        dd_map = _build_all_drilldowns(
            filtered_frame, available_periods=available_periods, resolved_period=resolved_period,
            same_month_last_year_period=same_month_last_year_period, segment_values=segs,
            fuel_panels=DRILLDOWN_PANEL_FUELS, ranking_limit=ranking_limit, custom_range_periods=custom_periods,
        )
        return dd_map.get(seg) or _empty_drilldown_payload(seg)

    def _build_multi_drilldown(segs: list[str]) -> dict[str, Any]:
        """Build a combined drilldown for multiple segments."""
        valid_segs = [s for s in segs if s in available_segments]
        if not valid_segs:
            return _empty_drilldown_payload(", ".join(segs))
        if len(valid_segs) == 1:
            return _build_one_drilldown(valid_segs[0])
        combined_key = ", ".join(valid_segs)
        sub_frame = filtered_frame[filtered_frame["__segment_raw"].isin(valid_segs)].copy()
        if sub_frame.empty:
            return _empty_drilldown_payload(combined_key)
        sub_frame["__segment_raw"] = combined_key
        dd_map = _build_all_drilldowns(
            sub_frame, available_periods=available_periods, resolved_period=resolved_period,
            same_month_last_year_period=same_month_last_year_period, segment_values=[combined_key],
            fuel_panels=DRILLDOWN_PANEL_FUELS, ranking_limit=ranking_limit, custom_range_periods=custom_periods,
        )
        result = dd_map.get(combined_key)
        if result:
            result["segmentLabel"] = combined_key
            result["title"] = f"{combined_key} {year_text}-{month_text}"
            result["summaryText"] = result.get("summaryText", "").replace(combined_key, combined_key)
        return result or _empty_drilldown_payload(combined_key)

    def _build_one_body_drilldown(bt: str) -> dict[str, Any]:
        """Build a drilldown filtered to a single body type, combining all segments."""
        bt_frame = filtered_frame[filtered_frame["__body_type"] == bt].copy()
        if bt_frame.empty:
            return _empty_drilldown_payload(bt)
        # Treat all segments within this body type as one combined group
        bt_frame["__segment_raw"] = bt
        dd_map = _build_all_drilldowns(
            bt_frame, available_periods=available_periods, resolved_period=resolved_period,
            same_month_last_year_period=same_month_last_year_period, segment_values=[bt],
            fuel_panels=DRILLDOWN_PANEL_FUELS, ranking_limit=ranking_limit, custom_range_periods=custom_periods,
        )
        result = dd_map.get(bt)
        if result:
            result["segmentLabel"] = bt
            result["title"] = f"{bt} {year_text}-{month_text}"
        return result or _empty_drilldown_payload(bt)

    def _build_multi_body_drilldown(bts: list[str]) -> dict[str, Any]:
        """Build a combined drilldown for multiple body types."""
        valid_bts = [b for b in bts if b in available_body_types]
        if not valid_bts:
            return _empty_drilldown_payload(", ".join(bts))
        if len(valid_bts) == 1:
            return _build_one_body_drilldown(valid_bts[0])
        combined_key = ", ".join(valid_bts)
        bt_frame = filtered_frame[filtered_frame["__body_type"].isin(valid_bts)].copy()
        if bt_frame.empty:
            return _empty_drilldown_payload(combined_key)
        # Treat all rows as one combined group (same pattern as _build_suv_all)
        bt_frame["__segment_raw"] = combined_key
        dd_map = _build_all_drilldowns(
            bt_frame, available_periods=available_periods, resolved_period=resolved_period,
            same_month_last_year_period=same_month_last_year_period, segment_values=[combined_key],
            fuel_panels=DRILLDOWN_PANEL_FUELS, ranking_limit=ranking_limit, custom_range_periods=custom_periods,
        )
        result = dd_map.get(combined_key)
        if result:
            result["segmentLabel"] = combined_key
            result["title"] = f"{combined_key} {year_text}-{month_text}"
        return result or _empty_drilldown_payload(combined_key)

    def _build_suv_all() -> dict[str, Any]:
        suv_frame = filtered_frame[filtered_frame["__segment_raw"].str.startswith("SUV", na=False)].copy()
        if suv_frame.empty:
            return _empty_drilldown_payload(ALL_SUV_DRILLDOWN_KEY)
        suv_frame["__segment_raw"] = ALL_SUV_DRILLDOWN_KEY
        suv_map = _build_all_drilldowns(
            suv_frame, available_periods=available_periods, resolved_period=resolved_period,
            same_month_last_year_period=same_month_last_year_period,
            segment_values=[ALL_SUV_DRILLDOWN_KEY],
            fuel_panels=DRILLDOWN_PANEL_FUELS, ranking_limit=ranking_limit,
            custom_range_periods=custom_periods,
        )
        r = suv_map.get(ALL_SUV_DRILLDOWN_KEY)
        if r:
            r["segmentLabel"] = "All SUVs"
            r["title"] = f"All SUVs models · YTD to {year_text}-{month_number:02d}"
            r["summaryText"] = r.get("summaryText", "").replace(ALL_SUV_DRILLDOWN_KEY, "All SUVs")
        return r or _empty_drilldown_payload(ALL_SUV_DRILLDOWN_KEY)

    if view is None:
        # Legacy: compute everything (backward compatible)
        drilldown_segments = list(dict.fromkeys(
            s for s in [resolved_drilldown_segment, suv_a_segment, suv_b_segment]
            if s and s in available_segments
        ))
        drilldown_map = _build_all_drilldowns(
            filtered_frame, available_periods=available_periods, resolved_period=resolved_period,
            same_month_last_year_period=same_month_last_year_period, segment_values=drilldown_segments,
            fuel_panels=DRILLDOWN_PANEL_FUELS, ranking_limit=ranking_limit, custom_range_periods=custom_periods,
        )
        results["suvAll"] = _build_suv_all()
        results["overview"] = _build_overview_payload(
            filtered_frame, selected_fuels=selected_fuels, available_periods=available_periods,
            resolved_period=resolved_period, prior_period=prior_period,
            same_month_last_year_period=same_month_last_year_period, ranking_limit=ranking_limit,
            custom_range_periods=custom_periods,
        )
        results["origin"] = _build_origin_payload(
            filtered_frame, available_periods=available_periods, resolved_period=resolved_period,
            prior_period=prior_period, same_month_last_year_period=same_month_last_year_period,
            origin_window_months=origin_window_months, custom_range_periods=custom_periods,
        )
        results["segment"] = _build_segment_payload(
            filtered_frame, available_periods=available_periods, resolved_period=resolved_period,
            prior_period=prior_period, same_month_last_year_period=same_month_last_year_period,
            body_window_months=body_window_months, custom_range_periods=custom_periods,
        )
        results["drilldown"] = drilldown_map.get(resolved_drilldown_segment) or empty_dd
        results["suvA"] = drilldown_map.get(suv_a_segment) or empty_suv_a
        results["suvB"] = drilldown_map.get(suv_b_segment) or empty_suv_b
        results["crossTabs"] = _safe_build_cross_tabs(
            filtered_frame, columns=columns, selected_fuels=selected_fuels,
            sales_column=_period_to_month_column(resolved_period),
        )
    elif view == "overview":
        results["overview"] = _build_overview_payload(
            filtered_frame, selected_fuels=selected_fuels, available_periods=available_periods,
            resolved_period=resolved_period, prior_period=prior_period,
            same_month_last_year_period=same_month_last_year_period, ranking_limit=ranking_limit,
            custom_range_periods=custom_periods,
        )
    elif view == "origin":
        results["origin"] = _build_origin_payload(
            filtered_frame, available_periods=available_periods, resolved_period=resolved_period,
            prior_period=prior_period, same_month_last_year_period=same_month_last_year_period,
            origin_window_months=origin_window_months, custom_range_periods=custom_periods,
        )
    elif view == "segment":
        results["segment"] = _build_segment_payload(
            filtered_frame, available_periods=available_periods, resolved_period=resolved_period,
            prior_period=prior_period, same_month_last_year_period=same_month_last_year_period,
            body_window_months=body_window_months, custom_range_periods=custom_periods,
        )
    elif view == "drilldown":
        results["drilldown"] = _build_multi_drilldown(resolved_drilldown_segments)
    elif view == "suvAll":
        results["suvAll"] = _build_suv_all()
    elif view == "suvA":
        results["suvA"] = _build_one_drilldown(suv_a_segment)
    elif view == "suvB":
        results["suvB"] = _build_one_drilldown(suv_b_segment)
    elif view == "bodyType":
        effective_bts = resolved_body_types if resolved_body_types else available_body_types
        results["bodyType"] = _build_multi_body_drilldown(effective_bts) if effective_bts else _empty_drilldown_payload("Unknown")

    # Fill missing keys with empty payloads so frontend shape is consistent
    results.setdefault("overview", {})
    results.setdefault("origin", {})
    results.setdefault("segment", {})
    results.setdefault("drilldown", empty_dd)
    results.setdefault("suvAll", empty_suv_all)
    results.setdefault("suvA", empty_suv_a)
    results.setdefault("suvB", empty_suv_b)
    results.setdefault("bodyType", empty_dd)
    results.setdefault("crossTabs", {})

    t_done = time.monotonic()
    logger.info("MarketScan [%s] compute view=%s: %.3fs", resolved_period, view or "all", t_done - t_meta)

    return {"metadata": metadata, "dataQuality": data_quality, "results": results}
